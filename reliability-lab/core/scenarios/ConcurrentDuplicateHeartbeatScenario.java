package core.scenarios;

import core.events.ReliabilityEvent;
import core.invariants.InvariantResult;
import core.model.TaskHandle;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Executors;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.invariants.InvariantStatus.*;
import static core.scenarios.DuplicateHeartbeatScenario.INVARIANT;
import static core.scenarios.DuplicateHeartbeatScenario.revision;

/** Exercise INV-011 with overlapping deliveries of one logical heartbeat. */
public final class ConcurrentDuplicateHeartbeatScenario {
    public static final String ID = "concurrent-duplicate-heartbeat";

    private ConcurrentDuplicateHeartbeatScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        return new Scenario(ID, "Race two copies of one heartbeat against the same active lease.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION, HEARTBEAT_SUBMISSION,
                        CONCURRENT_HEARTBEAT, EVIDENCE_COLLECTION),
                DuplicateHeartbeatScenario.action(task, timeout, 1, ConcurrentDuplicateHeartbeatScenario::race),
                INVARIANT, (events, supported) -> evaluate(events, task));
    }

    private static void race(DuplicateHeartbeatScenario.Probe probe) throws InterruptedException {
        var ready = new CountDownLatch(2);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var done = new ExecutorCompletionService<Void>(pool);
            try {
                for (int i = 0; i < 2; i++) {
                    done.submit(() -> {
                        ready.countDown();
                        ready.await();
                        probe.submit();
                        return null;
                    });
                }
                // Observe either failure immediately, even when the other call is blocked.
                done.take().get();
                done.take().get();
            } catch (ExecutionException failure) {
                switch (failure.getCause()) {
                    case InterruptedException interrupted -> throw interrupted;
                    case RuntimeException runtime -> throw runtime;
                    case Error error -> throw error;
                    default -> throw new IllegalStateException(failure.getCause());
                }
            } finally {
                pool.shutdownNow();
            }
        }
    }

    private static InvariantResult evaluate(List<ReliabilityEvent> events, TaskHandle task) {
        var history = events.stream().filter(e -> task.equals(e.task().orElse(null))).toList();
        var ids = history.stream().map(ReliabilityEvent::eventId).toList();
        var uncertain = new InvariantResult(INVARIANT, INCONCLUSIVE,
                "Need two overlapping receipts, two attributable decisions and a consistent final lease.", ids);
        if (history.size() < 4 || history.getFirst().type() != TASK_SUBMITTED
                || history.get(1).type() != CLAIM_ACQUIRED) return uncertain;
        var owner = history.get(1).claim();
        if (owner.isEmpty()) return uncertain;
        var initial = revision(history.get(1).taskSnapshot().orElse(null), owner.get());
        var request = history.get(2).heartbeatRequestId();
        if (initial == null || request.isEmpty()) return uncertain;
        for (var submission : history.subList(2, 4)) {
            if (submission.type() != HEARTBEAT_SUBMITTED || !submission.claim().equals(owner)
                    || !submission.heartbeatRequestId().equals(request)) return uncertain;
        }

        // Both receipts must precede either decision and show the same initial lease.
        // This makes the deliveries interchangeable without guessing which thread won.
        int receipts = 0;
        int decisions = 0;
        boolean ambiguous = false;
        String renewed = null;
        String rejected = null;
        for (var event : history.subList(4, history.size())) {
            switch (event.type()) {
                case HEARTBEAT_RECEIVED, HEARTBEAT_ACCEPTED, HEARTBEAT_REJECTED -> {
                    if (!event.claim().equals(owner)) continue;
                    if (!event.heartbeatRequestId().equals(request)) {
                        // A competing refresh on this grant breaks attribution inside the race.
                        if (event.type() == HEARTBEAT_ACCEPTED) return uncertain;
                        continue;
                    }
                    var observed = revision(event.taskSnapshot().orElse(null), owner.get());
                    if (event.type() == HEARTBEAT_RECEIVED) {
                        if (decisions != 0 || !initial.equals(observed)) return uncertain;
                        receipts++;
                        continue;
                    }
                    if (receipts < 2) return uncertain;
                    decisions++;
                    if (observed == null) {
                        ambiguous = true;
                    } else if (event.type() == HEARTBEAT_REJECTED) {
                        // A later rejection must not show a regression to the original revision.
                        ambiguous |= renewed != null && !renewed.equals(observed);
                        rejected = observed;
                    } else if (initial.equals(observed)) {
                        ambiguous = true;
                    } else {
                        // An unrelated collision or missing final read cannot undo these changes.
                        if (renewed != null && !renewed.equals(observed)) {
                            return new InvariantResult(INVARIANT, FAIL,
                                    "The same concurrent heartbeat established two distinct renewed leases.", ids);
                        }
                        renewed = observed;
                    }
                }
                case CLAIM_ACQUIRED -> {
                    if (!event.claim().equals(owner)) return uncertain;
                }
                case OWNERSHIP_REVOKED, TASK_COMPLETED, TASK_REASSIGNED -> { return uncertain; }
                case EVENT_ID_COLLISION -> ambiguous = true;
                default -> { }
            }
        }

        var last = history.getLast();
        if (ambiguous || receipts != 2 || decisions != 2 || renewed == null
                || last.type() != TASK_SNAPSHOT_OBSERVED) return uncertain;
        var stored = revision(last.taskSnapshot().orElse(null), owner.get());
        if (!renewed.equals(stored)
                || (rejected != null && !initial.equals(rejected) && !renewed.equals(rejected))) return uncertain;
        return new InvariantResult(INVARIANT, PASS,
                "Both deliveries overlapped and the stored lease confirms one renewal.", ids);
    }
}
