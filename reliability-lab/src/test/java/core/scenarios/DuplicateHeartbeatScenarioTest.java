package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventType;
import core.events.ReliabilityEvent;
import core.model.*;
import core.model.TaskSnapshot.Lease;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.Instant;
import java.util.*;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.invariants.InvariantStatus.*;
import static core.model.TaskSnapshot.Lease.Status.ACTIVE;
import static core.model.TaskState.RUNNING;
import static org.junit.jupiter.api.Assertions.*;

class DuplicateHeartbeatScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Claim OWNER = new Claim(TASK, "grant", "worker", 1);
    private static final Claim OTHER = new Claim(TASK, "other", OWNER.workerId(), OWNER.attempt());
    private static final Duration TIMEOUT = Duration.ofSeconds(2);
    private static final Scenario SCENARIO = DuplicateHeartbeatScenario.create(TASK, TIMEOUT);
    private static final DefaultScenarioExecution RUNNER = new DefaultScenarioExecution();

    private static TaskSnapshot active(Claim grant, String revision) {
        return new TaskSnapshot(grant.task(), RUNNING, Optional.of(grant), Map.of(), Optional.empty(),
                Optional.of(new Lease(grant, revision, ACTIVE)));
    }

    // Deliberately opaque, unordered revisions.
    private static final TaskSnapshot INITIAL = active(OWNER, "z");
    private static final TaskSnapshot ONCE = active(OWNER, "a");
    private static final TaskSnapshot TWICE = active(OWNER, "k");

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"CACHED", "REJECT_REPLAY"})
    void oneRequestOneRenewalAcrossTwoSequentialDeliveries(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = RUNNER.execute(SCENARIO, target);
        assertEquals("INV-011", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        assertEquals(List.of("submit", "claim", "read", "heartbeat", "read", "heartbeat", "read"), target.calls);
        assertEquals(2, target.requests.size());
        assertEquals(target.requests.getFirst(), target.requests.getLast());
        var events = result.events();
        assertEquals(List.of(TASK_SUBMITTED, CLAIM_ACQUIRED,
                HEARTBEAT_SUBMITTED, HEARTBEAT_RECEIVED, HEARTBEAT_ACCEPTED, TASK_SNAPSHOT_OBSERVED,
                HEARTBEAT_SUBMITTED, HEARTBEAT_RECEIVED,
                mode == Mode.CACHED ? HEARTBEAT_ACCEPTED : HEARTBEAT_REJECTED, TASK_SNAPSHOT_OBSERVED),
                events.stream().map(ReliabilityEvent::type).toList());
        assertEquals(INITIAL, events.get(1).taskSnapshot().orElseThrow());
        assertEquals(ONCE, events.get(5).taskSnapshot().orElseThrow());
        assertEquals(ONCE, events.getLast().taskSnapshot().orElseThrow());
        for (int index : List.of(2, 3, 4, 6, 7, 8)) {
            var event = events.get(index);
            assertTrue(event.belongsTo(result.run()));
            assertEquals(OWNER, event.claim().orElseThrow());
            assertEquals(target.requests.getFirst(), event.heartbeatRequestId().orElseThrow());
        }
        assertEquals(events.stream().map(ReliabilityEvent::eventId).toList(), result.invariantResult().evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"RENEW_TWICE", "TWICE_MISSING_FINAL"})
    void twoConfirmedRenewalsFailEvenWithoutTheFinalRead(Mode mode) throws Exception {
        var result = RUNNER.execute(SCENARIO, new Target(mode));
        assertEquals(FAIL, result.invariantResult().status());
        assertEquals(List.of(INITIAL, ONCE, ONCE, TWICE), result.events().stream()
                .filter(e -> e.type() == HEARTBEAT_RECEIVED || e.type() == HEARTBEAT_ACCEPTED)
                .map(e -> e.taskSnapshot().orElseThrow()).toList());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"TWICE_EXTRA_RECEIPT", "TWICE_AFTER_REJECTION"})
    void extraEvidenceCannotHideTwoConfirmedRenewals(Mode mode) throws Exception {
        var result = RUNNER.execute(SCENARIO, new Target(mode));
        assertEquals(FAIL, result.invariantResult().status());
        assertEquals(List.of(ONCE, TWICE), result.events().stream().filter(e -> e.type() == HEARTBEAT_ACCEPTED)
                .map(e -> e.taskSnapshot().orElseThrow()).toList());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_RECEIPT", "NO_DECISION", "NO_FIRST_DECISION", "EARLY_DECISION",
            "NO_RECEIPT_STATE", "NO_DECISION_STATE", "NO_READ", "NO_FINAL", "WRONG_GRANT", "WRONG_REQUEST",
            "WRONG_RUN", "WRONG_TASK", "OTHER_OWNER", "NO_CHANGE", "CHANGED_AFTER_REJECTION", "CHANGED_AFTER_CALL",
            "COMPETING_RENEWAL", "DUPLICATE_DECISION", "CONTRADICTORY", "OLD_EVENTS_ONLY", "REVOKED",
            "REPLAYED_FIRST_PAIR", "NO_LEASE_ON_REPLAY"})
    void incompleteOrUnattributableEvidenceIsInconclusive(Mode mode) throws Exception {
        assertEquals(INCONCLUSIVE, RUNNER.execute(SCENARIO, new Target(mode)).invariantResult().status());
    }

    @Test
    void repeatedObservationsAreNotNewReceiptsOrRenewals() throws Exception {
        var result = RUNNER.execute(SCENARIO, new Target(Mode.REPEATED_EVENTS));
        assertEquals(PASS, result.invariantResult().status());
        assertEquals(2, result.events().stream().filter(e -> e.type() == HEARTBEAT_RECEIVED).count());
        assertEquals(2, result.events().stream().filter(e -> e.type() == HEARTBEAT_ACCEPTED).count());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"DISPUTED_RECEIPT", "COLLISION", "TWICE_WITH_COLLISION"})
    void lateCollisionExcludesBothPayloadsAndPreservesIndependentViolations(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = RUNNER.execute(SCENARIO, target);
        assertNotNull(target.disputed);
        assertTrue(result.events().stream().noneMatch(e -> e.eventId().equals(target.disputed)));
        assertFalse(result.invariantResult().evidenceEventIds().contains(target.disputed));
        assertEquals(1, result.events().stream().filter(e -> e.type() == EVENT_ID_COLLISION).count());
        assertEquals(mode == Mode.TWICE_WITH_COLLISION ? FAIL : INCONCLUSIVE, result.invariantResult().status());
    }

    @Test
    void repeatedRunsUseFreshRequestIdsAndIgnoreOldEvidence() throws Exception {
        var target = new Target(Mode.RENEW_TWICE);
        var first = RUNNER.execute(SCENARIO, target);
        target.mode = Mode.CACHED;
        var second = RUNNER.execute(SCENARIO, target);
        assertEquals(FAIL, first.invariantResult().status());
        assertEquals(PASS, second.invariantResult().status());
        assertNotEquals(first.run(), second.run());
        assertNotEquals(target.requests.getFirst(), target.requests.getLast());
        assertTrue(second.events().stream().allMatch(e -> e.belongsTo(second.run())));
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_SUBMISSION", "NO_CLAIM", "NO_LEASE", "INVALID_LEASE", "OTHER_GRANT"})
    void requiresAnIndependentlyConfirmedActiveLeaseBeforeSending(Mode mode) throws Exception {
        var target = new Target(mode);
        assertEquals(INCONCLUSIVE, RUNNER.execute(SCENARIO, target).invariantResult().status());
        assertTrue(target.requests.isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION", "TASK_OBSERVATION",
            "HEARTBEAT_SUBMISSION", "EVIDENCE_COLLECTION"})
    void missingOperationPreventsSubmission(Capability missing) throws Exception {
        var target = new Target(Mode.CACHED);
        assertEquals(target.operations, SCENARIO.requiredCapabilities());
        assertTrue(SCENARIO.requiredFailureTypes().isEmpty());
        target.operations.remove(missing);
        assertEquals(UNSUPPORTED, RUNNER.execute(SCENARIO, target).invariantResult().status());
        assertTrue(target.calls.isEmpty());
    }

    @Test
    void interruptionStopsBeforeReplay() {
        var target = new Target(Mode.INTERRUPT);
        assertThrows(InterruptedException.class, () -> RUNNER.execute(SCENARIO, target));
        assertEquals(1, target.requests.size());
    }

    @Test
    void validatesInputs() {
        assertThrows(NullPointerException.class, () -> DuplicateHeartbeatScenario.create(null, TIMEOUT));
        assertThrows(NullPointerException.class, () -> DuplicateHeartbeatScenario.create(TASK, null));
        assertThrows(IllegalArgumentException.class, () -> DuplicateHeartbeatScenario.create(TASK, Duration.ZERO));
    }

    private enum Mode {
        CACHED, REJECT_REPLAY, RENEW_TWICE, TWICE_MISSING_FINAL, NO_RECEIPT, NO_DECISION, NO_FIRST_DECISION,
        EARLY_DECISION, NO_RECEIPT_STATE, NO_DECISION_STATE, NO_READ, NO_FINAL, WRONG_GRANT, WRONG_REQUEST,
        WRONG_RUN, WRONG_TASK, OTHER_OWNER, NO_CHANGE, CHANGED_AFTER_REJECTION, CHANGED_AFTER_CALL,
        COMPETING_RENEWAL, DUPLICATE_DECISION, CONTRADICTORY, OLD_EVENTS_ONLY, REVOKED, REPEATED_EVENTS,
        DISPUTED_RECEIPT, COLLISION, TWICE_WITH_COLLISION, NO_SUBMISSION, NO_CLAIM, NO_LEASE, INVALID_LEASE,
        OTHER_GRANT, INTERRUPT, TWICE_EXTRA_RECEIPT, TWICE_AFTER_REJECTION, REPLAYED_FIRST_PAIR, NO_LEASE_ON_REPLAY
    }

    private static final class Target implements SystemAdapter {
        final EnumSet<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION,
                HEARTBEAT_SUBMISSION, EVIDENCE_COLLECTION);
        final List<ReliabilityEvent> events = new ArrayList<>();
        final List<UUID> requests = new ArrayList<>();
        final List<String> calls = new ArrayList<>();
        Mode mode;
        TaskSnapshot stored;
        UUID disputed;
        int deliveries;

        Target(Mode mode) { this.mode = mode; }

        public AdapterCapabilities capabilities() { return new AdapterCapabilities(operations); }

        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            calls.add("submit");
            deliveries = 0;
            stored = switch (mode) {
                case NO_LEASE -> new TaskSnapshot(TASK, RUNNING, Optional.of(OWNER), Map.of(), Optional.empty());
                case INVALID_LEASE -> new TaskSnapshot(TASK, RUNNING, Optional.of(OWNER), Map.of(), Optional.empty(),
                        Optional.of(new Lease(OWNER, "expired", Lease.Status.INVALIDATED)));
                case OTHER_GRANT -> active(OTHER, "z");
                default -> INITIAL;
            };
            return new OperationResult(mode == Mode.NO_SUBMISSION ? OperationResult.Outcome.INDETERMINATE
                    : OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            calls.add("claim");
            assertEquals(TIMEOUT, timeout);
            return mode == Mode.NO_CLAIM ? Optional.empty() : Optional.of(OWNER);
        }

        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            calls.add("read");
            if (deliveries == 1 && mode == Mode.NO_READ) return null;
            if (deliveries == 2) {
                if (mode == Mode.NO_FINAL || mode == Mode.TWICE_MISSING_FINAL) return null;
                if (mode == Mode.OTHER_OWNER) return active(OTHER, "a");
                if (mode == Mode.CHANGED_AFTER_CALL) return TWICE;
            }
            return stored;
        }

        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) { return List.copyOf(events); }

        public void submitHeartbeat(ScenarioRun run, Claim grant, UUID id, Duration timeout) throws InterruptedException {
            calls.add("heartbeat");
            assertEquals(OWNER, grant);
            assertEquals(TIMEOUT, timeout);
            requests.add(id);
            if (mode == Mode.INTERRUPT) throw new InterruptedException();
            if (++deliveries == 1) {
                var receipt = heartbeat(run, HEARTBEAT_RECEIVED, grant, id, stored);
                events.add(receipt);
                if (mode == Mode.DISPUTED_RECEIPT) disputed = receipt.eventId();
                if (mode == Mode.COLLISION || mode == Mode.TWICE_WITH_COLLISION) {
                    var extra = ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.EPOCH,
                            Optional.of(TASK), Optional.of(OWNER), "Repeated observation");
                    events.add(extra);
                    disputed = extra.eventId();
                }
                if (mode != Mode.NO_CHANGE) stored = ONCE;
                if (mode != Mode.NO_FIRST_DECISION) events.add(heartbeat(run, HEARTBEAT_ACCEPTED, grant, id, stored));
                if (mode == Mode.REPEATED_EVENTS) events.addAll(List.copyOf(events));
                return;
            }

            if (disputed != null) {
                events.add(new ReliabilityEvent(disputed, run.scenarioId(), OWNERSHIP_REVOKED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(OWNER), "Conflicting payload", Optional.empty(),
                        Optional.empty(), Optional.empty(), Optional.of(run.executionId())));
            }
            if (mode == Mode.OLD_EVENTS_ONLY) return;
            var before = switch (mode) {
                case NO_RECEIPT_STATE -> null;
                case REPLAYED_FIRST_PAIR -> INITIAL;
                case NO_LEASE_ON_REPLAY -> new TaskSnapshot(TASK, RUNNING, Optional.of(OWNER), Map.of(), Optional.empty());
                default -> stored;
            };
            var receipt = heartbeat(run, HEARTBEAT_RECEIVED, grant, id, before);
            if (mode != Mode.NO_RECEIPT && mode != Mode.EARLY_DECISION) events.add(receipt);
            if (mode == Mode.TWICE_EXTRA_RECEIPT) events.add(heartbeat(run, HEARTBEAT_RECEIVED, grant, id, before));
            if (mode == Mode.TWICE_AFTER_REJECTION) events.add(heartbeat(run, HEARTBEAT_REJECTED, grant, id, before));
            if (mode == Mode.COMPETING_RENEWAL) events.add(heartbeat(run, HEARTBEAT_ACCEPTED, grant, UUID.randomUUID(), TWICE));
            if (mode == Mode.REVOKED) events.add(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.EPOCH,
                    Optional.of(TASK), Optional.of(OWNER), "Lease expired"));
            switch (mode) {
                case RENEW_TWICE, TWICE_MISSING_FINAL, TWICE_WITH_COLLISION, DISPUTED_RECEIPT, CHANGED_AFTER_REJECTION,
                     COMPETING_RENEWAL, NO_RECEIPT_STATE, NO_DECISION_STATE, TWICE_EXTRA_RECEIPT,
                     TWICE_AFTER_REJECTION -> stored = TWICE;
                default -> { }
            }
            var type = mode == Mode.REJECT_REPLAY || mode == Mode.CHANGED_AFTER_REJECTION
                    ? HEARTBEAT_REJECTED : HEARTBEAT_ACCEPTED;
            if (mode == Mode.WRONG_REQUEST) id = UUID.randomUUID();
            if (mode == Mode.WRONG_RUN) run = ScenarioRun.start(run.scenarioId());
            if (mode == Mode.WRONG_GRANT) grant = OTHER;
            if (mode == Mode.WRONG_TASK) {
                var foreign = new Claim(new TaskHandle("different"), "grant", "worker", 1);
                events.add(heartbeat(run, type, foreign, id, active(foreign, "k")));
                return;
            }
            if (mode != Mode.NO_DECISION) {
                events.add(heartbeat(run, type, grant, id, mode == Mode.NO_DECISION_STATE ? null : stored));
            }
            if (mode == Mode.EARLY_DECISION) events.add(receipt);
            if (mode == Mode.DUPLICATE_DECISION) events.add(heartbeat(run, type, grant, id, stored));
            if (mode == Mode.CONTRADICTORY) events.add(heartbeat(run, HEARTBEAT_REJECTED, grant, id, stored));
            if (mode == Mode.REPEATED_EVENTS) events.addAll(List.copyOf(events));
        }

        private ReliabilityEvent heartbeat(ScenarioRun run, EventType type, Claim grant, UUID id, TaskSnapshot state) {
            return ReliabilityEvent.heartbeat(run, type, type == HEARTBEAT_RECEIVED ? Instant.MAX : Instant.EPOCH,
                    grant, id, Optional.ofNullable(state), "Target observation");
        }
    }
}
