package core.adapters;

import core.adapters.AdapterCapabilities.Capability;
import core.events.EventRecorder;
import core.events.EventType;
import core.events.ReliabilityEvent;
import core.invariants.CurrentOwnerCompletionEvaluator;
import core.invariants.InvariantStatus;
import core.model.Claim;
import core.model.CompletionRequest;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static core.adapters.AdapterCapabilities.Capability.CLAIM_OBSERVATION;
import static core.adapters.AdapterCapabilities.Capability.COMPLETION_SUBMISSION;
import static core.adapters.AdapterCapabilities.Capability.EVIDENCE_COLLECTION;
import static core.adapters.AdapterCapabilities.Capability.LEASE_EXPIRY;
import static core.adapters.AdapterCapabilities.Capability.OWNERSHIP_FENCING;
import static core.adapters.AdapterCapabilities.Capability.TASK_OBSERVATION;
import static core.adapters.AdapterCapabilities.Capability.TASK_SUBMISSION;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SystemAdapterTest {
    private static final ScenarioRun RUN = ScenarioRun.start("worker-recovery");
    private static final TaskHandle TASK = new TaskHandle("task-1");

    private static SystemAdapter defaultsWith(Capability... advertised) {
        AdapterCapabilities capabilities = new AdapterCapabilities(Set.of(advertised));
        return () -> capabilities;
    }

    @Test
    void optionalOperationsExplicitlyReportMissingSupport() {
        SystemAdapter adapter = defaultsWith();

        assertThrows(UnsupportedOperationException.class, () -> adapter.submitTask(RUN, TASK));
        assertThrows(UnsupportedOperationException.class, () -> adapter.observeTask(RUN, TASK));
        assertThrows(UnsupportedOperationException.class, () -> adapter.awaitClaim(RUN, TASK, Duration.ofSeconds(1)));
        assertThrows(UnsupportedOperationException.class, () -> adapter.eventsForRun(RUN));
    }

    @Test
    void advertisingAnOperationRequiresOverridingItsDefault() {
        assertThrows(IllegalStateException.class, () -> defaultsWith(TASK_SUBMISSION).submitTask(RUN, TASK));
        assertThrows(IllegalStateException.class, () -> defaultsWith(TASK_OBSERVATION).observeTask(RUN, TASK));
        assertThrows(IllegalStateException.class,
                () -> defaultsWith(CLAIM_OBSERVATION).awaitClaim(RUN, TASK, Duration.ofSeconds(1)));
        assertThrows(IllegalStateException.class, () -> defaultsWith(EVIDENCE_COLLECTION).eventsForRun(RUN));
    }

    @Test
    void expiryAndCompletionRequireExplicitImplementationAndValidateArgumentsFirst() {
        Claim claim = new Claim(TASK, "grant", "worker", 0);
        Duration wait = Duration.ofSeconds(1);
        var request = new CompletionRequest(UUID.randomUUID(), new TaskSnapshot(TASK,
                TaskState.SUCCEEDED, Optional.empty(), Map.of(), Optional.empty()));
        var other = new Claim(new TaskHandle("other"), "grant", "worker", 0);
        SystemAdapter adapter = defaultsWith();

        assertThrows(UnsupportedOperationException.class, () -> adapter.awaitLeaseExpiry(RUN, claim, wait));
        assertThrows(UnsupportedOperationException.class, () -> adapter.submitCompletion(RUN, claim, request, wait));
        assertThrows(IllegalStateException.class, () -> defaultsWith(LEASE_EXPIRY).awaitLeaseExpiry(RUN, claim, wait));
        assertThrows(IllegalStateException.class,
                () -> defaultsWith(COMPLETION_SUBMISSION).submitCompletion(RUN, claim, request, wait));
        assertThrows(NullPointerException.class, () -> adapter.awaitLeaseExpiry(null, claim, wait));
        assertThrows(NullPointerException.class, () -> adapter.awaitLeaseExpiry(RUN, null, wait));
        assertThrows(NullPointerException.class, () -> adapter.awaitLeaseExpiry(RUN, claim, null));
        assertThrows(IllegalArgumentException.class, () -> adapter.awaitLeaseExpiry(RUN, claim, Duration.ZERO));
        assertThrows(NullPointerException.class, () -> adapter.submitCompletion(null, claim, request, wait));
        assertThrows(NullPointerException.class, () -> adapter.submitCompletion(RUN, null, request, wait));
        assertThrows(NullPointerException.class, () -> adapter.submitCompletion(RUN, claim, null, wait));
        assertThrows(NullPointerException.class, () -> adapter.submitCompletion(RUN, claim, request, null));
        assertThrows(IllegalArgumentException.class, () -> adapter.submitCompletion(RUN, claim, request, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> adapter.submitCompletion(RUN, other, request, wait));
    }

    @Test
    void rejectsNullArgumentsBeforeCheckingSupport() {
        SystemAdapter adapter = defaultsWith();

        assertThrows(NullPointerException.class, () -> adapter.submitTask(null, TASK));
        assertThrows(NullPointerException.class, () -> adapter.submitTask(RUN, null));
        assertThrows(NullPointerException.class, () -> adapter.observeTask(null, TASK));
        assertThrows(NullPointerException.class, () -> adapter.observeTask(RUN, null));
        assertThrows(NullPointerException.class, () -> adapter.awaitClaim(null, TASK, Duration.ofSeconds(1)));
        assertThrows(NullPointerException.class, () -> adapter.awaitClaim(RUN, null, Duration.ofSeconds(1)));
        assertThrows(NullPointerException.class, () -> adapter.awaitClaim(RUN, TASK, null));
        assertThrows(NullPointerException.class, () -> adapter.eventsForRun(null));
    }

    @Test
    void requiresAStrictlyPositiveClaimTimeout() {
        SystemAdapter adapter = defaultsWith();

        assertThrows(IllegalArgumentException.class, () -> adapter.awaitClaim(RUN, TASK, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> adapter.awaitClaim(RUN, TASK, Duration.ofNanos(-1)));
        assertThrows(UnsupportedOperationException.class, () -> adapter.awaitClaim(RUN, TASK, Duration.ofNanos(1)));
        assertThrows(IllegalArgumentException.class,
                () -> defaultsWith(CLAIM_OBSERVATION).awaitClaim(RUN, TASK, Duration.ZERO));
    }

    @Test
    void anAdapterCanExposeOnlyRecordedEvidence() {
        EventRecorder recorder = new EventRecorder();
        SystemAdapter adapter = new SystemAdapter() {
            @Override
            public AdapterCapabilities capabilities() {
                return new AdapterCapabilities(Set.of(EVIDENCE_COLLECTION));
            }

            @Override
            public List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
                return recorder.eventsForRun(run);
            }
        };
        ReliabilityEvent submitted = ReliabilityEvent.create(RUN, EventType.TASK_SUBMITTED, Instant.EPOCH,
                Optional.of(TASK), Optional.empty(), "Task submitted");
        recorder.record(submitted);

        assertTrue(adapter.capabilities().supports(EVIDENCE_COLLECTION));
        assertEquals(List.of(submitted), adapter.eventsForRun(RUN));
        assertThrows(UnsupportedOperationException.class, () -> adapter.submitTask(RUN, TASK));
    }

    @Test
    void capabilityReportingDistinguishesUnsupportedTestsFromMissingEvidence() {
        CurrentOwnerCompletionEvaluator evaluator = new CurrentOwnerCompletionEvaluator();
        AdapterCapabilities unsupported = new AdapterCapabilities(Set.of(EVIDENCE_COLLECTION));
        AdapterCapabilities supported = new AdapterCapabilities(Set.of(EVIDENCE_COLLECTION, OWNERSHIP_FENCING));

        assertEquals(InvariantStatus.UNSUPPORTED,
                evaluator.evaluate(List.of(), unsupported.supports(OWNERSHIP_FENCING)).status());
        assertEquals(InvariantStatus.INCONCLUSIVE,
                evaluator.evaluate(List.of(), supported.supports(OWNERSHIP_FENCING)).status());
    }
}
