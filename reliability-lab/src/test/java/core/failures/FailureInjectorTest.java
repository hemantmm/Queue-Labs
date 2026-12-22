package core.failures;

import core.model.Claim;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import org.junit.jupiter.api.Test;

import java.util.EnumMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static core.failures.FailureType.BLOCK_COMPLETION;
import static core.failures.FailureType.PAUSE_EXECUTION;
import static core.failures.FailureType.SUPPRESS_HEARTBEATS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class FailureInjectorTest {
    private static final ScenarioRun RUN = ScenarioRun.start("recovery");
    private static final TaskHandle TASK = new TaskHandle("task-1");
    private static final Claim CLAIM = new Claim(TASK, "grant-1", "worker-a", 0);
    private static final FailureTarget TARGET = new FailureTarget(RUN, CLAIM);

    private static final class FakeController implements FailureInjector.Controller {
        final Set<FailureTarget> active = new HashSet<>();
        int cleanups;

        @Override
        public Runnable apply(FailureTarget target) {
            if (!active.add(target)) {
                throw new IllegalStateException("Already applied");
            }
            return () -> {
                active.remove(target);
                cleanups++;
            };
        }
    }

    @Test
    void capabilitiesAreImmutableAndUnsupportedModesCannotReachAController() {
        var modes = new EnumMap<FailureType, FailureInjector.Controller>(FailureType.class);
        modes.put(PAUSE_EXECUTION, target -> fail("Unexpected dispatch"));
        FailureInjector injector = FailureInjector.of(modes);
        modes.clear();

        assertEquals(Set.of(PAUSE_EXECUTION), injector.supportedTypes());
        assertThrows(UnsupportedOperationException.class, () -> injector.supportedTypes().clear());
        assertThrows(UnsupportedOperationException.class, () -> injector.inject(BLOCK_COMPLETION, TARGET));
        assertTrue(FailureInjector.of(Map.of()).supportedTypes().isEmpty());
    }

    @Test
    void cleanupIsIdempotentAndReleasesOnlyTheSelectedMode() throws InterruptedException {
        FakeController pause = new FakeController();
        FakeController block = new FakeController();
        FailureInjector injector = FailureInjector.of(Map.of(PAUSE_EXECUTION, pause, BLOCK_COMPLETION, block));

        try (var blocked = injector.inject(BLOCK_COMPLETION, TARGET)) {
            var paused = injector.inject(PAUSE_EXECUTION, TARGET);
            assertEquals(PAUSE_EXECUTION, paused.type());
            assertEquals(TARGET, paused.target());
            assertFalse(paused.isClosed());
            assertTrue(pause.active.contains(TARGET));
            paused.close();
            paused.close();
            assertTrue(paused.isClosed());
            assertEquals(1, pause.cleanups);
            assertTrue(pause.active.isEmpty());
            assertTrue(block.active.contains(TARGET));
        }
        assertTrue(block.active.isEmpty());
    }

    @Test
    void grantIdentityExcludesWorkerAndAttemptMetadata() {
        Claim sameGrant = new Claim(TASK, CLAIM.ownershipId(), "other-label", 1);
        assertEquals(TARGET, new FailureTarget(RUN, sameGrant));
        assertEquals(TARGET, new FailureTarget(RUN, TASK, CLAIM.ownershipId()));
    }

    @Test
    void closingAnOldGrantLeavesOtherRunsAndReacquiredGrantsAlone() throws InterruptedException {
        FakeController fake = new FakeController();
        FailureInjector injector = FailureInjector.of(Map.of(SUPPRESS_HEARTBEATS, fake));
        FailureTarget other = new FailureTarget(ScenarioRun.start(RUN.scenarioId()), CLAIM);
        FailureTarget replacement = new FailureTarget(RUN, new Claim(TASK, "grant-2", "worker-a", 0));

        var original = injector.inject(SUPPRESS_HEARTBEATS, TARGET);
        try (original;
             var second = injector.inject(SUPPRESS_HEARTBEATS, other);
             var current = injector.inject(SUPPRESS_HEARTBEATS, replacement)) {
            assertThrows(IllegalStateException.class, () -> injector.inject(SUPPRESS_HEARTBEATS, TARGET));
            assertEquals(Set.of(TARGET, other, replacement), fake.active);
            original.close();
            assertEquals(Set.of(other, replacement), fake.active);
        }
        assertTrue(fake.active.isEmpty());
    }

    @Test
    void interruptionDuringAnExperimentReleasesTheControl() {
        FakeController fake = new FakeController();
        FailureInjector injector = FailureInjector.of(Map.of(PAUSE_EXECUTION, fake));
        assertThrows(InterruptedException.class, () -> {
            try (var paused = injector.inject(PAUSE_EXECUTION, TARGET)) {
                throw new InterruptedException();
            }
        });
        assertTrue(fake.active.isEmpty());
        assertEquals(1, fake.cleanups);
    }

    @Test
    void interruptedApplicationDoesNotReturnAHandle() {
        InterruptedException interruption = new InterruptedException();
        FailureInjector injector = FailureInjector.of(Map.of(BLOCK_COMPLETION, target -> {
            throw interruption;
        }));
        assertSame(interruption, assertThrows(InterruptedException.class,
                () -> injector.inject(BLOCK_COMPLETION, TARGET)));
    }

    @Test
    void failedCleanupIsVisibleAndCanBeRetried() throws InterruptedException {
        AtomicInteger attempts = new AtomicInteger();
        FailureInjector injector = FailureInjector.of(Map.of(PAUSE_EXECUTION, target -> () -> {
            if (attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("Cleanup failed");
            }
        }));
        var paused = injector.inject(PAUSE_EXECUTION, TARGET);
        assertThrows(IllegalStateException.class, paused::close);
        assertFalse(paused.isClosed());
        paused.close();
        assertTrue(paused.isClosed());
        assertEquals(2, attempts.get());
    }

    @Test
    void rejectsMissingTargetFieldsAndInvalidInjectionArguments() {
        FailureInjector injector = FailureInjector.of(Map.of(PAUSE_EXECUTION, target -> null));
        assertThrows(NullPointerException.class, () -> new FailureTarget(null, CLAIM));
        assertThrows(NullPointerException.class, () -> new FailureTarget(RUN, null));
        assertThrows(NullPointerException.class, () -> new FailureTarget(RUN, null, "grant-1"));
        assertThrows(NullPointerException.class, () -> new FailureTarget(RUN, TASK, null));
        assertThrows(IllegalArgumentException.class, () -> new FailureTarget(RUN, TASK, " "));
        assertThrows(NullPointerException.class, () -> injector.inject(null, TARGET));
        assertThrows(NullPointerException.class, () -> injector.inject(BLOCK_COMPLETION, null));
        assertThrows(NullPointerException.class, () -> injector.inject(PAUSE_EXECUTION, TARGET));
    }
}
