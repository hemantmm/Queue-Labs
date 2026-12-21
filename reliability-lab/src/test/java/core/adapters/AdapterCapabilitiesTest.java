package core.adapters;

import core.adapters.AdapterCapabilities.Capability;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

import static core.adapters.AdapterCapabilities.Capability.HEARTBEAT;
import static core.adapters.AdapterCapabilities.Capability.OWNERSHIP_FENCING;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AdapterCapabilitiesTest {
    @ParameterizedTest
    @EnumSource(Capability.class)
    void reportsOnlyTheExplicitlyDeclaredCapability(Capability declared) {
        AdapterCapabilities capabilities = new AdapterCapabilities(Set.of(declared));

        for (Capability capability : Capability.values()) {
            assertEquals(capability == declared, capabilities.supports(capability));
        }
    }

    @Test
    void invariantTestingCapabilitiesDoNotRequireOperationalCapabilities() {
        AdapterCapabilities capabilities = new AdapterCapabilities(Set.of(OWNERSHIP_FENCING, HEARTBEAT,
                Capability.STALE_RESULT_OVERWRITE, Capability.ABANDONED_TASK_RECOVERY,
                Capability.CONCURRENT_COMPLETION, Capability.RETRY_BUDGETS, Capability.TASK_DEPENDENCIES));

        assertFalse(capabilities.supports(Capability.TASK_SUBMISSION));
        assertFalse(capabilities.supports(Capability.TASK_OBSERVATION));
        assertFalse(capabilities.supports(Capability.CLAIM_OBSERVATION));
        assertFalse(capabilities.supports(Capability.EVIDENCE_COLLECTION));
    }

    @Test
    void emptyDeclarationSupportsNothing() {
        AdapterCapabilities capabilities = new AdapterCapabilities(Set.of());

        for (Capability capability : Capability.values()) {
            assertFalse(capabilities.supports(capability));
        }
    }

    @Test
    void holdsAnImmutableSnapshotOfTheDeclaredCapabilities() {
        Set<Capability> declared = EnumSet.of(OWNERSHIP_FENCING);
        AdapterCapabilities capabilities = new AdapterCapabilities(declared);

        declared.clear();
        declared.add(HEARTBEAT);

        assertTrue(capabilities.supports(OWNERSHIP_FENCING));
        assertFalse(capabilities.supports(HEARTBEAT));
        assertThrows(UnsupportedOperationException.class, () -> capabilities.supported().add(HEARTBEAT));
    }

    @Test
    void rejectsNullDeclarationsEntriesAndQueries() {
        assertThrows(NullPointerException.class, () -> new AdapterCapabilities(null));
        assertThrows(NullPointerException.class, () -> new AdapterCapabilities(Collections.singleton(null)));
        AdapterCapabilities capabilities = new AdapterCapabilities(Set.of());
        assertThrows(NullPointerException.class, () -> capabilities.supports(null));
    }
}
