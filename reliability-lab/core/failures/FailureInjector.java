package core.failures;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Optional failure controls, independent of the adapter's observation capabilities. */
public interface FailureInjector {
    /** Immutable set of modes this injector can exercise. An empty set is valid. */
    Set<FailureType> supportedTypes();

    /**
     * Return a handle only after applying the control. Unsupported modes throw
     * UnsupportedOperationException before any action. Propagate interruption.
     * Applying a control alone establishes no task outcome.
     */
    FailureInjection inject(FailureType type, FailureTarget target) throws InterruptedException;

    /**
     * Apply one mode to the exact target and return a non-null, retry-safe cleanup action.
     * Reject targets that cannot be isolated, including unsafe overlapping controls.
     * Undo partial changes before throwing, including on interruption. Cleanup must
     * release only this injection, even if ownership has since changed.
     */
    @FunctionalInterface
    interface Controller {
        Runnable apply(FailureTarget target) throws InterruptedException;
    }

    /** Derive capability reporting and dispatch from the same immutable registration. */
    static FailureInjector of(Map<FailureType, Controller> controllers) {
        Map<FailureType, Controller> modes = Map.copyOf(controllers);
        return new FailureInjector() {
            @Override
            public Set<FailureType> supportedTypes() {
                return modes.keySet();
            }

            @Override
            public FailureInjection inject(FailureType type, FailureTarget target) throws InterruptedException {
                Objects.requireNonNull(type, "type");
                Objects.requireNonNull(target, "target");
                Controller controller = modes.get(type);
                if (controller == null) {
                    throw new UnsupportedOperationException(type.name());
                }
                return new FailureInjection(type, target, controller.apply(target));
            }
        };
    }
}
