package core.invariants;

/** Possible outcomes of evaluating a correctness guarantee. */
public enum InvariantStatus {
    /** Evidence establishes that the guarantee held. */
    PASS,
    /** Evidence establishes a violation of the guarantee. */
    FAIL,
    /** The available evidence is insufficient to determine whether the guarantee held. */
    INCONCLUSIVE,
    /** The target system lacks the capability to test the guarantee. */
    UNSUPPORTED
}
