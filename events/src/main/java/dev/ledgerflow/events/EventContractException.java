package dev.ledgerflow.events;

/**
 * A message that violates the event contract. Every reason is permanent: redelivering the same bytes cannot
 * succeed, so a consumer must not retry it in place. It must record and skip it (quarantine arrives in a later
 * stage) so one bad message never blocks a partition.
 */
public final class EventContractException extends RuntimeException {

    public enum Reason {
        TOO_LARGE,
        MALFORMED_JSON,
        MISSING_FIELD,
        INVALID_FIELD,
        UNKNOWN_FIELD,
        UNSUPPORTED_VERSION,
        UNKNOWN_TYPE,
        WRONG_TOPIC_TYPE,
        IDENTITY_MISMATCH,
        KEY_MISMATCH,
        INTEGRITY_MISMATCH
    }

    private static final long serialVersionUID = 1L;

    private final Reason reason;

    public EventContractException(Reason reason, String detail) {
        super(reason + ": " + detail);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
