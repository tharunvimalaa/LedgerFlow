package dev.ledgerflow.events;

import java.util.Arrays;
import java.util.Optional;

/** The notification kinds of contract version 1, each bound to exactly one topic. */
public enum EventType {
    INVOICE_CREATED("invoice.created", "ledger.invoice.v1"),
    PAYMENT_RECEIVED("payment.received", "ledger.payment.v1");

    private final String wireName;
    private final String topic;

    EventType(String wireName, String topic) {
        this.wireName = wireName;
        this.topic = topic;
    }

    public String wireName() {
        return wireName;
    }

    /** The production topic. Its suffix is the contract generation, not the per-message schema version. */
    public String topic() {
        return topic;
    }

    public static Optional<EventType> fromWireName(String name) {
        return Arrays.stream(values()).filter(t -> t.wireName.equals(name)).findFirst();
    }
}
