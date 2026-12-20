package dev.ledgerflow.events;

import dev.ledgerflow.domain.common.CanonicalText;
import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import java.time.Instant;
import java.util.UUID;

/**
 * A notification that an authoritative PostgreSQL record exists. It carries references and the record's own
 * payload hash, never amounts or balances: the consumer reads the financial facts from PostgreSQL.
 *
 * <p>{@code eventId} is derived from the type, tenant and record id, so re-creating the notification for the same
 * record (an outbox retry, a replay) yields the same identity. {@code recordedAt} is the record's immutable persisted
 * timestamp (microsecond precision): {@code invoices.created_at} or {@code payment_ingest.received_at}. It is NOT an
 * exact commit time (those columns default to {@code now()}, the start of the writing transaction), not the business
 * time and not the publication time, so rebuilding a notification from the stored row always yields identical bytes.
 */
public sealed interface LedgerEvent permits InvoiceCreated, PaymentReceived {

    int SCHEMA_VERSION = 1;

    EventType type();

    UUID eventId();

    TenantId tenantId();

    Instant recordedAt();

    /** Primary key of the authoritative record ({@code invoices.id} or {@code payment_ingest.id}). */
    UUID recordId();

    /** The record's stored {@code payload_hash}: pins which content the notification refers to. */
    PayloadHash recordHash();

    /** Kafka record key. See ADR-0013: tenant plus the known invoice reference, else the payment reference. */
    String partitionKey();

    /** Fixed-order canonical text that {@code payload_sha256} covers: every field except the digest itself. */
    CanonicalText canonicalFields();

    default PayloadHash payloadDigest() {
        return PayloadHash.sha256(canonicalFields().build());
    }
}
