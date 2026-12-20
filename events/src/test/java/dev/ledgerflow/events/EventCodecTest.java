package dev.ledgerflow.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.events.EventContractException.Reason;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class EventCodecTest {

    static final TenantId TENANT = TenantId.of("demo-tenant");
    static final UUID INVOICE_ID = UUID.fromString("0198a000-0000-7000-8000-000000000001");
    static final UUID INGEST_ID = UUID.fromString("0198a000-0000-7000-8000-000000000002");
    static final Instant AT = Instant.parse("2026-01-01T10:00:00.123456Z");
    static final PayloadHash HASH = PayloadHash.sha256("record");

    static InvoiceCreated invoice() {
        return InvoiceCreated.of(TENANT, INVOICE_ID, HASH, new SourceRef("ledgersim", "inv-000001"), AT);
    }

    static PaymentReceived payment(SourceRef qualifiedInvoiceOrNull) {
        return paymentWith(qualifiedInvoiceOrNull == null ? null : InvoiceClaim.qualified(qualifiedInvoiceOrNull));
    }

    static PaymentReceived paymentWith(InvoiceClaim claimOrNull) {
        return PaymentReceived.of(TENANT, INGEST_ID, HASH, new SourceRef("ledgersim", "pay-000001"), "evt-000001",
                claimOrNull, AT);
    }

    static String json(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    static EventContractException rejected(EventType type, LedgerEvent source, String from, String to) {
        String mutated = json(EventCodec.serialize(source)).replace(from, to);
        assertThat(mutated).as("mutation applied").isNotEqualTo(json(EventCodec.serialize(source)));
        return rejectedRaw(type, EventCodec.keyBytes(source), mutated);
    }

    static EventContractException rejectedRaw(EventType type, byte[] key, String value) {
        return (EventContractException) catchThrowable(() -> EventCodec.parse(type, key, value.getBytes(StandardCharsets.UTF_8)));
    }

    private static Throwable catchThrowable(Runnable r) {
        try {
            r.run();
        } catch (Throwable t) {
            return t;
        }
        throw new AssertionError("expected the message to be rejected");
    }

    @Test
    void invoiceRoundTripsAndSerialisationIsDeterministic() {
        InvoiceCreated e = invoice();
        byte[] bytes = EventCodec.serialize(e);
        assertThat(EventCodec.serialize(invoice())).isEqualTo(bytes);
        assertThat(EventCodec.parse(EventType.INVOICE_CREATED, EventCodec.keyBytes(e), bytes)).isEqualTo(e);
    }

    @Test
    void paymentRoundTripsForMissingUnqualifiedAndQualifiedInvoiceReferences() {
        for (InvoiceClaim claim : new InvoiceClaim[] {null, InvoiceClaim.unqualified("inv-000001"),
                InvoiceClaim.qualified(new SourceRef("ledgersim", "inv-000001"))}) {
            PaymentReceived e = paymentWith(claim);
            assertThat(EventCodec.parse(EventType.PAYMENT_RECEIVED, EventCodec.keyBytes(e), EventCodec.serialize(e))).isEqualTo(e);
        }
    }

    @Test
    void anUnqualifiedReferenceIsPreservedWithoutGuessingItsSourceAndFallsBackToThePaymentKey() {
        PaymentReceived e = paymentWith(InvoiceClaim.unqualified("inv-000001"));
        String wire = json(EventCodec.serialize(e));
        assertThat(wire).contains("\"invoice\":{\"source\":null,\"ref\":\"inv-000001\"}");   // not "ledgersim"
        PaymentReceived back = (PaymentReceived) EventCodec.parse(EventType.PAYMENT_RECEIVED, EventCodec.keyBytes(e), wire.getBytes(StandardCharsets.UTF_8));
        assertThat(back.invoice().source()).isNull();
        assertThat(back.invoice().ref()).isEqualTo("inv-000001");
        assertThat(e.partitionKey()).isEqualTo("demo-tenant/ledgersim/pay-000001");   // the stable payment key
        // The three forms are distinct on the wire and in the digest.
        assertThat(paymentWith(null).payloadDigest()).isNotEqualTo(e.payloadDigest());
        assertThat(paymentWith(InvoiceClaim.qualified(new SourceRef("ledgersim", "inv-000001"))).payloadDigest()).isNotEqualTo(e.payloadDigest());
    }

    @Test
    void anUnqualifiedClaimCannotBeSmuggledIntoAnInvoiceKey() {
        PaymentReceived e = paymentWith(InvoiceClaim.unqualified("inv-000001"));
        String invoiceKey = invoice().partitionKey();   // demo-tenant/ledgersim/inv-000001
        assertThat(rejectedRaw(EventType.PAYMENT_RECEIVED, invoiceKey.getBytes(StandardCharsets.UTF_8), json(EventCodec.serialize(e))).reason())
                .isEqualTo(Reason.KEY_MISMATCH);
        // source key missing (instead of explicit null) is a violation: absent and unqualified are different statements
        assertThat(rejected(EventType.PAYMENT_RECEIVED, e, "\"source\":null,", "").reason()).isEqualTo(Reason.MISSING_FIELD);
        assertThat(rejected(EventType.PAYMENT_RECEIVED, e, "\"source\":null", "\"source\":7").reason()).isEqualTo(Reason.INVALID_FIELD);
    }

    @Test
    void rebuildingANotificationFromTheSameStoredRowGivesIdenticalBytes() {
        // Inputs are exactly the persisted columns; nothing depends on the clock, the JVM or the publication.
        byte[] first = EventCodec.serialize(PaymentReceived.of(TENANT, INGEST_ID, HASH, new SourceRef("ledgersim", "pay-000001"),
                "evt-000001", InvoiceClaim.unqualified("inv-000001"), AT));
        byte[] second = EventCodec.serialize(PaymentReceived.of(TENANT, INGEST_ID, HASH, new SourceRef("ledgersim", "pay-000001"),
                "evt-000001", InvoiceClaim.unqualified("inv-000001"), Instant.parse("2026-01-01T10:00:00.123456000Z")));
        assertThat(second).isEqualTo(first);
        assertThat(EventCodec.serialize(invoice())).isEqualTo(EventCodec.serialize(invoice()));
        // PostgreSQL timestamptz holds microseconds; a finer value could not have come from the column.
        assertThatThrownBy(() -> InvoiceCreated.of(TENANT, INVOICE_ID, HASH, new SourceRef("ledgersim", "inv-000001"),
                Instant.parse("2026-01-01T10:00:00.123456789Z"))).isInstanceOf(IllegalArgumentException.class);
    }

    /** Golden vector: a change to the wire form, canonical text or id derivation must be a deliberate new version. */
    @Test
    void goldenVectorPinsWireFormIdentityAndDigest() {
        assertThat(json(EventCodec.serialize(invoice()))).isEqualTo(
                "{\"schema_version\":1,\"type\":\"invoice.created\",\"event_id\":\"" + invoice().eventId() + "\","
                        + "\"tenant_id\":\"demo-tenant\",\"recorded_at\":\"2026-01-01T10:00:00.123456Z\","
                        + "\"record\":{\"id\":\"" + INVOICE_ID + "\",\"hash\":\"" + HASH.hex() + "\"},"
                        + "\"invoice\":{\"source\":\"ledgersim\",\"ref\":\"inv-000001\"},"
                        + "\"payload_sha256\":\"" + invoice().payloadDigest().hex() + "\"}");
        assertThat(invoice().eventId().toString()).isEqualTo(GoldenValues.INVOICE_EVENT_ID);
        assertThat(invoice().payloadDigest().hex()).isEqualTo(GoldenValues.INVOICE_DIGEST);
    }

    @Test
    void eventIdIsStablePerRecordAndDiffersAcrossRecordsTenantsAndTypes() {
        assertThat(invoice().eventId()).isEqualTo(invoice().eventId());
        UUID other = UUID.fromString("0198a000-0000-7000-8000-0000000000ff");
        assertThat(InvoiceCreated.of(TENANT, other, HASH, new SourceRef("ledgersim", "inv-000001"), AT).eventId())
                .isNotEqualTo(invoice().eventId());
        assertThat(InvoiceCreated.of(TenantId.of("other"), INVOICE_ID, HASH, new SourceRef("ledgersim", "inv-000001"), AT).eventId())
                .isNotEqualTo(invoice().eventId());
        assertThat(EventIds.derive(EventType.PAYMENT_RECEIVED, TENANT, INVOICE_ID)).isNotEqualTo(invoice().eventId());
        assertThat(invoice().eventId().version()).isEqualTo(8);
        assertThat(invoice().eventId().variant()).isEqualTo(2);
    }

    @Test
    void partitionKeysAreTenantScopedAndPreferTheInvoiceReference() {
        assertThat(invoice().partitionKey()).isEqualTo("demo-tenant/ledgersim/inv-000001");
        assertThat(payment(new SourceRef("ledgersim", "inv-000001")).partitionKey()).isEqualTo(invoice().partitionKey());
        assertThat(payment(null).partitionKey()).isEqualTo("demo-tenant/ledgersim/pay-000001");
        // a qualified claim names its own source, which may differ from the payment's
        assertThat(payment(new SourceRef("erp", "inv-000001")).partitionKey()).isEqualTo("demo-tenant/erp/inv-000001");
        assertThat(paymentWith(InvoiceClaim.unqualified("inv-000001")).partitionKey()).isEqualTo("demo-tenant/ledgersim/pay-000001");
        assertThat(InvoiceCreated.of(TenantId.of("other"), INVOICE_ID, HASH, new SourceRef("ledgersim", "inv-000001"), AT)
                .partitionKey()).isNotEqualTo(invoice().partitionKey());
    }

    @Test
    void sameKeyAlwaysHashesToTheSamePartitionAndKeysSpreadAcrossPartitions() {
        assertThat(PartitionKeys.partitionFor("demo-tenant/ledgersim/inv-000001", 8))
                .isEqualTo(PartitionKeys.partitionFor("demo-tenant/ledgersim/inv-000001", 8));
        var seen = new java.util.HashSet<Integer>();
        for (int i = 0; i < 1000; i++) {
            seen.add(PartitionKeys.partitionFor("demo-tenant/ledgersim/inv-" + i, LedgerTopics.PARTITIONS));
        }
        assertThat(seen).hasSize(LedgerTopics.PARTITIONS);
    }

    // ---- rejection ------------------------------------------------------------------------------------------

    @Test
    void rejectsUnsupportedSchemaVersionsBeforeJudgingOtherFields() {
        // A version-2 message may legitimately have a different shape; it is "unsupported", not "invalid".
        assertThat(rejectedRaw(EventType.INVOICE_CREATED, new byte[] {1}, "{\"schema_version\":2,\"anything\":true}").reason())
                .isEqualTo(Reason.UNSUPPORTED_VERSION);
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), "\"schema_version\":1", "\"schema_version\":0").reason())
                .isEqualTo(Reason.UNSUPPORTED_VERSION);
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), "\"schema_version\":1", "\"schema_version\":1.0").reason())
                .isEqualTo(Reason.INVALID_FIELD);
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), "\"schema_version\":1", "\"schema_version\":\"1\"").reason())
                .isEqualTo(Reason.INVALID_FIELD);
    }

    @Test
    void rejectsTamperedContentViaTheDigest() {
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), "inv-000001\"}", "inv-000002\"}").reason())
                .isEqualTo(Reason.INTEGRITY_MISMATCH);
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), "2026-01-01T10:00:00.123456Z", "2026-01-01T10:00:00.123457Z").reason())
                .isEqualTo(Reason.INTEGRITY_MISMATCH);
        String d = invoice().payloadDigest().hex();
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), d, "0".repeat(64)).reason()).isEqualTo(Reason.INTEGRITY_MISMATCH);
    }

    @Test
    void rejectsAnIdentityThatIsNotDerivedFromTheRecord() {
        // Recomputing a valid digest cannot forge an id: the id must be derived from type, tenant and record.
        String id = invoice().eventId().toString();
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), id, "0198a000-0000-8000-8000-00000000abcd").reason())
                .isEqualTo(Reason.IDENTITY_MISMATCH);
    }

    @Test
    void rejectsWrongTypeForTheTopicAndUnknownTypes() {
        assertThat(rejectedRaw(EventType.PAYMENT_RECEIVED, EventCodec.keyBytes(invoice()), json(EventCodec.serialize(invoice()))).reason())
                .isEqualTo(Reason.WRONG_TOPIC_TYPE);
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), "invoice.created", "invoice.deleted").reason())
                .isEqualTo(Reason.UNKNOWN_TYPE);
    }

    @Test
    void rejectsKeysThatDoNotMatchTheContractPartitionKey() {
        String value = json(EventCodec.serialize(invoice()));
        assertThat(rejectedRaw(EventType.INVOICE_CREATED, "demo-tenant/ledgersim/inv-999999".getBytes(StandardCharsets.UTF_8), value).reason())
                .isEqualTo(Reason.KEY_MISMATCH);
        assertThat(rejectedRaw(EventType.INVOICE_CREATED, null, value).reason()).isEqualTo(Reason.KEY_MISMATCH);
    }

    @Test
    void rejectsUnknownMissingAndMistypedFields() {
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), "\"payload_sha256\"", "\"extra\":1,\"payload_sha256\"").reason())
                .isEqualTo(Reason.UNKNOWN_FIELD);
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), "\"source\":\"ledgersim\",\"ref\"", "\"source\":\"ledgersim\",\"x\":1,\"ref\"").reason())
                .isEqualTo(Reason.UNKNOWN_FIELD);
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), "\"tenant_id\":\"demo-tenant\",", "").reason())
                .isEqualTo(Reason.MISSING_FIELD);
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), "\"tenant_id\":\"demo-tenant\"", "\"tenant_id\":5").reason())
                .isEqualTo(Reason.INVALID_FIELD);
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), "\"demo-tenant\"", "\"Demo Tenant\"").reason())
                .isEqualTo(Reason.INVALID_FIELD);
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), "inv-000001\"}", "inv 000001\"}").reason())
                .isEqualTo(Reason.INVALID_FIELD);
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), "2026-01-01T10:00:00.123456Z", "2026-01-01T10:00:00Z").reason())
                .isEqualTo(Reason.INVALID_FIELD);
        assertThat(rejected(EventType.INVOICE_CREATED, invoice(), HASH.hex(), HASH.hex().toUpperCase(java.util.Locale.ROOT)).reason())
                .isEqualTo(Reason.INVALID_FIELD);
        assertThat(rejected(EventType.PAYMENT_RECEIVED, payment(null), "\"invoice\":null", "\"invoice\":5").reason())
                .isEqualTo(Reason.INVALID_FIELD);
        assertThat(rejected(EventType.PAYMENT_RECEIVED, payment(null), ",\"invoice\":null", "").reason())
                .isEqualTo(Reason.MISSING_FIELD);
    }

    @Test
    void rejectsMalformedJsonDuplicateKeysTrailingContentEmptyAndOversizeMessages() {
        byte[] key = EventCodec.keyBytes(invoice());
        String valid = json(EventCodec.serialize(invoice()));
        assertThat(rejectedRaw(EventType.INVOICE_CREATED, key, "{not json").reason()).isEqualTo(Reason.MALFORMED_JSON);
        assertThat(rejectedRaw(EventType.INVOICE_CREATED, key, "[]").reason()).isEqualTo(Reason.MALFORMED_JSON);
        assertThat(rejectedRaw(EventType.INVOICE_CREATED, key, valid + "{}").reason()).isEqualTo(Reason.MALFORMED_JSON);
        assertThat(rejectedRaw(EventType.INVOICE_CREATED, key, valid.replace("\"type\"", "\"schema_version\":1,\"type\"")).reason())
                .isEqualTo(Reason.MALFORMED_JSON);
        assertThat(rejectedRaw(EventType.INVOICE_CREATED, key, "").reason()).isEqualTo(Reason.MALFORMED_JSON);
        assertThatThrownBy(() -> EventCodec.parse(EventType.INVOICE_CREATED, key, null)).isInstanceOf(EventContractException.class);
        assertThat(rejectedRaw(EventType.INVOICE_CREATED, key, valid + " ".repeat(EventCodec.MAX_MESSAGE_BYTES)).reason())
                .isEqualTo(Reason.TOO_LARGE);
    }

    @Test
    void notificationsCarryReferencesOnlyNeverFinancialState() {
        String wire = json(EventCodec.serialize(payment(new SourceRef("ledgersim", "inv-000001"))));
        assertThat(wire).doesNotContain("amount").doesNotContain("currency").doesNotContain("balance").doesNotContain("allocated");
        assertThat(wire.length()).isLessThan(EventCodec.MAX_MESSAGE_BYTES / 4);
    }
}
