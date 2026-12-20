package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.events.EventCodec;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.InvoiceClaim;
import dev.ledgerflow.events.InvoiceCreated;
import dev.ledgerflow.events.LedgerEvent;
import dev.ledgerflow.events.PaymentReceived;
import dev.ledgerflow.events.SourceRef;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Stage 2B, V6 payload validation (ADR-0014). The database rebuilds the contract's exact wire form from the
 * authoritative record, digest included, and stores a payload only if it is that byte string. These tests insert
 * with raw SQL, as the runtime role and as the table owner, bypassing every Java check: a malformed or forged
 * payload can never become an (immutable) outbox row.
 */
class OutboxPayloadIT extends ReconciliationTestSupport {

    static final String MATCHES = "outbox_matches_record";

    final OutboxRepository outbox = new OutboxRepository(JDBC);

    // ---- the contract's golden vectors ----------------------------------------------------------------------

    record Golden(String label, EventType type, String json, String key) {
    }

    /** The {@code valid-*} blocks of docs/data-contracts.md with their documented Kafka keys. */
    static List<Golden> goldenVectors() throws IOException {
        String doc = Files.readString(Path.of("..", "docs", "data-contracts.md"));
        Matcher m = Pattern.compile("```json (valid-(invoice-created|payment-received)\\S*)\\n(\\{.*})\\n```\\s*\\n"
                + "Kafka key: `([^`]+)`").matcher(doc);
        List<Golden> out = new ArrayList<>();
        while (m.find()) {
            out.add(new Golden(m.group(1), m.group(2).equals("invoice-created") ? EventType.INVOICE_CREATED
                    : EventType.PAYMENT_RECEIVED, m.group(3), m.group(4)));
        }
        return out;
    }

    /** What V6's {@code ledger_event_payload} builds for the event's fields: SQL only, no Java encoder. */
    static byte[] sqlPayload(LedgerEvent e) {
        String source;
        String ref;
        String transport = null;
        String invoiceSource = null;
        String invoiceRef = null;
        switch (e) {
            case InvoiceCreated i -> {
                source = i.invoice().source();
                ref = i.invoice().ref();
            }
            case PaymentReceived p -> {
                source = p.payment().source();
                ref = p.payment().ref();
                transport = p.transportEventId();
                if (p.invoice() != null) {
                    invoiceSource = p.invoice().source();
                    invoiceRef = p.invoice().ref();
                }
            }
        }
        return JDBC.sql("""
                        SELECT ledger_event_payload(:type, :tenant, :id, :hash, :at, :source, :ref, :transport,
                                                    :invoiceSource, :invoiceRef)""")
                .param("type", e.type().wireName())
                .param("tenant", e.tenantId().value())
                .param("id", e.recordId())
                .param("hash", e.recordHash().bytes())
                .param("at", JdbcMapping.toDb(e.recordedAt()))
                .param("source", source)
                .param("ref", ref)
                .param("transport", transport, java.sql.Types.VARCHAR)
                .param("invoiceSource", invoiceSource, java.sql.Types.VARCHAR)
                .param("invoiceRef", invoiceRef, java.sql.Types.VARCHAR)
                .query(byte[].class).single();
    }

    @Test
    void theDatabaseReproducesEveryGoldenVectorOfTheContractByteForByte() throws IOException {
        List<Golden> vectors = goldenVectors();
        assertThat(vectors).extracting(Golden::label).containsExactlyInAnyOrder("valid-invoice-created",
                "valid-payment-received-qualified", "valid-payment-received-unqualified",
                "valid-payment-received-no-invoice");
        for (Golden g : vectors) {
            byte[] documented = g.json().getBytes(StandardCharsets.UTF_8);
            LedgerEvent event = EventCodec.parse(g.type(), g.key().getBytes(StandardCharsets.UTF_8), documented);
            assertThat(sqlPayload(event)).as(g.label()).isEqualTo(documented);
            assertThat(JDBC.sql("SELECT ledger_event_id(:type, :tenant, :id)")
                    .param("type", g.type().wireName()).param("tenant", event.tenantId().value())
                    .param("id", event.recordId()).query(UUID.class).single()).as(g.label()).isEqualTo(event.eventId());
        }
    }

    @Test
    void theSqlEncodingDoesNotDependOnTheSessionTimeZone() throws IOException {
        Golden g = goldenVectors().getFirst();
        byte[] documented = g.json().getBytes(StandardCharsets.UTF_8);
        LedgerEvent event = EventCodec.parse(g.type(), g.key().getBytes(StandardCharsets.UTF_8), documented);
        byte[] inChatham = TX.execute(s -> {
            JDBC.sql("SET LOCAL timezone = 'Pacific/Chatham'").update();
            return sqlPayload(event);
        });
        assertThat(inChatham).isEqualTo(documented);
    }

    // ---- forged and malformed payloads ----------------------------------------------------------------------

    /** Inserts the correct row for {@code e} except for {@code payload}, as {@code as}. */
    static void insert(JdbcClient as, LedgerEvent e, UUID invoiceId, UUID ingestId, byte[] payload) {
        as.sql("""
                        INSERT INTO outbox (event_id, tenant_id, event_type, schema_version, invoice_id,
                                            payment_ingest_id, record_hash, recorded_at, topic, partition_key, payload)
                        VALUES (:eventId, :tenant, :type, 1, :invoiceId, :ingestId, :hash, :recordedAt, :topic, :key,
                                :payload)""")
                .param("eventId", e.eventId())
                .param("tenant", e.tenantId().value())
                .param("type", e.type().wireName())
                .param("invoiceId", invoiceId)
                .param("ingestId", ingestId)
                .param("hash", e.recordHash().bytes())
                .param("recordedAt", JdbcMapping.toDb(e.recordedAt()))
                .param("topic", e.type().topic())
                .param("key", e.partitionKey())
                .param("payload", payload)
                .update();
    }

    record Forgery(String what, UnaryOperator<String> edit, String reason) {
    }

    static final String NOT_JSON = "payload is not UTF-8 JSON";
    static final String NO_DIGEST = "payload is not a v1 notification object with a payload_sha256";
    static final String WRONG_DIGEST = "payload_sha256 is not the digest recomputed from the record";
    static final String NOT_CANONICAL = "payload is not the canonical encoding";
    static final String DIFFERENT = "payload fields, values or JSON types differ from the record";

    /** Edits of a correct invoice.created payload; each must be refused, with the reason the database names. */
    static List<Forgery> invoiceForgeries(InvoiceCreated e) {
        String tenant = "\"tenant_id\":\"" + e.tenantId().value() + "\"";
        String digest = "\"payload_sha256\":\"" + e.payloadDigest().hex() + "\"";
        String flipped = e.payloadDigest().hex().charAt(0) == '0' ? "1" + e.payloadDigest().hex().substring(1)
                : "0" + e.payloadDigest().hex().substring(1);
        return List.of(
                new Forgery("duplicate key (first value differs, last wins in jsonb)",
                        s -> s.replace(tenant, "\"tenant_id\":\"someone-else\"," + tenant), NOT_CANONICAL),
                new Forgery("duplicate key (last value differs)",
                        s -> s.replace(tenant, tenant + ",\"tenant_id\":\"someone-else\""), DIFFERENT),
                new Forgery("duplicate payload_sha256", s -> s.replace(digest, digest + "," + digest), NOT_CANONICAL),
                new Forgery("unknown top-level field", s -> s.replace("," + digest, ",\"amount_minor\":100," + digest),
                        DIFFERENT),
                new Forgery("unknown nested field", s -> s.replace("\"invoice\":{", "\"invoice\":{\"extra\":1,"),
                        DIFFERENT),
                new Forgery("missing field", s -> s.replace(tenant + ",", ""), DIFFERENT),
                new Forgery("schema_version as a string", s -> s.replace("\"schema_version\":1", "\"schema_version\":\"1\""),
                        DIFFERENT),
                new Forgery("schema_version as a decimal", s -> s.replace("\"schema_version\":1", "\"schema_version\":1.0"),
                        NOT_CANONICAL),
                new Forgery("schema_version 2", s -> s.replace("\"schema_version\":1", "\"schema_version\":2"), DIFFERENT),
                new Forgery("invoice as null", s -> s.replaceFirst("\"invoice\":\\{[^}]*}", "\"invoice\":null"), DIFFERENT),
                new Forgery("record as an array", s -> s.replaceFirst("\"record\":\\{([^}]*)}", "\"record\":[$1]"),
                        NOT_JSON),
                new Forgery("upper-case record hash", s -> s.replace(e.recordHash().hex(),
                        e.recordHash().hex().toUpperCase(java.util.Locale.ROOT)), DIFFERENT),
                new Forgery("missing payload_sha256", s -> s.replace("," + digest, ""), NO_DIGEST),
                new Forgery("payload_sha256 null", s -> s.replace(digest, "\"payload_sha256\":null"), WRONG_DIGEST),
                new Forgery("wrong payload_sha256", s -> s.replace(e.payloadDigest().hex(), flipped), WRONG_DIGEST),
                new Forgery("whitespace", s -> s.replace(",", ", "), NOT_CANONICAL),
                new Forgery("field order", s -> s.replace("\"schema_version\":1," + "\"type\":\"invoice.created\"",
                        "\"type\":\"invoice.created\",\"schema_version\":1"), NOT_CANONICAL),
                new Forgery("escaped character", s -> s.replace("\"billing\"", "\"\\u0062illing\""), NOT_CANONICAL),
                new Forgery("trailing whitespace", s -> s + " ", NOT_CANONICAL),
                new Forgery("trailing content", s -> s + "{}", NOT_JSON),
                new Forgery("a JSON array", s -> "[" + s + "]", NO_DIGEST),
                new Forgery("not JSON", s -> "invoice created, trust me", NOT_JSON));
    }

    @Test
    void malformedOrForgedInvoicePayloadsAreRefusedForTheRuntimeRoleAndTheOwner() {
        TenantId t = tenant();
        UUID invoice = issue(t, "inv-1", 1000).invoice().id();               // synchronous path: not announced
        InvoiceCreated e = outbox.invoiceCreatedFor(t, invoice).orElseThrow();
        String correct = new String(EventCodec.serialize(e), StandardCharsets.UTF_8);
        for (Forgery f : invoiceForgeries(e)) {
            String forged = f.edit().apply(correct);
            assertThat(forged).as(f.what()).isNotEqualTo(correct);
            for (JdbcClient as : List.of(JDBC, OWNER)) {
                Throwable thrown = assertViolation(() -> insert(as, e, invoice, null,
                        forged.getBytes(StandardCharsets.UTF_8)), CHECK_VIOLATION, MATCHES);
                assertThat(serverError(thrown).message()).as(f.what()).contains(f.reason());
            }
        }
        assertViolation(() -> insert(JDBC, e, invoice, null, new byte[] {(byte) 0xff, '{', '}'}), CHECK_VIOLATION,
                MATCHES);
        assertThat(count("outbox", t)).isZero();
        // The correct bytes are accepted: the refusals above were about the payload alone.
        insert(JDBC, e, invoice, null, correct.getBytes(StandardCharsets.UTF_8));
        assertThat(count("outbox", t)).isOne();
    }

    @Test
    void aSelfConsistentPayloadThatDescribesOtherContentIsRefusedDespiteAValidDigest() {
        TenantId t = tenant();
        UUID invoice = issue(t, "inv-1", 1000).invoice().id();
        InvoiceCreated e = outbox.invoiceCreatedFor(t, invoice).orElseThrow();
        // Same identity, record and hash, another invoice reference, and the correct digest *for that content*:
        // it passes EventCodec.parse on its own, but it does not describe the stored invoice.
        InvoiceCreated otherRef = new InvoiceCreated(e.eventId(), t, e.recordedAt(), invoice, e.recordHash(),
                new SourceRef("billing", "inv-2"));
        byte[] forged = EventCodec.serialize(otherRef);
        EventCodec.parse(EventType.INVOICE_CREATED, EventCodec.keyBytes(otherRef), forged);
        Throwable thrown = assertViolation(() -> insert(JDBC, e, invoice, null, forged), CHECK_VIOLATION, MATCHES);
        assertThat(serverError(thrown).message()).contains(WRONG_DIGEST);
        // Another recorded_at with its own valid digest.
        InvoiceCreated otherTime = new InvoiceCreated(e.eventId(), t, e.recordedAt().plusNanos(1000), invoice,
                e.recordHash(), e.invoice());
        assertViolation(() -> insert(JDBC, e, invoice, null, EventCodec.serialize(otherTime)), CHECK_VIOLATION, MATCHES);
        // Another record hash with its own valid digest.
        InvoiceCreated otherHash = new InvoiceCreated(e.eventId(), t, e.recordedAt(), invoice,
                PayloadHash.sha256("something else"), e.invoice());
        assertViolation(() -> insert(JDBC, e, invoice, null, EventCodec.serialize(otherHash)), CHECK_VIOLATION, MATCHES);
        assertThat(count("outbox", t)).isZero();
    }

    @Test
    void forgedPaymentPayloadsAreRefusedIncludingASwappedInvoiceClaimForm() {
        TenantId t = tenant();
        UUID qualified = ingestion.ingest(paymentSub(t, "pay-1", INV, 10)).ingestId();
        UUID unqualified = ingestion.ingest(paymentSub(t, "pay-2", InvoiceReference.unqualified("inv-1"), 10)).ingestId();
        PaymentReceived q = outbox.paymentReceivedFor(t, qualified).orElseThrow();
        PaymentReceived u = outbox.paymentReceivedFor(t, unqualified).orElseThrow();

        // The claim forms are distinct statements: qualified, unqualified (source null) and none.
        PaymentReceived qAsUnqualified = new PaymentReceived(q.eventId(), t, q.recordedAt(), q.recordId(), q.recordHash(),
                q.payment(), q.transportEventId(), InvoiceClaim.unqualified("inv-1"));
        PaymentReceived qAsNone = new PaymentReceived(q.eventId(), t, q.recordedAt(), q.recordId(), q.recordHash(),
                q.payment(), q.transportEventId(), null);
        PaymentReceived uAsQualified = new PaymentReceived(u.eventId(), t, u.recordedAt(), u.recordId(), u.recordHash(),
                u.payment(), u.transportEventId(), InvoiceClaim.qualified(new SourceRef("ledgersim", "inv-1")));
        PaymentReceived otherTransport = new PaymentReceived(q.eventId(), t, q.recordedAt(), q.recordId(), q.recordHash(),
                q.payment(), "evt-other", q.invoice());
        for (PaymentReceived forged : List.of(qAsUnqualified, qAsNone, otherTransport)) {
            assertViolation(() -> insert(JDBC, q, null, qualified, EventCodec.serialize(forged)), CHECK_VIOLATION, MATCHES);
        }
        assertViolation(() -> insert(JDBC, u, null, unqualified, EventCodec.serialize(uAsQualified)), CHECK_VIOLATION,
                MATCHES);
        // The unqualified claim without its explicit "source":null.
        String noSource = new String(EventCodec.serialize(u), StandardCharsets.UTF_8)
                .replace("\"invoice\":{\"source\":null,", "\"invoice\":{");
        assertViolation(() -> insert(JDBC, u, null, unqualified, noSource.getBytes(StandardCharsets.UTF_8)),
                CHECK_VIOLATION, MATCHES);
        assertThat(count("outbox", t)).isZero();

        insert(JDBC, q, null, qualified, EventCodec.serialize(q));
        insert(JDBC, u, null, unqualified, EventCodec.serialize(u));
        assertThat(count("outbox", t)).isEqualTo(2);
    }

    @Test
    void theSqlEncoderRefusesArgumentsThatAreNotANotification() {
        assertThat(org.assertj.core.api.Assertions.catchThrowable(() -> JDBC.sql("""
                SELECT ledger_event_payload('invoice.created', 't', gen_random_uuid(), sha256('x'), now(), 's', 'r',
                                            'evt-1', NULL, NULL)""").query(byte[].class).single()))
                .hasMessageContaining("not a v1 invoice.created notification");
        assertThat(org.assertj.core.api.Assertions.catchThrowable(() -> JDBC.sql("""
                SELECT ledger_event_payload('payment.received', 't', gen_random_uuid(), sha256('x'), now(), 's', 'r',
                                            'evt-1', 'billing', NULL)""").query(byte[].class).single()))
                .hasMessageContaining("not a v1 payment.received notification");
    }
}
