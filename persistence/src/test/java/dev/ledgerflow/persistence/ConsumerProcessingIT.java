package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.events.EventCodec;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.InvoiceClaim;
import dev.ledgerflow.events.InvoiceCreated;
import dev.ledgerflow.events.LedgerEvent;
import dev.ledgerflow.events.LedgerTopics;
import dev.ledgerflow.events.PartitionKeys;
import dev.ledgerflow.events.PaymentReceived;
import dev.ledgerflow.events.SourceRef;
import dev.ledgerflow.persistence.NotificationProcessor.AlreadyComplete;
import dev.ledgerflow.persistence.NotificationProcessor.Completed;
import dev.ledgerflow.persistence.NotificationProcessor.Delivery;
import dev.ledgerflow.persistence.NotificationProcessor.Limits;
import dev.ledgerflow.persistence.NotificationProcessor.Quarantined;
import dev.ledgerflow.persistence.NotificationProcessor.Result;
import dev.ledgerflow.persistence.QuarantineRepository.Reason;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

/**
 * Stage 2C.0 (ADR-0015), without Kafka: the consumer's processing of one notification against PostgreSQL, the V7
 * markers and quarantine, and their database guards. Kafka delivery, acknowledgment and the poll loop are tested in
 * the worker module ({@code ReconciliationWorkerIT}).
 */
class ConsumerProcessingIT extends PostgresTestSupport {

    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00.123456Z");
    private static final DataSourceTransactionManager TXM = new DataSourceTransactionManager(DATA_SOURCE);
    private static final Clock CLOCK = Clock.systemUTC();
    private static final AtomicLong OFFSETS = new AtomicLong();
    /** The topic incarnation the deliveries of this test class come from (a Kafka topic id). */
    private static final UUID TOPIC_ID = UUID.randomUUID();

    private final InvoiceIssuanceService issuing = new InvoiceIssuanceService(TXM, JDBC, CLOCK, NotificationMode.OUTBOX);
    private final PaymentIngestionService ingesting = new PaymentIngestionService(TXM, JDBC, CLOCK, NotificationMode.OUTBOX);
    private final OutboxRepository outbox = new OutboxRepository(JDBC);
    private final ProcessedEventRepository markers = new ProcessedEventRepository(JDBC);
    private final QuarantineRepository quarantine = new QuarantineRepository(JDBC);

    // ---- helpers ----------------------------------------------------------------------------------------------

    private static String group() {
        return "it-group-" + HexFormat.of().formatHex(randomBytes(4));
    }

    private static byte[] randomBytes(int n) {
        byte[] b = new byte[n];
        ThreadLocalRandom.current().nextBytes(b);
        return b;
    }

    private static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }

    private static NotificationProcessor processor(String group) {
        return new NotificationProcessor(group, TXM, JDBC, CLOCK, new Limits(3, 2, 10));
    }

    private static NotificationProcessor processor(String group, Limits limits, ReconciliationFaults faults) {
        return new NotificationProcessor(group, TXM, JDBC, limits, new ReconciliationService(TXM, JDBC, CLOCK, faults));
    }

    /** A Kafka-shaped delivery of {@code event} with fresh coordinates. */
    private static Delivery delivery(LedgerEvent event) {
        return delivery(event.type().topic(), EventCodec.keyBytes(event), EventCodec.serialize(event), 1);
    }

    private static Delivery delivery(String topic, byte[] key, byte[] value, int attempt) {
        int partition = key == null ? 0
                : PartitionKeys.partitionFor(new String(key, StandardCharsets.UTF_8), LedgerTopics.PARTITIONS);
        return new Delivery(topic, TOPIC_ID, partition, OFFSETS.incrementAndGet(), key, value, attempt);
    }

    /** The genuine notification the outbox stored for this record (exact stored bytes). */
    private Delivery stored(TenantId t, UUID recordId) {
        OutboxRepository.Entry e = outbox.findByTenant(t).stream().filter(x -> x.recordId().equals(recordId))
                .findFirst().orElseThrow();
        return delivery(e.topic(), e.partitionKey().getBytes(StandardCharsets.UTF_8), e.payload(), 1);
    }

    private UUID invoice(TenantId t, String ref, long amount) {
        return issuing.issue(new InvoiceSubmission(t, "billing", ref, usd(amount), T0, null)).invoice().id();
    }

    /** An accepted delivery, ingested only (no reconciliation): the payment is PENDING_EVALUATION. */
    private IngestionResult payment(TenantId t, String ref, String invoiceRef, long amount) {
        return ingesting.ingest(PaymentSubmission.v1(t, "ledgersim", "evt-" + ref, ref,
                invoiceRef == null ? null : InvoiceReference.qualified("billing", invoiceRef), usd(amount), T0));
    }

    private String state(TenantId t, UUID paymentId) {
        return JDBC.sql("SELECT reconciliation_state FROM payments WHERE tenant_id = :t AND id = :id")
                .param("t", t.value()).param("id", paymentId).query(String.class).single();
    }

    private long count(String table, TenantId t) {
        return JDBC.sql("SELECT count(*) FROM " + table + " WHERE tenant_id = :t").param("t", t.value())
                .query(Long.class).single();
    }

    private long allocated(TenantId t, UUID invoiceId) {
        return JDBC.sql("SELECT allocated_minor FROM invoices WHERE tenant_id = :t AND id = :id")
                .param("t", t.value()).param("id", invoiceId).query(Long.class).single();
    }

    /** Every financial row of the tenant as text: used to prove that nothing changed. */
    private static String financialSnapshot(TenantId t) {
        StringBuilder out = new StringBuilder();
        for (String table : List.of("invoices", "payments", "payment_ingest", "payment_ingest_conflicts", "allocations",
                "journal_transactions", "journal_lines", "reconciliation_exceptions")) {
            out.append(table).append(':').append(ADMIN.sql("SELECT coalesce(string_agg(x::text, '|' ORDER BY x::text), '') FROM "
                    + table + " x WHERE tenant_id = :t").param("t", t.value()).query(String.class).single()).append('\n');
        }
        return out.toString();
    }

    private static void auditsClean(TenantId t) {
        assertThat(new LedgerAudit(JDBC).run().nonZero()).as("ledger audit").isEmpty();
        assertThat(new BusinessPostingAudit(JDBC).run(t).nonZero()).as("business posting audit").isEmpty();
    }

    // ---- payment.received -------------------------------------------------------------------------------------

    @Test
    void paymentNotificationReconcilesOnceAndItsMarkerCommitsWithTheAllocation() {
        TenantId t = newTenant();
        UUID inv = invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 600);
        assertThat(state(t, pay.paymentId())).isEqualTo("PENDING_EVALUATION");
        String g = group();
        NotificationProcessor p = processor(g);
        Delivery d = stored(t, pay.ingestId());

        Result first = p.process(d);
        assertThat(first).isInstanceOfSatisfying(Completed.class, c -> assertThat(c.outcome()).isEqualTo("MATCHED"));
        assertThat(state(t, pay.paymentId())).isEqualTo("RECONCILED");
        assertThat(allocated(t, inv)).isEqualTo(600);
        ProcessedEventRepository.Marker m = markers.find(g, ((Completed) first).eventId()).orElseThrow();
        assertThat(m.recordId()).isEqualTo(pay.ingestId());
        assertThat(m.outcome()).isEqualTo("MATCHED");
        assertThat(m.offset()).isEqualTo(d.offset());

        // Redelivery of the same bytes, and of a new copy at another offset: nothing more happens.
        assertThat(p.process(d)).isInstanceOf(AlreadyComplete.class);
        assertThat(p.process(stored(t, pay.ingestId()))).isInstanceOf(AlreadyComplete.class);
        assertThat(count("allocations", t)).isEqualTo(1);
        assertThat(markers.findByTenant(g, t)).hasSize(1);
        auditsClean(t);
    }

    @Test
    void aCrashAfterTheMarkerAndBeforeCommitRollsBackMarkerAndFinancialEffectTogether() {
        TenantId t = newTenant();
        UUID inv = invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 1000);
        String g = group();
        NotificationProcessor crashing = processor(g, new Limits(3, 2, 10), point -> {
            if (point == ReconciliationFaults.Point.HOOK_RAN) {
                throw new IllegalStateException("injected crash before commit");
            }
        });
        Delivery d = stored(t, pay.ingestId());
        assertThatThrownBy(() -> crashing.process(d)).hasMessageContaining("injected crash");
        assertThat(count("allocations", t)).as("allocation rolled back").isZero();
        assertThat(allocated(t, inv)).isZero();
        assertThat(state(t, pay.paymentId())).isEqualTo("PENDING_EVALUATION");
        assertThat(markers.findByTenant(g, t)).as("marker rolled back with it").isEmpty();

        assertThat(processor(g).process(d)).isInstanceOf(Completed.class);
        assertThat(count("allocations", t)).isEqualTo(1);
        assertThat(allocated(t, inv)).isEqualTo(1000);
        auditsClean(t);
    }

    @Test
    void aDuplicateBusinessPaymentIsProcessedWithoutASecondFinancialEffect() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 400);
        IngestionResult dup = ingesting.ingest(PaymentSubmission.v1(t, "ledgersim", "evt-pay-1-again", "pay-1",
                InvoiceReference.qualified("billing", "inv-1"), usd(400), T0));
        assertThat(dup.outcome()).isEqualTo(IngestionResult.Outcome.DUPLICATE_PAYMENT);
        String g = group();
        NotificationProcessor p = processor(g);
        // Out of order: the duplicate's notification first.
        assertThat(p.process(stored(t, dup.ingestId()))).isInstanceOfSatisfying(Completed.class,
                c -> assertThat(c.outcome()).isEqualTo("MATCHED"));
        assertThat(p.process(stored(t, pay.ingestId()))).isInstanceOfSatisfying(Completed.class,
                c -> assertThat(c.outcome()).isEqualTo("UNCHANGED"));
        assertThat(count("allocations", t)).isEqualTo(1);
        assertThat(markers.findByTenant(g, t)).hasSize(2);
        auditsClean(t);
    }

    @Test
    void anotherConsumerGroupHasItsOwnMarkersAndCausesNoSecondEffect() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 1000);
        String a = group();
        String b = group();
        assertThat(processor(a).process(stored(t, pay.ingestId()))).isInstanceOf(Completed.class);
        assertThat(processor(b).process(stored(t, pay.ingestId()))).isInstanceOfSatisfying(Completed.class,
                c -> assertThat(c.outcome()).isEqualTo("UNCHANGED"));
        assertThat(markers.findByTenant(a, t)).hasSize(1);
        assertThat(markers.findByTenant(b, t)).hasSize(1);
        assertThat(count("allocations", t)).isEqualTo(1);
    }

    // ---- invoice.created --------------------------------------------------------------------------------------

    /** Issues an invoice whose post-commit wake-up "crashes" (Stage 1 window): payments stay AWAITING_INVOICE. */
    private UUID invoiceWithMissedWakeUp(TenantId t, String ref, long amount) {
        InvoiceIssuanceService crashingAfterCommit = new InvoiceIssuanceService(TXM, JDBC, CLOCK, point -> {
            if (point == ReconciliationFaults.Point.INVOICE_COMMITTED) {
                throw new IllegalStateException("injected crash after the invoice commit");
            }
        }, outbox);
        assertThatThrownBy(() -> crashingAfterCommit.issue(new InvoiceSubmission(t, "billing", ref, usd(amount), T0, null)))
                .hasMessageContaining("injected crash");
        return JDBC.sql("SELECT id FROM invoices WHERE tenant_id = :t AND external_ref = :r").param("t", t.value())
                .param("r", ref).query(UUID.class).single();
    }

    @Test
    void anInvoiceNotificationIsMarkedOnlyOnceNoPaymentWaitsAnyMore() {
        TenantId t = newTenant();
        String g = group();
        NotificationProcessor p = processor(g);
        List<IngestionResult> pays = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            pays.add(payment(t, "pay-" + i, "inv-1", 200));
        }
        for (IngestionResult pay : pays) {            // payment notifications first: no invoice yet
            assertThat(p.process(stored(t, pay.ingestId()))).isInstanceOfSatisfying(Completed.class,
                    c -> assertThat(c.outcome()).isEqualTo("AWAITING_INVOICE"));
        }
        UUID inv = invoiceWithMissedWakeUp(t, "inv-1", 1000);
        Delivery invoiceNote = stored(t, inv);
        InvoiceCreated note = (InvoiceCreated) EventCodec.parse(EventType.INVOICE_CREATED, invoiceNote.key(),
                invoiceNote.value());

        // One round of 2: incomplete, not marked; the two woken payments are committed.
        NotificationProcessor oneRound = processor(g, new Limits(3, 2, 1), ReconciliationFaults.NONE);
        assertThatThrownBy(() -> oneRound.process(invoiceNote))
                .isInstanceOf(NotificationProcessor.WakeIncompleteException.class);
        assertThat(markers.find(g, note.eventId())).isEmpty();
        assertThat(allocated(t, inv)).isEqualTo(400);

        // V7 refuses a marker while payments still wait, whoever writes it.
        ProcessedEventRepository.Marker premature = new ProcessedEventRepository.Marker(g, note.eventId(), t,
                EventType.INVOICE_CREATED, inv, note.recordHash(), sha(EventCodec.serialize(note)), "WAKE_COMPLETE",
                note.type().topic(), 0, 1, null);
        assertViolation(() -> TX.executeWithoutResult(s -> markers.insertIfAbsent(premature)), CHECK_VIOLATION,
                "consumer_processed_events_matches_record");

        // The redelivery continues where the durable state stands and completes.
        assertThat(p.process(invoiceNote)).isInstanceOfSatisfying(Completed.class,
                c -> assertThat(c.outcome()).isEqualTo("WAKE_COMPLETE"));
        assertThat(allocated(t, inv)).isEqualTo(1000);
        assertThat(pays).allSatisfy(pay -> assertThat(state(t, pay.paymentId())).isEqualTo("RECONCILED"));
        assertThat(p.process(invoiceNote)).isInstanceOf(AlreadyComplete.class);
        auditsClean(t);
    }

    @Test
    void aWaitingPaymentThatFailsLeavesTheInvoiceNotificationUnmarkedUntilItSucceeds() {
        TenantId t = newTenant();
        String g = group();
        IngestionResult good = payment(t, "pay-good", "inv-1", 300);
        IngestionResult bad = payment(t, "pay-bad", "inv-1", 300);
        processor(g).process(stored(t, good.ingestId()));
        processor(g).process(stored(t, bad.ingestId()));
        UUID inv = invoiceWithMissedWakeUp(t, "inv-1", 1000);
        NotificationProcessor failingOne = processor(g, new Limits(3, 10, 10), new ReconciliationFaults() {
            @Override
            public void at(Point point) {
            }

            @Override
            public void at(Point point, UUID paymentId) {
                if (point == Point.LOCKS_HELD && paymentId.equals(bad.paymentId())) {
                    throw new IllegalStateException("injected failure for one payment");
                }
            }
        });
        Delivery note = stored(t, inv);
        assertThatThrownBy(() -> failingOne.process(note)).isInstanceOf(NotificationProcessor.WakeIncompleteException.class)
                .hasMessageContaining(bad.paymentId().toString());
        assertThat(markers.findByTenant(g, t)).extracting(ProcessedEventRepository.Marker::type)
                .doesNotContain(EventType.INVOICE_CREATED);
        assertThat(state(t, good.paymentId())).isEqualTo("RECONCILED");
        assertThat(state(t, bad.paymentId())).isEqualTo("AWAITING_INVOICE");

        assertThat(processor(g).process(note)).isInstanceOf(Completed.class);
        assertThat(state(t, bad.paymentId())).isEqualTo("RECONCILED");
        assertThat(allocated(t, inv)).isEqualTo(600);
        auditsClean(t);
    }

    // ---- verification against PostgreSQL ---------------------------------------------------------------------

    @Test
    void forgedReferencesHashesTimesAndClaimFormsAreQuarantinedAndChangeNothing() {
        TenantId t = newTenant();
        UUID inv = invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 1000);
        PaymentReceived real = outbox.paymentReceivedFor(t, pay.ingestId()).orElseThrow();
        InvoiceCreated realInvoice = outbox.invoiceCreatedFor(t, inv).orElseThrow();
        PayloadHash otherHash = PayloadHash.of(sha("other".getBytes(StandardCharsets.UTF_8)).bytes());
        String g = group();
        NotificationProcessor p = processor(g);
        String before = financialSnapshot(t);

        List<LedgerEvent> forged = List.of(
                PaymentReceived.of(t, real.recordId(), otherHash, real.payment(), real.transportEventId(), real.invoice(),
                        real.recordedAt()),
                PaymentReceived.of(t, real.recordId(), real.recordHash(), new SourceRef("ledgersim", "pay-other"),
                        real.transportEventId(), real.invoice(), real.recordedAt()),
                PaymentReceived.of(t, real.recordId(), real.recordHash(), real.payment(), "evt-other", real.invoice(),
                        real.recordedAt()),
                PaymentReceived.of(t, real.recordId(), real.recordHash(), real.payment(), real.transportEventId(),
                        InvoiceClaim.unqualified("inv-1"), real.recordedAt()),         // qualified became unqualified
                PaymentReceived.of(t, real.recordId(), real.recordHash(), real.payment(), real.transportEventId(),
                        new InvoiceClaim("billing", "inv-2"), real.recordedAt()),      // another invoice
                PaymentReceived.of(t, real.recordId(), real.recordHash(), real.payment(), real.transportEventId(), null,
                        real.recordedAt()),                                            // claim dropped
                PaymentReceived.of(t, real.recordId(), real.recordHash(), real.payment(), real.transportEventId(),
                        real.invoice(), real.recordedAt().plusNanos(1000)),
                InvoiceCreated.of(t, inv, otherHash, realInvoice.invoice(), realInvoice.recordedAt()),
                InvoiceCreated.of(t, inv, realInvoice.recordHash(), new SourceRef("billing", "inv-9"),
                        realInvoice.recordedAt()));
        for (LedgerEvent f : forged) {
            Delivery d = delivery(f);
            assertThat(p.process(d)).as("forgery %s", f).isEqualTo(new Quarantined(Reason.RECORD_MISMATCH, true));
            QuarantineRepository.Entry q = quarantine.findByGroup(g).getLast();
            assertThat(q.value()).isEqualTo(d.value());
            assertThat(q.key()).isEqualTo(d.key());
            assertThat(q.offset()).isEqualTo(d.offset());
            assertThat(q.claimedEventId()).isEqualTo(f.eventId());
            assertThat(q.claimedTenantId()).isEqualTo(t.value());
            assertThat(q.detail()).as("names fields, never values").doesNotContain("pay-other", "evt-other", "inv-9",
                    otherHash.hex());
        }
        assertThat(financialSnapshot(t)).as("no forgery changed financial state").isEqualTo(before);
        assertThat(state(t, pay.paymentId())).isEqualTo("PENDING_EVALUATION");
        assertThat(markers.findByTenant(g, t)).isEmpty();

        // The genuine notification still works afterwards.
        assertThat(p.process(stored(t, pay.ingestId()))).isInstanceOf(Completed.class);
        auditsClean(t);
    }

    @Test
    void aRecordOfAnotherTenantOrNoRecordIsRetriedBoundedlyThenQuarantinedAsNotFound() {
        TenantId a = newTenant();
        TenantId b = newTenant();
        invoice(a, "inv-1", 1000);
        IngestionResult pay = payment(a, "pay-1", "inv-1", 1000);
        PaymentReceived real = outbox.paymentReceivedFor(a, pay.ingestId()).orElseThrow();
        String g = group();
        NotificationProcessor p = processor(g);         // 3 attempts
        String beforeA = financialSnapshot(a);

        // Tenant b's message naming tenant a's record, with a's own hash and references.
        PaymentReceived crossTenant = PaymentReceived.of(b, real.recordId(), real.recordHash(), real.payment(),
                real.transportEventId(), real.invoice(), real.recordedAt());
        Delivery first = delivery(crossTenant);
        for (int attempt = 1; attempt < 3; attempt++) {
            Delivery d = new Delivery(first.topic(), TOPIC_ID, first.partition(), first.offset(), first.key(), first.value(), attempt);
            assertThatThrownBy(() -> p.process(d)).isInstanceOf(NotificationProcessor.RecordNotVisibleException.class);
        }
        Delivery last = new Delivery(first.topic(), TOPIC_ID, first.partition(), first.offset(), first.key(), first.value(), 3);
        assertThat(p.process(last)).isEqualTo(new Quarantined(Reason.RECORD_NOT_FOUND, true));
        assertThat(p.process(last)).as("redelivery of the same offset").isEqualTo(new Quarantined(Reason.RECORD_NOT_FOUND,
                false));

        InvoiceCreated nothing = InvoiceCreated.of(a, UUID.randomUUID(), real.recordHash(), new SourceRef("billing", "x"),
                T0);
        // 2E.0: the budget is the durable count of not-found attempts at these coordinates; a large in-memory
        // delivery count (which also counts unrelated failures of the offset) does not use it up.
        Delivery none = delivery(nothing.type().topic(), EventCodec.keyBytes(nothing), EventCodec.serialize(nothing), 99);
        assertThatThrownBy(() -> p.process(none)).as("first durable attempt, whatever the in-memory count")
                .isInstanceOf(NotificationProcessor.RecordNotVisibleException.class);
        assertThatThrownBy(() -> p.process(none)).isInstanceOf(NotificationProcessor.RecordNotVisibleException.class);
        assertThat(p.process(none)).isEqualTo(new Quarantined(Reason.RECORD_NOT_FOUND, true));

        assertThat(financialSnapshot(a)).isEqualTo(beforeA);
        assertThat(quarantine.findByGroup(g)).hasSize(2);
        assertThat(count("allocations", b)).isZero();
    }

    @Test
    void conflictingDeliveriesNeverTriggerReconciliation() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 1000);
        // Same business payment, different amount: PAYMENT_CONFLICT, a CONFLICT payment_ingest row pointing at pay-1.
        IngestionResult conflict = ingesting.ingest(PaymentSubmission.v1(t, "ledgersim", "evt-conflict", "pay-1",
                InvoiceReference.qualified("billing", "inv-1"), usd(999), T0));
        assertThat(conflict.outcome()).isEqualTo(IngestionResult.Outcome.PAYMENT_CONFLICT);
        // Same transport id, different content: EVENT_CONFLICT, evidence only, no payment_ingest row of its own.
        IngestionResult eventConflict = ingesting.ingest(PaymentSubmission.v1(t, "ledgersim", "evt-pay-1", "pay-1",
                InvoiceReference.qualified("billing", "inv-1"), usd(5), T0));
        assertThat(eventConflict.outcome()).isEqualTo(IngestionResult.Outcome.EVENT_CONFLICT);
        assertThat(outbox.findByTenant(t)).as("conflicts are never announced").hasSize(2);
        String g = group();
        NotificationProcessor p = processor(g);
        String before = financialSnapshot(t);

        // A perfectly formed notification for the CONFLICT row, built from its stored fields like the real thing.
        PaymentReceived forgedConflict = JDBC.sql("""
                        SELECT id, source, event_id, payment_ref, invoice_source, invoice_ref, payload_hash, received_at
                          FROM payment_ingest WHERE tenant_id = :t AND id = :id""")
                .param("t", t.value()).param("id", conflict.ingestId())
                .query((rs, n) -> PaymentReceived.of(t, rs.getObject("id", UUID.class),
                        PayloadHash.of(rs.getBytes("payload_hash")),
                        new SourceRef(rs.getString("source"), rs.getString("payment_ref")), rs.getString("event_id"),
                        new InvoiceClaim(rs.getString("invoice_source"), rs.getString("invoice_ref")),
                        rs.getTimestamp("received_at").toInstant()))
                .single();
        assertThat(p.process(delivery(forgedConflict))).isEqualTo(new Quarantined(Reason.RECORD_NOT_ELIGIBLE, true));
        assertThat(state(t, pay.paymentId())).as("the conflicting delivery did not reconcile pay-1")
                .isEqualTo("PENDING_EVALUATION");

        // A notification naming the EVENT_CONFLICT evidence id: no such delivery.
        PaymentReceived forgedEventConflict = PaymentReceived.of(t, eventConflict.conflictId(),
                forgedConflict.recordHash(), forgedConflict.payment(), "evt-pay-1", forgedConflict.invoice(), T0);
        Delivery d = delivery(forgedEventConflict.type().topic(), EventCodec.keyBytes(forgedEventConflict),
                EventCodec.serialize(forgedEventConflict), 1);
        for (int attempt = 1; attempt < 3; attempt++) {                   // the durable not-found budget is 3
            assertThatThrownBy(() -> p.process(d)).isInstanceOf(NotificationProcessor.RecordNotVisibleException.class);
        }
        assertThat(p.process(d)).isEqualTo(new Quarantined(Reason.RECORD_NOT_FOUND, true));

        assertThat(financialSnapshot(t)).isEqualTo(before);
        assertThat(markers.findByTenant(g, t)).isEmpty();
        // The genuine accepted delivery reconciles pay-1 as accepted.
        assertThat(p.process(stored(t, pay.ingestId()))).isInstanceOfSatisfying(Completed.class,
                c -> assertThat(c.outcome()).isEqualTo("MATCHED"));
        auditsClean(t);
    }

    @Test
    void contractViolationsAreQuarantinedWithTheirReasonAndRawBytes() {
        TenantId t = newTenant();
        UUID inv = invoice(t, "inv-1", 1000);
        Delivery genuine = stored(t, inv);
        String g = group();
        NotificationProcessor p = processor(g);
        byte[] json = genuine.value();
        String text = new String(json, StandardCharsets.UTF_8);
        record Case(Delivery d, Reason reason) {
        }
        List<Case> cases = List.of(
                new Case(delivery(genuine.topic(), genuine.key(), "not json".getBytes(StandardCharsets.UTF_8), 1),
                        Reason.MALFORMED_JSON),
                new Case(delivery(genuine.topic(), genuine.key(), null, 1), Reason.MALFORMED_JSON),
                new Case(delivery(genuine.topic(), genuine.key(), text.replace("\"schema_version\":1", "\"schema_version\":2")
                        .getBytes(StandardCharsets.UTF_8), 1), Reason.UNSUPPORTED_VERSION),
                new Case(delivery(EventType.PAYMENT_RECEIVED.topic(), genuine.key(), json, 1), Reason.WRONG_TOPIC_TYPE),
                new Case(delivery(genuine.topic(), (t.value() + "/billing/inv-2").getBytes(StandardCharsets.UTF_8), json, 1),
                        Reason.KEY_MISMATCH),
                new Case(delivery(genuine.topic(), null, json, 1), Reason.KEY_MISMATCH),
                new Case(delivery(genuine.topic(), genuine.key(), text.replace("inv-1", "inv-2")
                        .getBytes(StandardCharsets.UTF_8), 1), null),          // key or digest: either is permanent
                new Case(delivery("ledger.other.v1", genuine.key(), json, 1), Reason.UNEXPECTED_TOPIC));
        for (Case c : cases) {
            Result r = p.process(c.d());
            assertThat(r).isInstanceOf(Quarantined.class);
            if (c.reason() != null) {
                assertThat(((Quarantined) r).reason()).as("%s", c).isEqualTo(c.reason());
            }
            QuarantineRepository.Entry q = quarantine.findByGroup(g).getLast();
            assertThat(q.value()).isEqualTo(c.d().value());
            assertThat(q.key()).isEqualTo(c.d().key());
            assertThat(q.topic()).isEqualTo(c.d().topic());
            assertThat(q.offset()).isEqualTo(c.d().offset());
            assertThat(q.detail()).hasSizeLessThanOrEqualTo(QuarantineRepository.MAX_DETAIL_LENGTH);
        }
        assertThat(quarantine.findByGroup(g)).hasSize(cases.size());
        assertThat(markers.findByTenant(g, t)).isEmpty();
        assertThat(p.process(genuine)).isInstanceOf(Completed.class);
    }

    // ---- concurrency ------------------------------------------------------------------------------------------

    @Test
    void concurrentDeliveriesOfOneNotificationCauseOneEffectAndOneMarker() throws Exception {
        TenantId t = newTenant();
        UUID inv = invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 700);
        String g = group();
        Delivery d = stored(t, pay.ingestId());
        List<Result> results = race(8, i -> processor(g).process(d));
        assertThat(results).allSatisfy(r -> assertThat(r).isInstanceOfAny(Completed.class, AlreadyComplete.class));
        assertThat(count("allocations", t)).isEqualTo(1);
        assertThat(allocated(t, inv)).isEqualTo(700);
        assertThat(markers.findByTenant(g, t)).singleElement()
                .satisfies(m -> assertThat(m.outcome()).isEqualTo("MATCHED"));
        auditsClean(t);
    }

    @Test
    void concurrentPaymentAndInvoiceNotificationsNeverOverAllocate() throws Exception {
        TenantId t = newTenant();
        List<IngestionResult> pays = new ArrayList<>();
        for (int i = 0; i < 7; i++) {
            pays.add(payment(t, "pay-" + i, "inv-1", 300));     // 2100 claimed against 1000
        }
        String g = group();
        for (int i = 0; i < 3; i++) {                           // some wait before the invoice exists
            processor(g).process(stored(t, pays.get(i).ingestId()));
        }
        UUID inv = invoiceWithMissedWakeUp(t, "inv-1", 1000);
        List<Delivery> all = new ArrayList<>();
        all.add(stored(t, inv));
        pays.forEach(pay -> all.add(stored(t, pay.ingestId())));
        List<Result> results = race(all.size(), i -> processor(g).process(all.get(i)));
        assertThat(results).allSatisfy(r -> assertThat(r).isInstanceOfAny(Completed.class, AlreadyComplete.class));

        assertThat(allocated(t, inv)).as("exactly the invoice amount, never more").isEqualTo(1000);
        long allocations = JDBC.sql("SELECT coalesce(sum(amount_minor), 0) FROM allocations WHERE tenant_id = :t")
                .param("t", t.value()).query(Long.class).single();
        assertThat(allocations).isEqualTo(1000);
        // Which payment gets the residual depends on the interleaving; the totals do not.
        long applied = JDBC.sql("SELECT sum(amount_minor - unapplied_minor) FROM payments WHERE tenant_id = :t")
                .param("t", t.value()).query(Long.class).single();
        assertThat(applied).isEqualTo(1000);
        assertThat(pays).allSatisfy(pay -> assertThat(state(t, pay.paymentId())).isIn("RECONCILED", "NEEDS_REVIEW"));
        assertThat(markers.findByTenant(g, t)).hasSize(8);
        auditsClean(t);
    }

    private interface Task {
        Result run(int i) throws Exception;
    }

    private static List<Result> race(int n, Task task) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(n);
        try {
            CyclicBarrier start = new CyclicBarrier(n);
            List<Future<Result>> futures = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                int index = i;
                Callable<Result> c = () -> {
                    start.await(10, TimeUnit.SECONDS);
                    return task.run(index);
                };
                futures.add(pool.submit(c));
            }
            List<Result> out = new ArrayList<>();
            for (Future<Result> f : futures) {
                out.add(f.get(60, TimeUnit.SECONDS));
            }
            return out;
        } finally {
            pool.shutdownNow();
        }
    }

    // ---- V7 guards --------------------------------------------------------------------------------------------

    private static PayloadHash sha(byte[] bytes) {
        try {
            return PayloadHash.of(java.security.MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String insertMarkerSql(String group, UUID eventId, TenantId t, String type, UUID invoiceId,
                                          UUID ingestId, PayloadHash recordHash, PayloadHash message, String outcome,
                                          String topic, int partition, String processedAt) {
        return "INSERT INTO consumer_processed_events (consumer_group, event_id, tenant_id, event_type, invoice_id, "
                + "payment_ingest_id, record_hash, message_sha256, outcome, topic, kafka_partition, kafka_offset"
                + (processedAt == null ? "" : ", processed_at") + ") VALUES ('" + group + "', '" + eventId + "', '"
                + t.value() + "', '" + type + "', " + (invoiceId == null ? "NULL" : "'" + invoiceId + "'") + ", "
                + (ingestId == null ? "NULL" : "'" + ingestId + "'") + ", '\\x" + recordHash.hex() + "', '\\x"
                + message.hex() + "', '" + outcome + "', '" + topic + "', " + partition + ", 0"
                + (processedAt == null ? "" : ", " + processedAt) + ")";
    }

    @Test
    void v7RefusesMarkersThatDoNotNameTheGenuineNotificationOfAnEvaluatedRecord() {
        TenantId t = newTenant();
        TenantId other = newTenant();
        UUID inv = invoice(t, "inv-1", 1000);
        IngestionResult pending = payment(t, "pay-1", "inv-1", 100);
        InvoiceCreated note = outbox.invoiceCreatedFor(t, inv).orElseThrow();
        PaymentReceived payNote = outbox.paymentReceivedFor(t, pending.ingestId()).orElseThrow();
        PayloadHash msg = sha(EventCodec.serialize(note));
        PayloadHash payMsg = sha(EventCodec.serialize(payNote));
        String g = group();
        String c = "consumer_processed_events_matches_record";

        assertViolation(() -> JDBC.sql(insertMarkerSql(g, UUID.randomUUID(), t, "invoice.created", inv, null,
                note.recordHash(), msg, "WAKE_COMPLETE", "ledger.invoice.v1", 0, null)).update(), CHECK_VIOLATION, c);
        assertViolation(() -> JDBC.sql(insertMarkerSql(g, note.eventId(), t, "invoice.created", inv, null, payMsg, msg,
                "WAKE_COMPLETE", "ledger.invoice.v1", 0, null)).update(), CHECK_VIOLATION, c);       // wrong record hash
        assertViolation(() -> JDBC.sql(insertMarkerSql(g, note.eventId(), t, "invoice.created", inv, null,
                note.recordHash(), payMsg, "WAKE_COMPLETE", "ledger.invoice.v1", 0, null)).update(), CHECK_VIOLATION, c);
        assertViolation(() -> JDBC.sql(insertMarkerSql(g, note.eventId(), t, "invoice.created", inv, null,
                note.recordHash(), msg, "WAKE_COMPLETE", "ledger.invoice.v1", 0, "now() - interval '1 day'")).update(),
                CHECK_VIOLATION, c);                                                                 // chosen time
        assertViolation(() -> JDBC.sql(insertMarkerSql(g, payNote.eventId(), t, "payment.received", null,
                pending.ingestId(), payNote.recordHash(), payMsg, "MATCHED", "ledger.payment.v1", 0, null)).update(),
                CHECK_VIOLATION, c);                                                                 // not evaluated yet
        assertViolation(() -> JDBC.sql(insertMarkerSql(g, note.eventId(), other, "invoice.created", inv, null,
                note.recordHash(), msg, "WAKE_COMPLETE", "ledger.invoice.v1", 0, null)).update(),
                CHECK_VIOLATION, c);                    // other tenant: the trigger finds no such invoice (FK is second)
        assertViolation(() -> JDBC.sql(insertMarkerSql("Bad Group", note.eventId(), t, "invoice.created", inv, null,
                note.recordHash(), msg, "WAKE_COMPLETE", "ledger.invoice.v1", 0, null)).update(),
                CHECK_VIOLATION, "consumer_processed_events_group_format");
        assertViolation(() -> JDBC.sql(insertMarkerSql(g, note.eventId(), t, "invoice.created", inv, null,
                note.recordHash(), msg, "WAKE_COMPLETE", "ledger.invoice.v1", 8, null)).update(),
                CHECK_VIOLATION, "consumer_processed_events_partition_range");
        assertViolation(() -> JDBC.sql(insertMarkerSql(g, note.eventId(), t, "invoice.created", inv, null,
                note.recordHash(), msg, "MATCHED", "ledger.invoice.v1", 0, null)).update(),
                CHECK_VIOLATION, "consumer_processed_events_record_matches_type");

        // The correct marker is accepted, then immutable for the runtime role and the owner.
        JDBC.sql(insertMarkerSql(g, note.eventId(), t, "invoice.created", inv, null, note.recordHash(), msg,
                "WAKE_COMPLETE", "ledger.invoice.v1", 0, null)).update();
        String where = " WHERE consumer_group = '" + g + "'";
        assertDeniedToRuntimeAndRefusedForOwner("UPDATE consumer_processed_events SET outcome = 'WAKE_COMPLETE'" + where,
                "immutable");
        assertDeniedToRuntimeAndRefusedForOwner("DELETE FROM consumer_processed_events" + where, "immutable");
        assertDeniedToRuntimeAndRefusedForOwner("TRUNCATE consumer_processed_events", "immutable");
    }

    @Test
    void v7RefusesAMarkerForAConflictingDelivery() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 1000);
        processor(group()).process(stored(t, pay.ingestId()));          // pay-1 is now evaluated
        IngestionResult conflict = ingesting.ingest(PaymentSubmission.v1(t, "ledgersim", "evt-c", "pay-1",
                InvoiceReference.qualified("billing", "inv-1"), usd(1), T0));
        UUID eventId = JDBC.sql("SELECT ledger_event_id('payment.received', :t, :id)").param("t", t.value())
                .param("id", conflict.ingestId()).query(UUID.class).single();
        PayloadHash hash = JDBC.sql("SELECT payload_hash FROM payment_ingest WHERE id = :id").param("id", conflict.ingestId())
                .query((rs, n) -> PayloadHash.of(rs.getBytes(1))).single();
        assertViolation(() -> JDBC.sql(insertMarkerSql(group(), eventId, t, "payment.received", null, conflict.ingestId(),
                hash, hash, "UNCHANGED", "ledger.payment.v1", 0, null)).update(), CHECK_VIOLATION,
                "consumer_processed_events_matches_record");
    }

    @Test
    void quarantineIsAppendOnlyAtDatabaseTimeAndOncePerCoordinates() {
        String g = group();
        assertThat(quarantine.record(g, "ledger.invoice.v1", TOPIC_ID, 3, 42, null, new byte[] {1, 2}, Reason.MALFORMED_JSON,
                "x", null, null)).isTrue();
        // The same record redelivered (crash before the acknowledgment): nothing new, even with another reason.
        assertThat(quarantine.record(g, "ledger.invoice.v1", TOPIC_ID, 3, 42, null, new byte[] {1, 2}, Reason.TOO_LARGE,
                "again", null, null)).isFalse();
        assertThat(quarantine.findByGroup(g)).singleElement().satisfies(q -> {
            assertThat(q.value()).containsExactly(1, 2);
            assertThat(q.detail()).isEqualTo("x");
        });
        assertThat(quarantine.record(g, "ledger.invoice.v1", TOPIC_ID, 3, 43, null, null, Reason.MALFORMED_JSON,
                "d".repeat(2000), null, null)).isTrue();
        assertThat(quarantine.findByGroup(g).getLast().detail()).hasSize(QuarantineRepository.MAX_DETAIL_LENGTH);

        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_quarantine (consumer_group, topic, topic_id, kafka_partition, kafka_offset, reason, detail,
                                                 quarantined_at)
                VALUES ('%s', 't', gen_random_uuid(), 0, 1, 'MALFORMED_JSON', 'x', now() - interval '1 hour')""".formatted(g)).update(),
                CHECK_VIOLATION, "consumer_quarantine_database_time");
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_quarantine (consumer_group, topic, topic_id, kafka_partition, kafka_offset, reason, detail)
                VALUES ('%s', 't', gen_random_uuid(), 0, 2, 'SOMETHING_ELSE', 'x')""".formatted(g)).update(),
                CHECK_VIOLATION, "consumer_quarantine_reason_valid");
        String where = " WHERE consumer_group = '" + g + "'";
        assertDeniedToRuntimeAndRefusedForOwner("UPDATE consumer_quarantine SET detail = 'y'" + where, "immutable");
        assertDeniedToRuntimeAndRefusedForOwner("DELETE FROM consumer_quarantine" + where, "immutable");
        assertDeniedToRuntimeAndRefusedForOwner("TRUNCATE consumer_quarantine", "immutable");
    }

    @Test
    void aDifferentRecordAtStoredCoordinatesFailsClosedAndIsReported() {
        String g = group();
        String topic = EventType.PAYMENT_RECEIVED.topic();
        byte[] key = "k".getBytes(StandardCharsets.UTF_8);
        assertThat(quarantine.record(g, topic, TOPIC_ID, 5, 7, key, new byte[] {1, 2}, Reason.MALFORMED_JSON, "x", null, null))
                .isTrue();
        assertThat(quarantine.record(g, topic, TOPIC_ID, 5, 8, null, new byte[0], Reason.MALFORMED_JSON, "x", null, null))
                .isTrue();
        record Case(long offset, byte[] key, byte[] value, String names) {
        }
        List<Case> collisions = List.of(
                new Case(7, key, new byte[] {1, 3}, "value differs"),
                new Case(7, "K".getBytes(StandardCharsets.UTF_8), new byte[] {1, 2}, "key differs"),
                new Case(7, null, new byte[] {1, 2}, "key stored non-null, delivered null"),
                new Case(7, key, null, "value stored non-null, delivered null"),
                new Case(8, new byte[0], new byte[0], "key stored null, delivered non-null"),
                new Case(8, null, null, "value stored non-null, delivered null"));   // empty is not null
        for (Case c : collisions) {
            assertThatThrownBy(() -> quarantine.record(g, topic, TOPIC_ID, 5, c.offset(), c.key(), c.value(),
                    Reason.MALFORMED_JSON, "y", null, null))
                    .as("%s", c.names())
                    .isInstanceOf(QuarantineRepository.CollisionException.class)
                    .hasMessageContaining(topic + "-5@" + c.offset())
                    .hasMessageContaining(c.names())
                    .hasMessageContaining("not acknowledged");
        }
        assertThat(quarantine.findByGroup(g)).as("nothing new, nothing changed").hasSize(2)
                .allSatisfy(q -> assertThat(q.detail()).isEqualTo("x"));

        // Through the processor: a malformed record at those coordinates is not reported as quarantined.
        NotificationProcessor p = processor(g);
        Delivery reused = new Delivery(topic, TOPIC_ID, 5, 7, key, "{".getBytes(StandardCharsets.UTF_8), 1);
        assertThatThrownBy(() -> p.process(reused)).isInstanceOf(QuarantineRepository.CollisionException.class);
        assertThat(p.process(new Delivery(topic, TOPIC_ID, 5, 7, key, new byte[] {1, 2}, 1)))
                .as("the same bytes again are the existing entry")
                .isEqualTo(new Quarantined(Reason.MALFORMED_JSON, false));
        assertThat(quarantine.findByGroup(g)).hasSize(2);
    }

    @Test
    void theSameCoordinatesOfAnotherTopicIncarnationAreADifferentRecord() {
        String g = group();
        String topic = EventType.PAYMENT_RECEIVED.topic();
        UUID a = UUID.randomUUID();
        UUID b = UUID.randomUUID();
        byte[] x = {1, 2};
        byte[] y = {3, 4};
        assertThat(quarantine.record(g, topic, a, 5, 7, null, x, Reason.MALFORMED_JSON, "a", null, null)).isTrue();
        // The recreated topic's offset 7: another record, stored beside the first, nothing stalls.
        assertThat(quarantine.record(g, topic, b, 5, 7, null, y, Reason.MALFORMED_JSON, "b", null, null)).isTrue();
        // Identical bytes in a third incarnation are still a record of their own.
        UUID c = UUID.randomUUID();
        assertThat(quarantine.record(g, topic, c, 5, 7, null, x, Reason.MALFORMED_JSON, "c", null, null)).isTrue();
        // Redeliveries within an incarnation are the existing entry; a different record there still fails closed.
        assertThat(quarantine.record(g, topic, b, 5, 7, null, y, Reason.TOO_LARGE, "again", null, null)).isFalse();
        assertThatThrownBy(() -> quarantine.record(g, topic, a, 5, 7, null, y, Reason.MALFORMED_JSON, "z", null, null))
                .isInstanceOf(QuarantineRepository.CollisionException.class)
                .hasMessageContaining(topic + "-5@7")
                .hasMessageContaining(a.toString())
                .hasMessageContaining("value differs");
        assertThat(quarantine.findByGroup(g)).hasSize(3)
                .extracting(QuarantineRepository.Entry::topicId, QuarantineRepository.Entry::detail)
                .containsExactlyInAnyOrder(org.assertj.core.groups.Tuple.tuple(a, "a"),
                        org.assertj.core.groups.Tuple.tuple(b, "b"), org.assertj.core.groups.Tuple.tuple(c, "c"));

        // Through the processor: the delivery's verified incarnation is what is stored.
        NotificationProcessor p = processor(g);
        UUID d = UUID.randomUUID();
        assertThat(p.process(new Delivery(topic, d, 5, 7, null, x, 1))).isEqualTo(new Quarantined(Reason.MALFORMED_JSON, true));
        assertThat(quarantine.findByGroup(g)).filteredOn(q -> d.equals(q.topicId())).singleElement()
                .satisfies(q -> assertThat(q.value()).isEqualTo(x));
    }

    @Test
    void nothingIsQuarantinedWithoutAKnownTopicIncarnation() {
        String g = group();
        String topic = EventType.PAYMENT_RECEIVED.topic();
        for (UUID bad : java.util.Arrays.asList(null, new UUID(0, 0), new UUID(0, 1))) {
            assertThatThrownBy(() -> new Delivery(topic, bad, 0, 1, null, new byte[] {1}, 1))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> quarantine.record(g, topic, bad, 0, 1, null, new byte[] {1}, Reason.MALFORMED_JSON,
                    "x", null, null)).isInstanceOf(IllegalArgumentException.class);
        }
        // The database refuses it too, whoever writes it (V8).
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_quarantine (consumer_group, topic, kafka_partition, kafka_offset, reason, detail)
                VALUES (:g, 't', 0, 1, 'MALFORMED_JSON', 'x')""").param("g", g).update(),
                CHECK_VIOLATION, "consumer_quarantine_topic_id_required");
        for (String reserved : List.of("00000000-0000-0000-0000-000000000000", "00000000-0000-0000-0000-000000000001")) {
            assertViolation(() -> JDBC.sql("""
                    INSERT INTO consumer_quarantine (consumer_group, topic, topic_id, kafka_partition, kafka_offset,
                                                     reason, detail)
                    VALUES (:g, 't', CAST(:id AS uuid), 0, 2, 'MALFORMED_JSON', 'x')""").param("g", g).param("id", reserved)
                    .update(), CHECK_VIOLATION, "consumer_quarantine_topic_id_assignable");
        }
        assertThat(quarantine.findByGroup(g)).isEmpty();
    }

    @Test
    void quarantineDetailIsAFixedTemplateAndTheRawBytesArePreservedExactly() {
        String g = group();
        NotificationProcessor p = processor(g);
        String topic = EventType.PAYMENT_RECEIVED.topic();
        String secret = "hunter2-Secret";
        String bearer = "Bearer sk-live-abc123";
        List<byte[]> values = List.of(
                ("{\"schema_version\":1,\u0000\"x\":1}").getBytes(StandardCharsets.UTF_8),                 // raw NUL
                ("{\"schema_version\":1,\"a\\u0000b\":\"" + secret + "\"}").getBytes(StandardCharsets.UTF_8), // escaped NUL in a field name
                ("\u001b[31m{\"schema_version\":1}\r\n\u0007\u0008\u007f").getBytes(StandardCharsets.UTF_8),  // control chars
                ("{\"schema_version\":1,\"password\":\"" + secret + "\",\"authorization\":\"" + bearer + "\"}")
                        .getBytes(StandardCharsets.UTF_8),
                ("password=" + secret + "&token=" + bearer + "\u0000").getBytes(StandardCharsets.UTF_8),
                new byte[] {(byte) 0xff, (byte) 0xfe, 0, 0x1b, (byte) 0xc3});                                // not UTF-8
        byte[] key = ("tenant\u0000/" + secret + "\u001b").getBytes(StandardCharsets.UTF_8);
        long offset = 0;
        for (byte[] value : values) {
            for (byte[] k : java.util.Arrays.asList(key, null)) {
                long o = offset++;
                Result r = p.process(new Delivery(topic, TOPIC_ID, 1, o, k, value, 1));
                assertThat(r).isInstanceOf(Quarantined.class);
                Reason reason = ((Quarantined) r).reason();
                QuarantineRepository.Entry q = quarantine.findByGroup(g).getLast();
                assertThat(q.offset()).isEqualTo(o);
                assertThat(q.value()).as("raw value, byte for byte").isEqualTo(value);
                assertThat(q.key()).as("raw key, byte for byte, nullness kept").isEqualTo(k);
                assertThat(q.detail()).isEqualTo("event contract violation " + reason
                        + "; parser message not stored, see record_key/record_value");
                assertThat(q.detail()).matches("[ -~]+").doesNotContain(secret, "sk-live", "password", "Bearer");
                assertThat(q.claimedTenantId()).isNull();
                assertThat(q.claimedEventId()).isNull();
            }
        }
        assertThat(quarantine.findByGroup(g)).hasSize(values.size() * 2);

        // The database refuses unsafe detail text and an unvalidated claimed tenant, even from the owner.
        for (String detail : List.of("a\u0001b", "line\nbreak", "tab\there", "\u001b[0m", "caf\u00e9")) {
            assertViolation(() -> JDBC.sql("""
                    INSERT INTO consumer_quarantine (consumer_group, topic, topic_id, kafka_partition, kafka_offset, reason, detail)
                    VALUES (:g, 't', gen_random_uuid(), 0, 900, 'MALFORMED_JSON', :d)""").param("g", g).param("d", detail).update(),
                    CHECK_VIOLATION, "consumer_quarantine_detail_printable");
        }
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_quarantine (consumer_group, topic, topic_id, kafka_partition, kafka_offset, reason, detail,
                                                 claimed_tenant_id)
                VALUES (:g, 't', gen_random_uuid(), 0, 901, 'MALFORMED_JSON', 'x', 'Tenant One')""").param("g", g).update(),
                CHECK_VIOLATION, "consumer_quarantine_claimed_tenant_bounded");
    }

    @Test
    void everyContractReasonHasAQuarantineReasonTheDatabaseAccepts() {
        String g = group();
        long offset = 1000;
        Set<String> accepted = new java.util.HashSet<>();
        for (Reason r : Reason.values()) {
            quarantine.record(g, "ledger.payment.v1", TOPIC_ID, 0, offset++, null, null, r, "reason check", null, null);
            accepted.add(r.name());
        }
        for (dev.ledgerflow.events.EventContractException.Reason c : dev.ledgerflow.events.EventContractException.Reason.values()) {
            assertThat(accepted).contains(Reason.of(c).name());
        }
        assertThat(quarantine.findByGroup(g)).hasSize(Reason.values().length);
    }
}
