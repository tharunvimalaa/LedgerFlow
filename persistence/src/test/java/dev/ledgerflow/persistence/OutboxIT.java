package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.events.EventCodec;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.InvoiceCreated;
import dev.ledgerflow.events.LedgerEvent;
import dev.ledgerflow.events.PartitionKeys;
import dev.ledgerflow.events.PaymentReceived;
import dev.ledgerflow.events.SourceRef;
import dev.ledgerflow.persistence.IngestionResult.Outcome;
import dev.ledgerflow.persistence.OutboxRepository.Entry;
import dev.ledgerflow.persistence.ReconciliationFaults.Point;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Stage 2B, atomic notification creation (ADR-0014): the outbox row commits with its financial record or not at
 * all, exactly once per new record, never for a conflict or a replay, and the database refuses a row that does
 * not describe its record. Every tenant is audited afterwards ({@link ReconciliationTestSupport}).
 */
class OutboxIT extends ReconciliationTestSupport {

    static final InvoiceReference UNQUALIFIED = InvoiceReference.unqualified("inv-1");

    final OutboxRepository outbox = new OutboxRepository(JDBC);
    final InvoiceIssuanceService notifyingIssuance =
            new InvoiceIssuanceService(TXM, JDBC, Clock.systemUTC(), NotificationMode.OUTBOX);
    final PaymentIntake notifyingIntake = new PaymentIntake(TXM, JDBC, Clock.systemUTC(), NotificationMode.OUTBOX);
    final PaymentIngestionService notifyingIngestion =
            new PaymentIngestionService(TXM, JDBC, Clock.systemUTC(), NotificationMode.OUTBOX);

    static long outboxRows(TenantId t) {
        return count("outbox", t);
    }

    /** The stored row is a valid v1 Kafka record: it parses with the stored key, and is exactly {@code expected}. */
    static void assertWireForm(Entry row, LedgerEvent expected) {
        LedgerEvent parsed = EventCodec.parse(row.type(), row.partitionKey().getBytes(StandardCharsets.UTF_8),
                row.payload());
        assertThat(parsed).isEqualTo(expected);
        assertThat(row.payload()).isEqualTo(EventCodec.serialize(expected));
        assertThat(row.eventId()).isEqualTo(expected.eventId());
        assertThat(row.topic()).isEqualTo(expected.type().topic());
        assertThat(row.partitionKey()).isEqualTo(expected.partitionKey());
        assertThat(row.recordHash()).isEqualTo(expected.recordHash());
        assertThat(row.recordedAt()).isEqualTo(expected.recordedAt());
        assertThat(row.status()).isEqualTo(OutboxRepository.Status.PENDING);
        assertThat(row.attempts()).isZero();
        assertThat(row.leaseToken()).isNull();
        assertThat(row.leaseExpiresAt()).isNull();
        assertThat(row.lastError()).isNull();
        assertThat(row.publishedAt()).isNull();
    }

    static Instant column(String sql, TenantId t, UUID id) {
        return JDBC.sql(sql).param("t", t.value()).param("id", id)
                .query((rs, n) -> rs.getObject(1, java.time.OffsetDateTime.class).toInstant()).single();
    }

    // ---- what is written ------------------------------------------------------------------------------------

    @Nested
    class Creation {

        @Test
        void aNewInvoiceWritesExactlyOneInvoiceCreatedRowBuiltFromTheStoredRow() {
            TenantId t = tenant();
            InvoiceIssuanceService.Result r = notifyingIssuance.issue(invoiceSub(t, "inv-1", 125_000));
            assertThat(r.outcome()).isEqualTo(InvoiceIssuanceService.Outcome.CREATED);

            List<Entry> rows = outbox.findByTenant(t);
            assertThat(rows).hasSize(1);
            Entry row = rows.getFirst();
            Instant createdAt = column("SELECT created_at FROM invoices WHERE tenant_id = :t AND id = :id", t,
                    r.invoice().id());
            InvoiceCreated expected = InvoiceCreated.of(t, r.invoice().id(), r.invoice().payloadHash(),
                    new SourceRef("billing", "inv-1"), createdAt);
            assertWireForm(row, expected);
            assertThat(row.type()).isEqualTo(EventType.INVOICE_CREATED);
            assertThat(row.recordId()).isEqualTo(r.invoice().id());
            assertThat(row.partitionKey()).isEqualTo(t.value() + "/billing/inv-1");
            // recorded_at is the persisted column, not the business issue time and not a later clock reading.
            assertThat(row.recordedAt()).isEqualTo(createdAt).isNotEqualTo(T0);
            // Rebuilding from the stored invoice, later and outside the transaction, gives the same bytes.
            assertThat(EventCodec.serialize(outbox.invoiceCreatedFor(t, r.invoice().id()).orElseThrow()))
                    .isEqualTo(row.payload());
        }

        @Test
        void theDefaultSynchronousPathWritesNoNotificationAtAll() {
            TenantId t = tenant();
            issue(t, "inv-1", 1000);
            pay(t, "pay-1", INV, 1000);
            pay(t, "pay-2", null, 10);
            assertThat(outboxRows(t)).isZero();
            assertThat(count("payment_ingest", t)).isEqualTo(2);
        }

        @Test
        void anInvoiceReplayOrConflictWritesNothing() {
            TenantId t = tenant();
            notifyingIssuance.issue(invoiceSub(t, "inv-1", 1000));
            assertThat(notifyingIssuance.issue(invoiceSub(t, "inv-1", 1000)).outcome())
                    .isEqualTo(InvoiceIssuanceService.Outcome.REPLAYED);
            assertThat(notifyingIssuance.issue(invoiceSub(t, "inv-1", 999)).outcome())
                    .isEqualTo(InvoiceIssuanceService.Outcome.CONFLICT);
            assertThat(outboxRows(t)).isOne();
        }

        @Test
        void acceptedAndDuplicateDeliveriesAreAnnouncedConflictsAndReplaysAreNot() {
            TenantId t = tenant();
            notifyingIssuance.issue(invoiceSub(t, "inv-1", 1000));
            PaymentSubmission first = paymentSub(t, "pay-1", INV, 400);

            PaymentIntake.Result accepted = notifyingIntake.receive(first);
            assertThat(accepted.ingestion().outcome()).isEqualTo(Outcome.ACCEPTED);
            PaymentIntake.Result replay = notifyingIntake.receive(first);
            assertThat(replay.ingestion().replayed()).isTrue();
            // Same business payment under a new transport id: a legitimate new delivery, announced on its own.
            PaymentSubmission duplicate = PaymentSubmission.v1(t, "ledgersim", "evt-pay-1-again", "pay-1", INV,
                    usd(400), T0);
            PaymentIntake.Result dup = notifyingIntake.receive(duplicate);
            assertThat(dup.ingestion().outcome()).isEqualTo(Outcome.DUPLICATE_PAYMENT);
            assertThat(notifyingIntake.receive(duplicate).ingestion().replayed()).isTrue();
            // Same business identity, different amount: a conflicting delivery.
            PaymentIntake.Result paymentConflict = notifyingIntake.receive(PaymentSubmission.v1(t, "ledgersim",
                    "evt-pay-1-bad", "pay-1", INV, usd(401), T0));
            assertThat(paymentConflict.ingestion().outcome()).isEqualTo(Outcome.PAYMENT_CONFLICT);
            // Same transport id, different payload.
            PaymentIntake.Result eventConflict = notifyingIntake.receive(paymentSub(t, "pay-1", INV, 402));
            assertThat(eventConflict.ingestion().outcome()).isEqualTo(Outcome.EVENT_CONFLICT);

            List<Entry> payments = outbox.findByTenant(t).stream()
                    .filter(e -> e.type() == EventType.PAYMENT_RECEIVED).toList();
            assertThat(payments).extracting(Entry::recordId)
                    .containsExactlyInAnyOrder(accepted.ingestion().ingestId(), dup.ingestion().ingestId());
            assertThat(payments).extracting(Entry::eventId).doesNotHaveDuplicates();
            assertThat(payments).extracting(Entry::recordId)
                    .doesNotContain(paymentConflict.ingestion().ingestId());
            for (Entry row : payments) {
                assertWireForm(row, outbox.paymentReceivedFor(t, row.recordId()).orElseThrow());
                assertThat(row.recordedAt()).isEqualTo(column(
                        "SELECT received_at FROM payment_ingest WHERE tenant_id = :t AND id = :id", t, row.recordId()));
            }
            assertThat(outboxRows(t)).isEqualTo(3);   // one invoice, two deliveries
            // The conflicting delivery exists and has no notification, by record id too.
            assertThat(outbox.paymentReceivedFor(t, paymentConflict.ingestion().ingestId())).isEmpty();
            // Reconciliation still ran synchronously, as in Stage 1.
            assertThat(accepted.reconciliation()).isNotNull();
        }

        @Test
        void theThreeInvoiceClaimFormsAreStoredAndRoutedAsTheContractSays() {
            TenantId t = tenant();
            UUID qualified = notifyingIngestion.ingest(paymentSub(t, "pay-q", INV, 10)).ingestId();
            UUID unqualified = notifyingIngestion.ingest(paymentSub(t, "pay-u", UNQUALIFIED, 10)).ingestId();
            UUID none = notifyingIngestion.ingest(paymentSub(t, "pay-n", null, 10)).ingestId();

            PaymentReceived q = (PaymentReceived) parsed(outbox.findByTenant(t), qualified);
            PaymentReceived u = (PaymentReceived) parsed(outbox.findByTenant(t), unqualified);
            PaymentReceived n = (PaymentReceived) parsed(outbox.findByTenant(t), none);
            assertThat(q.invoice().isQualified()).isTrue();
            assertThat(q.partitionKey()).isEqualTo(t.value() + "/billing/inv-1");
            assertThat(u.invoice().source()).isNull();
            assertThat(u.invoice().ref()).isEqualTo("inv-1");
            assertThat(u.partitionKey()).isEqualTo(t.value() + "/ledgersim/pay-u");
            assertThat(n.invoice()).isNull();
            assertThat(n.partitionKey()).isEqualTo(t.value() + "/ledgersim/pay-n");
            // Same key, same partition: the qualified payment shares the invoice's partition.
            assertThat(PartitionKeys.partitionFor(q.partitionKey(), 8))
                    .isEqualTo(PartitionKeys.partitionFor(t.value() + "/billing/inv-1", 8));
        }

        private LedgerEvent parsed(List<Entry> rows, UUID recordId) {
            Entry row = rows.stream().filter(e -> e.recordId().equals(recordId)).findFirst().orElseThrow();
            return EventCodec.parse(row.type(), row.partitionKey().getBytes(StandardCharsets.UTF_8), row.payload());
        }

        @Test
        void theDatabaseDerivesTheSameEventIdentityAsTheContract() {
            TenantId t = tenant();
            for (int i = 0; i < 20; i++) {
                UUID record = UUID.randomUUID();
                for (EventType type : EventType.values()) {
                    UUID sql = JDBC.sql("SELECT ledger_event_id(:type, :tenant, :record)")
                            .param("type", type.wireName()).param("tenant", t.value()).param("record", record)
                            .query(UUID.class).single();
                    LedgerEvent e = type == EventType.INVOICE_CREATED
                            ? InvoiceCreated.of(t, record, PayloadHash.sha256("x"), new SourceRef("billing", "inv-1"), T0)
                            : PaymentReceived.of(t, record, PayloadHash.sha256("x"), new SourceRef("ledgersim", "p"),
                                    "evt-1", null, T0);
                    assertThat(sql).as("%s %s", type, record).isEqualTo(e.eventId());
                }
            }
        }
    }

    // ---- atomicity ----------------------------------------------------------------------------------------

    @Nested
    class Atomicity {

        @Test
        void aCrashAfterTheNotificationRollsBackInvoiceJournalAndNotificationTogether() {
            TenantId t = tenant();
            InvoiceIssuanceService crashing = new InvoiceIssuanceService(TXM, JDBC, Clock.systemUTC(),
                    crashAt(Point.INVOICE_NOTIFICATION_RECORDED), new OutboxRepository(JDBC));
            assertThatThrownBy(() -> crashing.issue(invoiceSub(t, "inv-1", 1000))).isInstanceOf(SimulatedCrash.class);
            assertThat(footprint(t)).containsOnly(0L);
            assertThat(outboxRows(t)).isZero();

            // The retry starts from scratch and announces the invoice exactly once.
            notifyingIssuance.issue(invoiceSub(t, "inv-1", 1000));
            assertThat(outboxRows(t)).isOne();
            assertThat(journals(t, "INVOICE_ISSUED")).isOne();
        }

        @Test
        void aCrashBeforeTheNotificationLeavesNoNotification() {
            TenantId t = tenant();
            InvoiceIssuanceService crashing = new InvoiceIssuanceService(TXM, JDBC, Clock.systemUTC(),
                    crashAt(Point.INVOICE_INSERTED), new OutboxRepository(JDBC));
            assertThatThrownBy(() -> crashing.issue(invoiceSub(t, "inv-1", 1000))).isInstanceOf(SimulatedCrash.class);
            assertThat(footprint(t)).containsOnly(0L);
            assertThat(outboxRows(t)).isZero();
        }

        @Test
        void aCrashAfterThePaymentNotificationRollsBackTheWholeDelivery() {
            TenantId t = tenant();
            for (String eventId : List.of("evt-a", "evt-b")) {
                PaymentIngestionService crashing = new PaymentIngestionService(TXM, JDBC, Clock.systemUTC(),
                        point -> {
                            if (point == IngestionFaults.Point.NOTIFICATION_RECORDED) {
                                throw new IllegalStateException("simulated crash at " + point);
                            }
                        }, new OutboxRepository(JDBC));
                assertThatThrownBy(() -> crashing.ingest(PaymentSubmission.v1(t, "ledgersim", eventId, "pay-1", INV,
                        usd(10), T0))).hasMessageContaining("simulated crash");
                assertThat(footprint(t)).containsOnly(0L);
                assertThat(outboxRows(t)).isZero();
                assertThat(count("payment_ingest", t)).isZero();
            }
            // And a duplicate delivery crashing at the same point leaves the original alone.
            notifyingIngestion.ingest(paymentSub(t, "pay-1", INV, 10));
            List<Long> before = footprint(t);
            PaymentIngestionService crashing = new PaymentIngestionService(TXM, JDBC, Clock.systemUTC(), point -> {
                if (point == IngestionFaults.Point.NOTIFICATION_RECORDED) {
                    throw new IllegalStateException("simulated crash at " + point);
                }
            }, new OutboxRepository(JDBC));
            assertThatThrownBy(() -> crashing.ingest(PaymentSubmission.v1(t, "ledgersim", "evt-dup", "pay-1", INV,
                    usd(10), T0))).hasMessageContaining("simulated crash");
            assertThat(footprint(t)).isEqualTo(before);
            assertThat(outboxRows(t)).isOne();
        }

        @Test
        void anOutboxRowTheDatabaseRefusesRollsBackTheInvoiceAndItsJournal() {
            TenantId t = tenant();
            OutboxRepository wrongHash = new OutboxRepository(JDBC, row -> new OutboxRepository.Row(row.eventId(),
                    row.tenantId(), row.type(), row.invoiceId(), row.paymentIngestId(), PayloadHash.sha256("other"),
                    row.recordedAt(), row.topic(), row.partitionKey(), row.payload()));
            InvoiceIssuanceService issuing = new InvoiceIssuanceService(TXM, JDBC, Clock.systemUTC(),
                    ReconciliationFaults.NONE, wrongHash);
            assertViolation(() -> issuing.issue(invoiceSub(t, "inv-1", 1000)), CHECK_VIOLATION, "outbox_matches_record");
            assertThat(footprint(t)).containsOnly(0L);
            assertThat(outboxRows(t)).isZero();
        }

        @Test
        void anOutboxRowTheDatabaseRefusesRollsBackTheDeliveryPaymentAndReceiptJournal() {
            TenantId t = tenant();
            OutboxRepository wrongTime = new OutboxRepository(JDBC, row -> new OutboxRepository.Row(row.eventId(),
                    row.tenantId(), row.type(), row.invoiceId(), row.paymentIngestId(), row.recordHash(),
                    row.recordedAt().plus(1, ChronoUnit.MICROS), row.topic(), row.partitionKey(), row.payload()));
            PaymentIngestionService ingesting = new PaymentIngestionService(TXM, JDBC, Clock.systemUTC(),
                    IngestionFaults.NONE, wrongTime);
            assertViolation(() -> ingesting.ingest(paymentSub(t, "pay-1", INV, 10)), CHECK_VIOLATION,
                    "outbox_matches_record");
            assertThat(footprint(t)).containsOnly(0L);
            assertThat(journals(t, "PAYMENT_RECEIVED")).isZero();
        }

        @Test
        void withoutThePrivilegeToWriteNotificationsNothingCommitsButTheDefaultPathStillWorks() {
            try (ScratchDatabase db = new ScratchDatabase("outbox_priv")) {
                db.owner.sql("REVOKE INSERT ON outbox FROM ledgerflow_runtime").update();
                TenantId t = TenantId.of("priv");
                new TenantRepository(db.jdbc).ensureExists(t);
                InvoiceIssuanceService notifying = new InvoiceIssuanceService(db.txm, db.jdbc, Clock.systemUTC(),
                        NotificationMode.OUTBOX);
                PaymentIngestionService ingesting = new PaymentIngestionService(db.txm, db.jdbc, Clock.systemUTC(),
                        NotificationMode.OUTBOX);
                assertViolation(() -> notifying.issue(invoiceSub(t, "inv-1", 1000)), INSUFFICIENT_PRIVILEGE, null);
                assertViolation(() -> ingesting.ingest(paymentSub(t, "pay-1", INV, 10)), INSUFFICIENT_PRIVILEGE, null);
                for (String table : List.of("invoices", "payments", "payment_ingest", "journal_transactions", "outbox")) {
                    assertThat(db.jdbc.sql("SELECT count(*) FROM " + table).query(Long.class).single())
                            .as(table).isZero();
                }
                // The synchronous path does not touch the outbox at all.
                assertThat(db.issuance.issue(invoiceSub(t, "inv-1", 1000)).outcome())
                        .isEqualTo(InvoiceIssuanceService.Outcome.CREATED);
                assertThat(db.ledgerAudit.run().nonZero()).isEmpty();
                assertThat(db.audit.run().nonZero()).isEmpty();
            }
        }
    }

    // ---- replays and races ----------------------------------------------------------------------------------

    @Nested
    class Concurrency {

        static final int THREADS = 8;

        <T> List<T> race(Callable<T> task) throws Exception {
            return race(i -> task.call());
        }

        interface Indexed<T> {
            T call(int i) throws Exception;
        }

        <T> List<T> race(Indexed<T> task) throws Exception {
            CyclicBarrier start = new CyclicBarrier(THREADS);
            ExecutorService pool = Executors.newFixedThreadPool(THREADS);
            try {
                List<Future<T>> futures = new ArrayList<>();
                for (int i = 0; i < THREADS; i++) {
                    int index = i;
                    futures.add(pool.submit(() -> {
                        start.await(30, TimeUnit.SECONDS);
                        return task.call(index);
                    }));
                }
                List<T> results = new ArrayList<>();
                for (Future<T> f : futures) {
                    results.add(f.get(60, TimeUnit.SECONDS));
                }
                return results;
            } finally {
                pool.shutdownNow();
            }
        }

        @Test
        void concurrentIdenticalInvoicesAreAnnouncedOnce() throws Exception {
            TenantId t = tenant();
            List<InvoiceIssuanceService.Result> results = race(() -> notifyingIssuance.issue(invoiceSub(t, "inv-1", 1000)));
            assertThat(results).filteredOn(r -> r.outcome() == InvoiceIssuanceService.Outcome.CREATED).hasSize(1);
            assertThat(outboxRows(t)).isOne();
        }

        @Test
        void concurrentIdenticalDeliveriesAreAnnouncedOnce() throws Exception {
            TenantId t = tenant();
            List<IngestionResult> results = race(() -> notifyingIngestion.ingest(paymentSub(t, "pay-1", INV, 10)));
            assertThat(results).filteredOn(r -> !r.replayed()).hasSize(1);
            assertThat(outboxRows(t)).isOne();
        }

        @Test
        void concurrentDuplicateDeliveriesAreEachAnnouncedOnce() throws Exception {
            TenantId t = tenant();
            List<IngestionResult> results = race(i -> notifyingIngestion.ingest(PaymentSubmission.v1(t, "ledgersim",
                    "evt-" + i, "pay-1", INV, usd(10), T0)));
            assertThat(results).extracting(IngestionResult::outcome).containsOnly(Outcome.ACCEPTED,
                    Outcome.DUPLICATE_PAYMENT);
            assertThat(results).filteredOn(r -> r.outcome() == Outcome.ACCEPTED).hasSize(1);
            List<Entry> rows = outbox.findByTenant(t);
            assertThat(rows).extracting(Entry::recordId)
                    .containsExactlyInAnyOrderElementsOf(results.stream().map(IngestionResult::ingestId).toList());
            assertThat(journals(t, "PAYMENT_RECEIVED")).isOne();
        }

        @Test
        void concurrentConflictingDeliveriesAnnounceOnlyTheAcceptedOne() throws Exception {
            TenantId t = tenant();
            List<IngestionResult> sameEvent = race(i -> notifyingIngestion.ingest(paymentSub(t, "pay-1", INV, 10 + i)));
            assertThat(sameEvent).filteredOn(r -> r.outcome() == Outcome.ACCEPTED && !r.replayed()).hasSize(1);
            assertThat(sameEvent).filteredOn(r -> r.outcome() == Outcome.EVENT_CONFLICT).hasSize(THREADS - 1);
            List<IngestionResult> sameBusiness = race(i -> notifyingIngestion.ingest(PaymentSubmission.v1(t,
                    "ledgersim", "evt-x-" + i, "pay-1", INV, usd(1000 + i), T0)));
            assertThat(sameBusiness).extracting(IngestionResult::outcome).containsOnly(Outcome.PAYMENT_CONFLICT);
            assertThat(outbox.findByTenant(t)).extracting(Entry::recordId).containsExactly(
                    sameEvent.stream().filter(r -> r.outcome() == Outcome.ACCEPTED).findFirst().orElseThrow().ingestId());
        }
    }

    // ---- what the database refuses ---------------------------------------------------------------------------

    @Nested
    class DatabaseGuards {

        /** Inserts a row as the runtime role, bypassing every Java check. */
        void insertRaw(JdbcClient as, LedgerEvent e, UUID invoiceId, UUID ingestId, TenantId tenant, UUID eventId) {
            as.sql("""
                            INSERT INTO outbox (event_id, tenant_id, event_type, schema_version, invoice_id,
                                                payment_ingest_id, record_hash, recorded_at, topic, partition_key, payload)
                            VALUES (:eventId, :tenant, :type, 1, :invoiceId, :ingestId, :hash, :recordedAt, :topic,
                                    :key, :payload)""")
                    .param("eventId", eventId)
                    .param("tenant", tenant.value())
                    .param("type", e.type().wireName())
                    .param("invoiceId", invoiceId)
                    .param("ingestId", ingestId)
                    .param("hash", e.recordHash().bytes())
                    .param("recordedAt", JdbcMapping.toDb(e.recordedAt()))
                    .param("topic", e.type().topic())
                    .param("key", e.partitionKey())
                    .param("payload", EventCodec.serialize(e))
                    .update();
        }

        void insertRaw(LedgerEvent e, UUID invoiceId, UUID ingestId) {
            insertRaw(JDBC, e, invoiceId, ingestId, e.tenantId(), e.eventId());
        }

        @Test
        void aCorrectRowForAnUnannouncedRecordIsAcceptedOnceOnly() {
            TenantId t = tenant();
            UUID invoice = issue(t, "inv-1", 1000).invoice().id();
            InvoiceCreated e = outbox.invoiceCreatedFor(t, invoice).orElseThrow();
            insertRaw(e, invoice, null);
            assertViolation(() -> insertRaw(e, invoice, null), UNIQUE_VIOLATION, "outbox_pkey");
        }

        @Test
        void aFreelyChosenEventIdIsRefused() {
            TenantId t = tenant();
            UUID invoice = issue(t, "inv-1", 1000).invoice().id();
            InvoiceCreated e = outbox.invoiceCreatedFor(t, invoice).orElseThrow();
            assertViolation(() -> insertRaw(JDBC, e, invoice, null, t, UUID.randomUUID()), CHECK_VIOLATION,
                    "outbox_matches_record");
        }

        @Test
        void aConflictingDeliveryCanNeverBeAnnounced() {
            TenantId t = tenant();
            ingestion.ingest(paymentSub(t, "pay-1", INV, 10));
            IngestionResult conflict = ingestion.ingest(PaymentSubmission.v1(t, "ledgersim", "evt-2", "pay-1", INV,
                    usd(11), T0));
            assertThat(conflict.outcome()).isEqualTo(Outcome.PAYMENT_CONFLICT);
            PaymentReceived forged = JDBC.sql("""
                            SELECT payload_hash, received_at FROM payment_ingest WHERE tenant_id = :t AND id = :id""")
                    .param("t", t.value()).param("id", conflict.ingestId())
                    .query((rs, n) -> PaymentReceived.of(t, conflict.ingestId(), JdbcMapping.hash(rs, "payload_hash"),
                            new SourceRef("ledgersim", "pay-1"), "evt-2",
                            dev.ledgerflow.events.InvoiceClaim.qualified(new SourceRef("billing", "inv-1")),
                            JdbcMapping.instant(rs, "received_at")))
                    .single();
            assertViolation(() -> insertRaw(forged, null, conflict.ingestId()), CHECK_VIOLATION, "outbox_matches_record");
            assertThat(outboxRows(t)).isZero();
        }

        @Test
        void aRecordOfAnotherTenantCannotBeReferenced() {
            TenantId owner = tenant();
            TenantId other = tenant();
            UUID invoice = issue(owner, "inv-1", 1000).invoice().id();
            InvoiceCreated e = outbox.invoiceCreatedFor(owner, invoice).orElseThrow();
            Throwable thrown = org.assertj.core.api.Assertions.catchThrowable(
                    () -> insertRaw(JDBC, e, invoice, null, other, e.eventId()));
            ServerError error = serverError(thrown);
            assertThat(error.sqlState()).isIn(CHECK_VIOLATION, "23503");
            assertThat(outboxRows(other)).isZero();
        }

        @Test
        void aPayloadThatDescribesAnotherRecordIsRefused() {
            TenantId t = tenant();
            UUID a = issue(t, "inv-a", 1000).invoice().id();
            UUID b = issue(t, "inv-b", 1000).invoice().id();
            InvoiceCreated forB = outbox.invoiceCreatedFor(t, b).orElseThrow();
            // Row says invoice a; key, hash and payload are b's.
            assertViolation(() -> insertRaw(forB, a, null), CHECK_VIOLATION, "outbox_matches_record");
        }

        @Test
        void contentIsImmutableAndTheLifecycleIsEnforcedEvenForTheTableOwner() {
            TenantId t = tenant();
            notifyingIssuance.issue(invoiceSub(t, "inv-1", 1000));
            UUID id = outbox.findByTenant(t).getFirst().eventId();
            // The runtime role cannot even name the content columns.
            assertThatThrownBy(() -> JDBC.sql("UPDATE outbox SET payload = '\\x00' WHERE event_id = :id")
                    .param("id", id).update()).hasMessageContaining("permission denied");
            assertViolation(() -> OWNER.sql("UPDATE outbox SET payload = '\\x00' WHERE event_id = :id")
                    .param("id", id).update(), "23000", "outbox_content_immutable");
            assertViolation(() -> OWNER.sql("""
                    UPDATE outbox SET status = 'PUBLISHED', published_at = now(), published_partition = 0,
                                      published_offset = 0, attempts = 1 WHERE event_id = :id""")
                    .param("id", id).update(), "23000", "outbox_lifecycle");
            assertViolation(() -> OWNER.sql("UPDATE outbox SET attempts = 7 WHERE event_id = :id")
                    .param("id", id).update(), "23000", "outbox_lifecycle");
            assertViolation(() -> OWNER.sql("""
                    UPDATE outbox SET lease_token = gen_random_uuid(), lease_expires_at = now() + interval '2 hours',
                                      attempts = attempts + 1 WHERE event_id = :id""")
                    .param("id", id).update(), "23000", "outbox_lifecycle");
            assertThatThrownBy(() -> OWNER.sql("DELETE FROM outbox WHERE event_id = :id").param("id", id).update())
                    .hasMessageContaining("not allowed");
            assertThat(outbox.find(id).orElseThrow().attempts()).isZero();
        }
    }

    // ---- the whole database, audited -----------------------------------------------------------------------

    @Test
    void aMixedWorkloadWithNotificationsKeepsBothAuditsCleanAndAnnouncesEveryNewRecordExactlyOnce() {
        try (ScratchDatabase db = new ScratchDatabase("outbox_audit")) {
            InvoiceIssuanceService issuing = new InvoiceIssuanceService(db.txm, db.jdbc, Clock.systemUTC(),
                    NotificationMode.OUTBOX);
            PaymentIntake paying = new PaymentIntake(db.txm, db.jdbc, Clock.systemUTC(), NotificationMode.OUTBOX);
            OutboxRepository scratchOutbox = new OutboxRepository(db.jdbc);
            for (String tenantName : List.of("audit-a", "audit-b")) {
                TenantId t = TenantId.of(tenantName);
                new TenantRepository(db.jdbc).ensureExists(t);
                // Out of order: payments before their invoice, partial, over, missing and unqualified references.
                paying.receive(paymentSub(t, "pay-early", InvoiceReference.qualified("billing", "inv-2"), 300));
                for (int i = 1; i <= 5; i++) {
                    issuing.issue(invoiceSub(t, "inv-" + i, 1000));
                    issuing.issue(invoiceSub(t, "inv-" + i, 1000));                  // replay
                }
                paying.receive(paymentSub(t, "pay-1", InvoiceReference.qualified("billing", "inv-1"), 400));
                paying.receive(paymentSub(t, "pay-1", InvoiceReference.qualified("billing", "inv-1"), 400));  // replay
                paying.receive(PaymentSubmission.v1(t, "ledgersim", "evt-again", "pay-1",
                        InvoiceReference.qualified("billing", "inv-1"), usd(400), T0));                       // duplicate
                paying.receive(paymentSub(t, "pay-3", InvoiceReference.qualified("billing", "inv-3"), 1500)); // over
                paying.receive(paymentSub(t, "pay-4", null, 10));
                paying.receive(paymentSub(t, "pay-5", UNQUALIFIED, 10));
                paying.receive(PaymentSubmission.v1(t, "ledgersim", "evt-bad", "pay-4", null, usd(11), T0)); // conflict
                issuing.issue(invoiceSub(t, "inv-1", 999));                                                // conflict
            }
            assertThat(db.ledgerAudit.run().nonZero()).as("structural audit").isEmpty();
            assertThat(db.audit.run().nonZero()).as("business audit").isEmpty();

            long invoices = db.jdbc.sql("SELECT count(*) FROM invoices").query(Long.class).single();
            long announced = db.jdbc.sql("""
                    SELECT count(*) FROM payment_ingest WHERE status IN ('PROCESSED', 'DUPLICATE_PAYMENT')""")
                    .query(Long.class).single();
            // Every invoice and every accepted or duplicate delivery has exactly one row; nothing else has one.
            assertThat(db.jdbc.sql("SELECT count(*) FROM outbox").query(Long.class).single()).isEqualTo(invoices + announced);
            assertThat(db.jdbc.sql("""
                    SELECT count(*) FROM invoices i WHERE NOT EXISTS (
                        SELECT 1 FROM outbox o WHERE o.tenant_id = i.tenant_id AND o.invoice_id = i.id)""")
                    .query(Long.class).single()).isZero();
            assertThat(db.jdbc.sql("""
                    SELECT count(*) FROM outbox o JOIN payment_ingest p
                      ON p.tenant_id = o.tenant_id AND p.id = o.payment_ingest_id
                     WHERE p.status NOT IN ('PROCESSED', 'DUPLICATE_PAYMENT')""").query(Long.class).single()).isZero();
            for (String tenantName : List.of("audit-a", "audit-b")) {
                for (Entry row : scratchOutbox.findByTenant(TenantId.of(tenantName))) {
                    LedgerEvent rebuilt = row.type() == EventType.INVOICE_CREATED
                            ? scratchOutbox.invoiceCreatedFor(row.tenantId(), row.recordId()).orElseThrow()
                            : scratchOutbox.paymentReceivedFor(row.tenantId(), row.recordId()).orElseThrow();
                    assertWireForm(row, rebuilt);
                }
            }
        }
    }
}
