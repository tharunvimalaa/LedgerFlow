package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.ledger.AccountCode;
import dev.ledgerflow.domain.ledger.JournalKind;
import dev.ledgerflow.domain.ledger.JournalLine;
import dev.ledgerflow.domain.ledger.JournalTransaction;
import dev.ledgerflow.domain.ledger.OperationKeys;
import dev.ledgerflow.domain.ledger.Postings;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.PaymentCanonicalForm;
import dev.ledgerflow.domain.payment.PaymentEvent;
import dev.ledgerflow.domain.payment.PaymentEventStatus;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.persistence.IngestionResult.Outcome;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Proves the {@link BusinessPostingAudit} detects deliberately introduced defects. Each test gets a
 * brand-new, migrated database that is dropped afterwards, so the defects never reach the shared
 * test database and the audit runs unscoped over the whole database, as it will after a benchmark.
 *
 * <p>Some defects are ones a buggy application could commit despite V4 (orphaned journals, missing
 * journals, missing review items, unresolved events). Others V4 refuses, so they are introduced with
 * triggers switched off by a superuser ({@code session_replication_role = replica}), simulating
 * tampering or a database-level bug; the audit must catch them anyway.
 */
class BusinessPostingAuditIT extends PostgresTestSupport {

    private static final AtomicInteger SEQ = new AtomicInteger();
    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00.654321Z");
    private static final InvoiceReference INV = InvoiceReference.qualified("billing", "inv-1");

    private String dbName;
    private JdbcClient db;
    private TransactionTemplate tx;
    private PaymentIngestionService ingestion;
    private PostingService posting;
    private BusinessPostingAudit audit;
    private TenantId t;

    @BeforeEach
    void freshDatabase() {
        dbName = "audit_" + ProcessHandle.current().pid() + "_" + SEQ.incrementAndGet();
        JDBC.sql("CREATE DATABASE " + dbName).update();
        DataSource ds = new DriverManagerDataSource("jdbc:postgresql://" + POSTGRES.getHost() + ":"
                + POSTGRES.getMappedPort(5432) + "/" + dbName, POSTGRES.getUsername(), POSTGRES.getPassword());
        Flyway.configure().dataSource(ds).load().migrate();
        db = JdbcClient.create(ds);
        DataSourceTransactionManager txm = new DataSourceTransactionManager(ds);
        tx = new TransactionTemplate(txm);
        ingestion = new PaymentIngestionService(txm, db, Clock.systemUTC());
        posting = new PostingService(db, Clock.systemUTC());
        audit = new BusinessPostingAudit(db);
        t = TenantId.of("audit-tenant");
        new TenantRepository(db).ensureExists(t);

        // A clean baseline exercising every outcome.
        assertThat(ingestion.ingest(sub("evt-1", "pay-1", 100)).outcome()).isEqualTo(Outcome.ACCEPTED);
        assertThat(ingestion.ingest(sub("evt-2", "pay-1", 100)).outcome()).isEqualTo(Outcome.DUPLICATE_PAYMENT);
        assertThat(ingestion.ingest(sub("evt-3", "pay-1", 300)).outcome()).isEqualTo(Outcome.PAYMENT_CONFLICT);
        assertThat(ingestion.ingest(sub("evt-1", "pay-1", 400)).outcome()).isEqualTo(Outcome.EVENT_CONFLICT);
        assertThat(ingestion.ingest(PaymentSubmission.v1(t, "ledgersim", "evt-4", "pay-2", null, usd(7),
                Instant.parse("9999-12-31T23:59:59.999999Z"))).outcome()).isEqualTo(Outcome.ACCEPTED);
        assertThat(audit.run().nonZero()).as("clean baseline").isEmpty();
        assertThat(new LedgerAudit(db).run().nonZero()).isEmpty();
    }

    @AfterEach
    void dropDatabase() {
        JDBC.sql("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)").update();
    }

    private PaymentSubmission sub(String eventId, String paymentRef, long amount) {
        return PaymentSubmission.v1(t, "ledgersim", eventId, paymentRef, INV, usd(amount), T0);
    }

    private static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }

    private Payment payment(String ref, long amount) {
        return Payment.receive(Ids.newId(), t, "ledgersim", ref, INV, usd(amount), T0,
                PaymentCanonicalForm.businessHash(1, sub("unused", ref, amount)));
    }

    /** Runs {@code sql} with every trigger (and so every V2-V4 guard) disabled: superuser tampering. */
    private void tamper(String sql) {
        tx.executeWithoutResult(s -> {
            db.sql("SET LOCAL session_replication_role = replica").update();
            db.sql(sql).update();
        });
    }

    private Map<String, Long> violations() {
        return audit.run().nonZero();
    }

    // ---- missing, incorrect and orphaned payment receipt journals ------------------------------

    @Test
    void detectsAPaymentWithoutReceiptJournal() {
        new PaymentRepository(db).insert(payment("pay-9", 50)); // buggy writer: no journal, no delivery
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "payments_missing_receipt_journal", 1L,
                "payments_without_exactly_one_accepted_event", 1L,
                // 1D balance checks see the same defect: cash received with no receipt posted.
                "cash_balance_off", 1L,
                "unapplied_receipts_balance_off", 1L));
    }

    @Test
    void detectsAReceiptJournalOnTheWrongAccounts() {
        // Balanced and sealed with the right kind, key and total, so V3 accepts the journal; but it credits REVENUE.
        Payment p = payment("pay-9", 50);
        JournalTransaction wrong = new JournalTransaction(Ids.newId(), t, OperationKeys.paymentReceived("ledgersim", "pay-9"),
                JournalKind.PAYMENT_RECEIVED, CurrencyCode.USD, null, T0, List.of(
                JournalLine.debit(1, AccountCode.CASH, usd(50)), JournalLine.credit(2, AccountCode.REVENUE, usd(50))));
        PaymentEvent e = PaymentEvent.received(Ids.newId(), sub("evt-9", "pay-9", 50), T0);
        PaymentEventRepository events = new PaymentEventRepository(db);
        tx.executeWithoutResult(s -> {
            new PaymentRepository(db).insert(p);
            events.insert(e);
            posting.post(wrong);
        });
        // The V4 trigger refuses to link it as the receipt of an accepted delivery ...
        assertThatThrownBy(() -> events.markResolved(e.resolved(PaymentEventStatus.PROCESSED, p.id(), wrong.id())))
                .hasMessageContaining("exactly CASH debit and UNAPPLIED_RECEIPTS credit");
        // ... so link it with triggers off, and the audit must still catch the wrong accounts.
        tamper("UPDATE payment_ingest SET status = 'PROCESSED', result_code = 'PAYMENT_ACCEPTED', payment_id = '"
                + p.id() + "', journal_id = '" + wrong.id() + "' WHERE id = '" + e.id() + "'");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "payment_receipt_journals_incorrect", 1L,
                "revenue_balance_off", 1L,
                "unapplied_receipts_balance_off", 1L));
    }

    @Test
    void detectsAReceiptJournalWithTheWrongAmount() {
        tamper("UPDATE journal_lines SET debit_minor = CASE WHEN debit_minor > 0 THEN 99 ELSE 0 END,"
                + " credit_minor = CASE WHEN credit_minor > 0 THEN 99 ELSE 0 END"
                + " WHERE journal_id = (SELECT journal_id FROM payment_ingest WHERE event_id = 'evt-1')");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "payment_receipt_journals_incorrect", 1L,
                "cash_balance_off", 1L,
                "unapplied_receipts_balance_off", 1L));
        assertThat(new LedgerAudit(db).run().nonZero()).as("still balanced; only the seal total disagrees")
                .containsOnlyKeys("seal_metadata_mismatch");
    }

    @Test
    void detectsAnOrphanedReceiptJournal() {
        Payment ghost = payment("pay-ghost", 75); // never stored
        tx.executeWithoutResult(s -> posting.postPaymentReceived(ghost));
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "orphaned_payment_receipt_journals", 1L,
                "receipt_journals_not_linked_to_one_accepted_event", 1L,
                "cash_balance_off", 1L,
                "unapplied_receipts_balance_off", 1L));
    }

    @Test
    void detectsASecondReceiptForADuplicateDelivery() {
        // A buggy path posting the duplicate delivery again under a made-up key.
        Payment p = payment("pay-1", 100);
        JournalTransaction again = Postings.paymentReceived(Ids.newId(), p, T0);
        JournalTransaction rogue = new JournalTransaction(again.id(), t, "payment-received/ledgersim/pay-1/evt-2",
                again.kind(), again.currency(), null, T0, again.lines());
        tx.executeWithoutResult(s -> posting.post(rogue));
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "orphaned_payment_receipt_journals", 1L,
                "receipt_journals_not_linked_to_one_accepted_event", 1L,
                "cash_balance_off", 1L,
                "unapplied_receipts_balance_off", 1L));
    }

    // ---- tampered business records ------------------------------------------------------------

    @Test
    void detectsATamperedPaymentAmount() {
        tamper("UPDATE payments SET amount_minor = 101, unapplied_minor = 101 WHERE payment_ref = 'pay-1'");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "payment_hash_mismatch", 1L,
                "payment_receipt_journals_incorrect", 1L,
                "cash_balance_off", 1L,
                "unapplied_receipts_balance_off", 1L));
    }

    @Test
    void detectsATamperedDeliveryPayload() {
        tamper("UPDATE payment_ingest SET amount_minor = 101 WHERE event_id = 'evt-2'");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of("ingest_hash_mismatch", 1L));
    }

    @Test
    void detectsADuplicateReclassifiedAsConflict() {
        // (Reclassifying it as a second accepted delivery is stopped even with triggers off: unique indexes stay.)
        tamper("UPDATE payment_ingest SET status = 'CONFLICT', result_code = 'PAYMENT_CONFLICT' WHERE event_id = 'evt-2'");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of("conflict_events_inconsistent", 1L));
    }

    @Test
    void secondAcceptedDeliveryIsRefusedEvenWithTriggersOff() {
        assertThatThrownBy(() -> tamper(
                "UPDATE payment_ingest SET status = 'PROCESSED', result_code = 'PAYMENT_ACCEPTED',"
                        + " journal_id = (SELECT journal_id FROM payment_ingest WHERE event_id = 'evt-1')"
                        + " WHERE event_id = 'evt-2'"))
                .isInstanceOf(DuplicateKeyException.class)
                .hasMessageMatching("(?s).*payment_ingest_(one_accepted_per_payment|journal_unique).*");
        assertThat(violations()).isEmpty();
    }

    @Test
    void detectsAConflictReclassifiedAsDuplicate() {
        tamper("UPDATE payment_ingest SET status = 'DUPLICATE_PAYMENT', result_code = 'DUPLICATE_PAYMENT'"
                + " WHERE event_id = 'evt-3'");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "duplicate_events_inconsistent", 1L,
                "conflict_evidence_inconsistent", 1L));
    }

    @Test
    void detectsTamperedConflictEvidence() {
        tamper("UPDATE payment_ingest_conflicts SET amount_minor = 100 WHERE kind = 'EVENT_ID_REUSED'");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of("conflict_hash_mismatch", 1L));
    }

    @Test
    void detectsAConflictWithoutAReviewItem() {
        db.sql("DELETE FROM reconciliation_exceptions WHERE reason_code = 'CONFLICTING_DUPLICATE'").update();
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of("conflicts_without_review_item", 1L));
    }

    @Test
    void detectsAnEventLeftUnresolved() {
        new PaymentEventRepository(db).insert(PaymentEvent.received(Ids.newId(), sub("evt-9", "pay-9", 5), T0));
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of("unresolved_ingest_events", 1L));
    }

    // ---- the SQL canonical form is a faithful second implementation ----------------------------

    @Test
    void sqlAndJavaCanonicalHashesAgree() {
        List<PaymentSubmission> cases = List.of(
                sub("evt-a", "pay-a", 1),
                PaymentSubmission.v1(t, "ledgersim", "evt-b", "pay-b", null, usd(Long.MAX_VALUE), T0),
                PaymentSubmission.v1(t, "s.x_y-z", "e:1.2_3-4", "p:1.2_3-4", InvoiceReference.unqualified("i:9"), usd(42),
                        Instant.parse("1970-01-01T00:00:00Z")),
                PaymentSubmission.v1(t, "ledgersim", "evt-c", "pay-c", INV, usd(5), Instant.parse("2026-07-01T23:59:59.000001Z")));
        for (PaymentSubmission s : cases) {
            Map<String, Object> row = db.sql("""
                    WITH e(tenant_id, source, event_id, schema_version, payment_ref, invoice_source, invoice_ref,
                           amount_minor, currency, occurred_at) AS (
                      SELECT CAST(:tenant AS text), CAST(:source AS text), CAST(:event AS text), CAST(:schema AS smallint),
                             CAST(:ref AS text), CAST(:invSource AS text), CAST(:invRef AS text), CAST(:amount AS bigint),
                             CAST(:currency AS text), CAST(:occurred AS timestamptz))
                    SELECT encode(%s, 'hex') AS business, encode(%s, 'hex') AS event FROM e"""
                            .formatted(BusinessPostingAudit.businessHashV1("e"), BusinessPostingAudit.eventHashV1("e")))
                    .param("tenant", s.tenantId().value())
                    .param("source", s.source())
                    .param("event", s.eventId())
                    .param("schema", s.schemaVersion())
                    .param("ref", s.paymentRef())
                    .param("invSource", s.invoiceRef() == null ? null : s.invoiceRef().source())
                    .param("invRef", s.invoiceRef() == null ? null : s.invoiceRef().externalRef())
                    .param("amount", s.amount().amountMinor())
                    .param("currency", s.amount().currency().name())
                    .param("occurred", JdbcMapping.toDb(s.occurredAt()))
                    .query().singleRow();
            assertThat(row.get("business")).as("business hash of %s", s)
                    .isEqualTo(PaymentCanonicalForm.businessHash(1, s).hex());
            assertThat(row.get("event")).as("event hash of %s", s).isEqualTo(PaymentCanonicalForm.eventHash(1, s).hex());
        }
    }
}
