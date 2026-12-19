package dev.ledgerflow.persistence;

import static dev.ledgerflow.domain.ledger.AccountCode.CASH;
import static dev.ledgerflow.domain.ledger.AccountCode.UNAPPLIED_RECEIPTS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.ledger.JournalKind;
import dev.ledgerflow.domain.ledger.JournalLine;
import dev.ledgerflow.domain.ledger.JournalTransaction;
import dev.ledgerflow.domain.ledger.Postings;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.PaymentCanonicalForm;
import dev.ledgerflow.domain.payment.PaymentEvent;
import dev.ledgerflow.domain.payment.PaymentEventStatus;
import dev.ledgerflow.domain.payment.PaymentIngestConflict;
import dev.ledgerflow.domain.payment.PaymentStatus;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.domain.payment.ReconciliationState;
import dev.ledgerflow.domain.reconciliation.ExceptionReason;
import dev.ledgerflow.domain.reconciliation.ReconciliationIssue;
import dev.ledgerflow.persistence.IngestionFaults.Point;
import dev.ledgerflow.persistence.IngestionResult.Outcome;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

/**
 * Ingestion behaviour against PostgreSQL. After every test: the structural {@link LedgerAudit} over
 * the whole database, and the {@link BusinessPostingAudit} for every tenant the test used, must be clean.
 */
class PaymentIngestionIT extends PostgresTestSupport {

    static final Instant T0 = Instant.parse("2026-01-01T10:00:00.123456Z");
    static final InvoiceReference INV = InvoiceReference.qualified("billing", "inv-1");
    static final DataSourceTransactionManager TXM = new DataSourceTransactionManager(DATA_SOURCE);

    final PaymentIngestionService ingestion = new PaymentIngestionService(TXM, JDBC, Clock.systemUTC());
    final PaymentEventRepository events = new PaymentEventRepository(JDBC);
    final PaymentRepository payments = new PaymentRepository(JDBC);
    final PaymentIngestConflictRepository conflicts = new PaymentIngestConflictRepository(JDBC);
    final ReconciliationIssueRepository issues = new ReconciliationIssueRepository(JDBC);
    final JournalRepository journals = new JournalRepository(JDBC);

    /** Tenants whose business audit must be clean after the test. */
    private final List<TenantId> audited = new ArrayList<>();

    TenantId tenant() {
        TenantId t = newTenant();
        audited.add(t);
        return t;
    }

    static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }

    static PaymentSubmission sub(TenantId t, String eventId, String paymentRef, long amount) {
        return PaymentSubmission.v1(t, "ledgersim", eventId, paymentRef, INV, usd(amount), T0);
    }

    static long count(String table, TenantId t) {
        return JDBC.sql("SELECT count(*) FROM " + table + " WHERE tenant_id = :t").param("t", t.value())
                .query(Long.class).single();
    }

    static long receiptJournals(TenantId t) {
        return JDBC.sql("SELECT count(*) FROM journal_transactions WHERE tenant_id = :t AND kind = 'PAYMENT_RECEIVED'")
                .param("t", t.value()).query(Long.class).single();
    }

    static long accountBalance(TenantId t, String account) {
        return JDBC.sql("""
                SELECT coalesce(sum(debit_minor) - sum(credit_minor), 0) FROM journal_lines
                 WHERE tenant_id = :t AND account_code = :a""")
                .param("t", t.value()).param("a", account).query(Long.class).single();
    }

    /** Counts of (events, payments, journals, conflicts, review items) for a tenant. */
    static List<Long> footprint(TenantId t) {
        return List.of(count("payment_ingest", t), count("payments", t), count("journal_transactions", t),
                count("payment_ingest_conflicts", t), count("reconciliation_exceptions", t));
    }

    PaymentIngestionService faulty(Point failAt) {
        return new PaymentIngestionService(TXM, JDBC, Clock.systemUTC(), point -> {
            if (point == failAt) {
                throw new SimulatedCrash(point);
            }
        });
    }

    static final class SimulatedCrash extends RuntimeException {
        private static final long serialVersionUID = 1L;

        SimulatedCrash(Point point) {
            super("simulated crash at " + point);
        }
    }

    @AfterEach
    void auditsStayClean() {
        assertThat(new LedgerAudit(JDBC).run().nonZero()).as("structural audit").isEmpty();
        BusinessPostingAudit audit = new BusinessPostingAudit(JDBC);
        for (TenantId t : audited) {
            assertThat(audit.run(t).nonZero()).as("business audit of %s", t).isEmpty();
        }
    }

    // ---- acceptance ---------------------------------------------------------------------------

    @Nested
    class Acceptance {

        @Test
        void newPaymentIsStoredWithItsReceiptJournalAndStaysUnappliedAndPending() {
            TenantId t = tenant();
            PaymentSubmission s = sub(t, "evt-1", "pay-1", 125_000);
            IngestionResult r = ingestion.ingest(s);

            assertThat(r.outcome()).isEqualTo(Outcome.ACCEPTED);
            assertThat(r.replayed()).isFalse();

            Payment p = payments.findById(t, r.paymentId()).orElseThrow();
            assertThat(p.status()).isEqualTo(PaymentStatus.UNAPPLIED);
            assertThat(p.unapplied()).isEqualTo(usd(125_000));
            assertThat(p.reconciliationState()).isEqualTo(ReconciliationState.PENDING_EVALUATION);
            assertThat(p.payloadHash()).isEqualTo(PaymentCanonicalForm.businessHash(1, s));
            assertThat(count("allocations", t)).as("matching and allocation are 1D").isZero();

            PaymentEvent e = events.findById(t, r.ingestId()).orElseThrow();
            assertThat(e.status()).isEqualTo(PaymentEventStatus.PROCESSED);
            assertThat(e.resultCode()).isEqualTo("PAYMENT_ACCEPTED");
            assertThat(e.submission()).isEqualTo(s);
            assertThat(e.paymentId()).isEqualTo(p.id());
            assertThat(e.journalId()).isEqualTo(r.journalId());

            JournalTransaction j = journals.findById(t, r.journalId()).orElseThrow();
            assertThat(j.kind()).isEqualTo(JournalKind.PAYMENT_RECEIVED);
            assertThat(j.operationKey()).isEqualTo("payment-received/ledgersim/pay-1");
            assertThat(j.lines()).containsExactly(
                    JournalLine.debit(1, CASH, usd(125_000)), JournalLine.credit(2, UNAPPLIED_RECEIPTS, usd(125_000)));
            assertThat(accountBalance(t, "CASH")).isEqualTo(125_000);
            assertThat(accountBalance(t, "UNAPPLIED_RECEIPTS")).isEqualTo(-125_000);
            assertThat(footprint(t)).containsExactly(1L, 1L, 1L, 0L, 0L);
        }

        @Test
        void paymentWithoutInvoiceReferenceIsAcceptedAsWell() {
            TenantId t = tenant();
            IngestionResult r = ingestion.ingest(PaymentSubmission.v1(t, "ledgersim", "evt-1", "pay-1", null, usd(5), T0));
            assertThat(r.outcome()).isEqualTo(Outcome.ACCEPTED);
            assertThat(payments.findById(t, r.paymentId()).orElseThrow().invoiceRef()).isNull();
        }

        @Test
        void refusesToRunInsideACallersTransaction() {
            TenantId t = tenant();
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> ingestion.ingest(sub(t, "evt-1", "pay-1", 10))))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("owns its transaction");
            assertThat(footprint(t)).containsOnly(0L);
        }
    }

    // ---- 1. identical event replay ------------------------------------------------------------

    @Nested
    class IdenticalReplay {

        @Test
        void replayReturnsTheOriginalResultAndWritesNothing() {
            TenantId t = tenant();
            PaymentSubmission s = sub(t, "evt-1", "pay-1", 100);
            IngestionResult first = ingestion.ingest(s);
            PaymentEvent storedBefore = events.findById(t, first.ingestId()).orElseThrow();

            for (int i = 0; i < 3; i++) {
                IngestionResult again = ingestion.ingest(s);
                assertThat(again).isEqualTo(new IngestionResult(Outcome.ACCEPTED, true, first.ingestId(),
                        first.paymentId(), first.journalId(), null));
            }
            assertThat(events.findById(t, first.ingestId())).as("original record unchanged").contains(storedBefore);
            assertThat(footprint(t)).containsExactly(1L, 1L, 1L, 0L, 0L);
        }

        @Test
        void replayOfADuplicateDeliveryReturnsItsOriginalResult() {
            TenantId t = tenant();
            ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
            IngestionResult dup = ingestion.ingest(sub(t, "evt-2", "pay-1", 100));
            IngestionResult again = ingestion.ingest(sub(t, "evt-2", "pay-1", 100));
            assertThat(again).isEqualTo(new IngestionResult(Outcome.DUPLICATE_PAYMENT, true, dup.ingestId(),
                    dup.paymentId(), null, null));
            assertThat(footprint(t)).containsExactly(2L, 1L, 1L, 0L, 0L);
        }

        @Test
        void replayOfAConflictingDeliveryReturnsItsOriginalResultWithoutNewEvidence() {
            TenantId t = tenant();
            ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
            IngestionResult conflict = ingestion.ingest(sub(t, "evt-2", "pay-1", 999));
            IngestionResult again = ingestion.ingest(sub(t, "evt-2", "pay-1", 999));
            assertThat(again).isEqualTo(new IngestionResult(Outcome.PAYMENT_CONFLICT, true, conflict.ingestId(),
                    conflict.paymentId(), null, conflict.conflictId()));
            assertThat(footprint(t)).containsExactly(2L, 1L, 1L, 1L, 1L);
        }
    }

    // ---- 2. same payment under different event ids --------------------------------------------

    @Nested
    class DuplicatePayment {

        @Test
        void newDeliveryIsPreservedWithoutPostingAgain() {
            TenantId t = tenant();
            IngestionResult first = ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
            IngestionResult second = ingestion.ingest(sub(t, "evt-2", "pay-1", 100));

            assertThat(second.outcome()).isEqualTo(Outcome.DUPLICATE_PAYMENT);
            assertThat(second.replayed()).isFalse();
            assertThat(second.ingestId()).isNotEqualTo(first.ingestId());
            assertThat(second.paymentId()).isEqualTo(first.paymentId());

            PaymentEvent delivery = events.findById(t, second.ingestId()).orElseThrow();
            assertThat(delivery.eventId()).isEqualTo("evt-2");
            assertThat(delivery.status()).isEqualTo(PaymentEventStatus.DUPLICATE_PAYMENT);
            assertThat(delivery.journalId()).isNull();
            assertThat(delivery.businessHash()).isEqualTo(events.findById(t, first.ingestId()).orElseThrow().businessHash());
            assertThat(delivery.eventHash()).isNotEqualTo(events.findById(t, first.ingestId()).orElseThrow().eventHash());

            assertThat(events.findByPayment(t, first.paymentId())).hasSize(2);
            assertThat(receiptJournals(t)).isOne();
            assertThat(accountBalance(t, "CASH")).isEqualTo(100);
            assertThat(footprint(t)).containsExactly(2L, 1L, 1L, 0L, 0L);
        }

        @Test
        void sameInstantFromAnotherOffsetIsTheSamePayment() {
            TenantId t = tenant();
            ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
            Instant sameInstant = java.time.OffsetDateTime.parse("2026-01-01T05:00:00.123456-05:00").toInstant();
            IngestionResult r = ingestion.ingest(PaymentSubmission.v1(t, "ledgersim", "evt-2", "pay-1", INV, usd(100),
                    sameInstant));
            assertThat(r.outcome()).isEqualTo(Outcome.DUPLICATE_PAYMENT);
        }
    }

    // ---- 3. conflicting event and payment identities ------------------------------------------

    @Nested
    class Conflicts {

        @Test
        void eventIdReusedWithDifferentPayloadKeepsOriginalAndRecordsEvidence() {
            TenantId t = tenant();
            IngestionResult original = ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
            PaymentEvent originalEvent = events.findById(t, original.ingestId()).orElseThrow();

            IngestionResult r = ingestion.ingest(sub(t, "evt-1", "pay-1", 200));

            assertThat(r.outcome()).isEqualTo(Outcome.EVENT_CONFLICT);
            assertThat(r.replayed()).isFalse();
            assertThat(r.ingestId()).isEqualTo(original.ingestId());
            assertThat(events.findById(t, original.ingestId())).as("original untouched").contains(originalEvent);
            assertThat(payments.findById(t, original.paymentId()).orElseThrow().amount()).isEqualTo(usd(100));
            assertThat(receiptJournals(t)).isOne();
            assertThat(accountBalance(t, "CASH")).isEqualTo(100);

            PaymentIngestConflict c = conflicts.findById(t, r.conflictId()).orElseThrow();
            assertThat(c.kind()).isEqualTo(PaymentIngestConflict.Kind.EVENT_ID_REUSED);
            assertThat(c.attempted().submission()).isEqualTo(sub(t, "evt-1", "pay-1", 200));
            assertThat(c.expectedHash()).isEqualTo(originalEvent.eventHash());
            assertThat(c.existingIngestId()).isEqualTo(original.ingestId());
            assertThat(c.paymentId()).isEqualTo(original.paymentId());

            ReconciliationIssue issue = issues.findByOperationKey(t, "ingest-conflict/" + c.id()).orElseThrow();
            assertThat(issue.reason()).isEqualTo(ExceptionReason.EVENT_ID_CONFLICT);
            assertThat(issue.paymentId()).isEqualTo(original.paymentId());
            assertThat(issue.evidenceJson()).contains(c.id().toString()).contains("\"attempted_amount_minor\": 200")
                    .contains(originalEvent.eventHash().hex());
            assertThat(footprint(t)).containsExactly(1L, 1L, 1L, 1L, 1L);
        }

        @Test
        void retriedConflictingEventIsRecordedOnce() {
            TenantId t = tenant();
            ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
            IngestionResult first = ingestion.ingest(sub(t, "evt-1", "pay-1", 200));
            IngestionResult retry = ingestion.ingest(sub(t, "evt-1", "pay-1", 200));
            assertThat(retry.replayed()).isTrue();
            assertThat(retry.conflictId()).isEqualTo(first.conflictId());
            IngestionResult other = ingestion.ingest(sub(t, "evt-1", "pay-1", 300));
            assertThat(other.conflictId()).as("a different conflicting payload is new evidence").isNotEqualTo(first.conflictId());
            assertThat(footprint(t)).containsExactly(1L, 1L, 1L, 2L, 1L);
        }

        @Test
        void eventIdReusedForAnotherPaymentCreatesNoPayment() {
            TenantId t = tenant();
            ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
            IngestionResult r = ingestion.ingest(sub(t, "evt-1", "pay-2", 100));
            assertThat(r.outcome()).isEqualTo(Outcome.EVENT_CONFLICT);
            assertThat(payments.findByIdentity(t, "ledgersim", "pay-2")).isEmpty();
            assertThat(footprint(t)).containsExactly(1L, 1L, 1L, 1L, 1L);
        }

        @Test
        void paymentRefReusedWithDifferentFieldsKeepsDeliveryAndRecordsEvidence() {
            TenantId t = tenant();
            IngestionResult original = ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
            Payment before = payments.findById(t, original.paymentId()).orElseThrow();

            IngestionResult r = ingestion.ingest(sub(t, "evt-2", "pay-1", 150));

            assertThat(r.outcome()).isEqualTo(Outcome.PAYMENT_CONFLICT);
            assertThat(r.paymentId()).isEqualTo(original.paymentId());
            assertThat(payments.findById(t, original.paymentId())).as("original payment untouched").contains(before);
            assertThat(receiptJournals(t)).isOne();

            PaymentEvent delivery = events.findById(t, r.ingestId()).orElseThrow();
            assertThat(delivery.status()).isEqualTo(PaymentEventStatus.CONFLICT);
            assertThat(delivery.resultCode()).isEqualTo("PAYMENT_CONFLICT");
            assertThat(delivery.amount()).as("delivery stored as received").isEqualTo(usd(150));

            PaymentIngestConflict c = conflicts.findById(t, r.conflictId()).orElseThrow();
            assertThat(c.kind()).isEqualTo(PaymentIngestConflict.Kind.PAYMENT_REF_REUSED);
            assertThat(c.conflictingIngestId()).isEqualTo(r.ingestId());
            assertThat(c.expectedHash()).isEqualTo(before.payloadHash());
            assertThat(issues.findOpenByPayment(t, before.id())).singleElement()
                    .satisfies(i -> assertThat(i.reason()).isEqualTo(ExceptionReason.CONFLICTING_DUPLICATE));
            assertThat(footprint(t)).containsExactly(2L, 1L, 1L, 1L, 1L);
        }

        @Test
        void everyBusinessFieldDifferenceIsAConflict() {
            TenantId t = tenant();
            ingestion.ingest(sub(t, "evt-0", "pay-1", 100));
            List<PaymentSubmission> variants = List.of(
                    PaymentSubmission.v1(t, "ledgersim", "evt-1", "pay-1", INV, usd(101), T0),
                    PaymentSubmission.v1(t, "ledgersim", "evt-2", "pay-1", null, usd(100), T0),
                    PaymentSubmission.v1(t, "ledgersim", "evt-3", "pay-1", InvoiceReference.unqualified("inv-1"), usd(100), T0),
                    PaymentSubmission.v1(t, "ledgersim", "evt-4", "pay-1", InvoiceReference.qualified("legacy", "inv-1"),
                            usd(100), T0),
                    PaymentSubmission.v1(t, "ledgersim", "evt-5", "pay-1", INV, usd(100), T0.plusNanos(1_000)));
            for (PaymentSubmission v : variants) {
                assertThat(ingestion.ingest(v).outcome()).as(v.eventId()).isEqualTo(Outcome.PAYMENT_CONFLICT);
            }
            assertThat(receiptJournals(t)).isOne();
            assertThat(count("payment_ingest_conflicts", t)).isEqualTo(5);
            assertThat(issues.findOpenByPayment(t, payments.findByIdentity(t, "ledgersim", "pay-1").orElseThrow().id()))
                    .as("one open review item per payment and reason; every conflict row stays visible").hasSize(1);
        }

        @Test
        void conflictEvidenceIsCommittedNotRolledBack() {
            TenantId t = tenant();
            ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
            ingestion.ingest(sub(t, "evt-1", "pay-1", 200));
            ingestion.ingest(sub(t, "evt-2", "pay-1", 300));
            // Read on a fresh connection outside any transaction: only committed rows are visible.
            assertThat(count("payment_ingest_conflicts", t)).isEqualTo(2);
            assertThat(count("reconciliation_exceptions", t)).isEqualTo(2);
            assertThat(JDBC.sql("SELECT count(*) FROM payment_ingest WHERE tenant_id = :t AND status = 'CONFLICT'")
                    .param("t", t.value()).query(Long.class).single()).isOne();
        }
    }

    // ---- 5. cross-tenant and cross-source isolation -------------------------------------------

    @Nested
    class Isolation {

        @Test
        void sameIdentitiesInAnotherTenantAreIndependent() {
            TenantId a = tenant();
            TenantId b = tenant();
            IngestionResult ra = ingestion.ingest(sub(a, "evt-1", "pay-1", 100));
            IngestionResult rb = ingestion.ingest(sub(b, "evt-1", "pay-1", 999));
            assertThat(ra.outcome()).isEqualTo(Outcome.ACCEPTED);
            assertThat(rb.outcome()).as("not a conflict: different tenant").isEqualTo(Outcome.ACCEPTED);
            assertThat(rb.paymentId()).isNotEqualTo(ra.paymentId());
            assertThat(payments.findById(a, rb.paymentId())).as("tenant-scoped lookup").isEmpty();
            assertThat(accountBalance(a, "CASH")).isEqualTo(100);
            assertThat(accountBalance(b, "CASH")).isEqualTo(999);
        }

        @Test
        void sameIdentitiesFromAnotherSourceAreIndependent() {
            TenantId t = tenant();
            IngestionResult r1 = ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
            IngestionResult r2 = ingestion.ingest(PaymentSubmission.v1(t, "othersim", "evt-1", "pay-1", INV, usd(100), T0));
            assertThat(r2.outcome()).isEqualTo(Outcome.ACCEPTED);
            assertThat(r2.paymentId()).isNotEqualTo(r1.paymentId());
            assertThat(receiptJournals(t)).isEqualTo(2);
            assertThat(journals.findByOperationKey(t, "payment-received/othersim/pay-1")).isPresent();
        }

        @Test
        void replayInOneTenantDoesNotSeeTheOtherTenantsEvent() {
            TenantId a = tenant();
            TenantId b = tenant();
            ingestion.ingest(sub(a, "evt-1", "pay-1", 100));
            IngestionResult rb = ingestion.ingest(sub(b, "evt-1", "pay-1", 100));
            assertThat(rb.replayed()).isFalse();
            assertThat(footprint(a)).containsExactly(1L, 1L, 1L, 0L, 0L);
            assertThat(footprint(b)).containsExactly(1L, 1L, 1L, 0L, 0L);
        }
    }

    // ---- 7 + 8. fault injection, and replay after the rolled-back transaction ------------------

    @Nested
    class Faults {

        @ParameterizedTest
        @EnumSource(value = Point.class, names = {"EVENT_CLAIMED", "PAYMENT_INSERTED", "JOURNAL_POSTED", "OUTCOME_RECORDED"})
        void crashDuringAcceptanceRollsBackEverythingAndReplaySucceeds(Point point) {
            TenantId t = tenant();
            PaymentSubmission s = sub(t, "evt-1", "pay-1", 100);
            assertThatThrownBy(() -> faulty(point).ingest(s)).isInstanceOf(SimulatedCrash.class);
            assertThat(footprint(t)).as("nothing survives a crash at %s", point).containsOnly(0L);

            IngestionResult retry = ingestion.ingest(s);
            assertThat(retry.outcome()).isEqualTo(Outcome.ACCEPTED);
            assertThat(retry.replayed()).as("first successful attempt, not a replay").isFalse();
            assertThat(footprint(t)).containsExactly(1L, 1L, 1L, 0L, 0L);
            assertThat(ingestion.ingest(s).replayed()).isTrue();
        }

        @Test
        void crashWhileRecordingADuplicateLeavesNoDeliveryAndRetryRecordsIt() {
            TenantId t = tenant();
            ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
            assertThatThrownBy(() -> faulty(Point.OUTCOME_RECORDED).ingest(sub(t, "evt-2", "pay-1", 100)))
                    .isInstanceOf(SimulatedCrash.class);
            assertThat(footprint(t)).containsExactly(1L, 1L, 1L, 0L, 0L);
            assertThat(ingestion.ingest(sub(t, "evt-2", "pay-1", 100)).outcome()).isEqualTo(Outcome.DUPLICATE_PAYMENT);
            assertThat(footprint(t)).containsExactly(2L, 1L, 1L, 0L, 0L);
        }

        @Test
        void crashAfterRecordingConflictEvidenceRollsBackThatEvidenceAndRetryRecordsIt() {
            TenantId t = tenant();
            ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
            assertThatThrownBy(() -> faulty(Point.CONFLICT_RECORDED).ingest(sub(t, "evt-2", "pay-1", 150)))
                    .isInstanceOf(SimulatedCrash.class);
            assertThatThrownBy(() -> faulty(Point.CONFLICT_RECORDED).ingest(sub(t, "evt-1", "pay-1", 150)))
                    .isInstanceOf(SimulatedCrash.class);
            assertThat(footprint(t)).as("unexpected failure: all of the call rolls back").containsExactly(1L, 1L, 1L, 0L, 0L);

            assertThat(ingestion.ingest(sub(t, "evt-2", "pay-1", 150)).outcome()).isEqualTo(Outcome.PAYMENT_CONFLICT);
            assertThat(ingestion.ingest(sub(t, "evt-1", "pay-1", 150)).outcome()).isEqualTo(Outcome.EVENT_CONFLICT);
            assertThat(footprint(t)).containsExactly(2L, 1L, 1L, 2L, 2L);
        }

        @Test
        void preExistingOrphanReceiptJournalAbortsIngestionWithoutPartialWrites() {
            TenantId t = newTenant(); // deliberately corrupted: checked below instead of in @AfterEach
            PostingService posting = new PostingService(JDBC, Clock.systemUTC());
            Payment ghost = Payment.receive(Ids.newId(), t, "ledgersim", "pay-1", INV, usd(100), T0,
                    PaymentCanonicalForm.businessHash(1, sub(t, "x", "pay-1", 100)));
            TX.executeWithoutResult(s -> posting.post(Postings.paymentReceived(Ids.newId(), ghost, T0)));

            assertThatThrownBy(() -> ingestion.ingest(sub(t, "evt-1", "pay-1", 100)))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("orphaned journal");
            assertThat(footprint(t)).as("only the planted journal").containsExactly(0L, 0L, 1L, 0L, 0L);
            assertThat(new BusinessPostingAudit(JDBC).run(t).nonZero())
                    .containsEntry("orphaned_payment_receipt_journals", 1L);
        }
    }

    // ---- 9. exactly one receipt journal per accepted business payment --------------------------

    @Test
    void mixedRedeliveriesPostExactlyOneReceiptPerBusinessPayment() {
        TenantId t = tenant();
        List<PaymentSubmission> deliveries = new ArrayList<>();
        for (int p = 0; p < 10; p++) {
            String ref = "pay-" + p;
            long amount = 1_000L + p;
            for (int e = 0; e < 3; e++) {
                PaymentSubmission s = sub(t, "evt-" + p + "-" + e, ref, amount);
                deliveries.add(s);
                deliveries.add(s); // identical replay
            }
            deliveries.add(sub(t, "evt-" + p + "-x", ref, amount + 1)); // payment conflict
            deliveries.add(sub(t, "evt-" + p + "-0", ref, amount + 2)); // event conflict
        }
        java.util.Collections.shuffle(deliveries, new Random(20261218L));

        Set<Outcome> seen = new HashSet<>();
        for (PaymentSubmission s : deliveries) {
            seen.add(ingestion.ingest(s).outcome());
        }
        assertThat(seen).containsExactlyInAnyOrder(Outcome.values());
        assertThat(count("payments", t)).isEqualTo(10);
        assertThat(receiptJournals(t)).isEqualTo(10);
        assertThat(JDBC.sql("""
                SELECT count(*) FROM payments p
                 WHERE p.tenant_id = :t
                   AND (SELECT count(*) FROM journal_transactions j
                         WHERE j.tenant_id = p.tenant_id AND j.kind = 'PAYMENT_RECEIVED'
                           AND j.operation_key = 'payment-received/' || p.source || '/' || p.payment_ref) = 1""")
                .param("t", t.value()).query(Long.class).single()).isEqualTo(10);
        assertThat(JDBC.sql("SELECT count(*) FROM payment_ingest WHERE tenant_id = :t AND status = 'PROCESSED'")
                .param("t", t.value()).query(Long.class).single()).isEqualTo(10);
    }
}
