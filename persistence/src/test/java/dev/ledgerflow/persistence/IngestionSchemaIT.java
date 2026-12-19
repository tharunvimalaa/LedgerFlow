package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.PaymentIngestionIT.sub;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.TenantId;
import java.time.Clock;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;

/**
 * V4 enforcement, tested with raw SQL that bypasses Java on purpose: event identity, payload and
 * terminal results cannot change, and a resolution must agree with the payment and journal it names.
 * These tests leave deliberately unresolved rows behind, so they do not run the business audit.
 */
class IngestionSchemaIT extends PostgresTestSupport {

    private final PaymentIngestionService ingestion =
            new PaymentIngestionService(PaymentIngestionIT.TXM, JDBC, Clock.systemUTC());

    /** A payment with fixed business fields (100 USD, no invoice reference, 2026-01-01T10:00Z). */
    private static UUID payment(TenantId t, String ref, String hashSeed) {
        return JDBC.sql("""
                INSERT INTO payments (id, tenant_id, source, payment_ref, amount_minor, currency, unapplied_minor, status,
                                      reconciliation_state, occurred_at, payload_hash)
                VALUES (gen_random_uuid(), :t, 'ledgersim', :ref, 100, 'USD', 100, 'UNAPPLIED', 'PENDING_EVALUATION',
                        TIMESTAMPTZ '2026-01-01 10:00:00Z', sha256(convert_to(:seed, 'UTF8')))
                RETURNING id""").param("t", t.value()).param("ref", ref).param("seed", hashSeed)
                .query(UUID.class).single();
    }

    /** A RECEIVED event with the same fixed business fields as {@link #payment}; hashes are seeds, not real. */
    private static UUID receivedEvent(TenantId t, String eventId, String paymentRef, String businessSeed) {
        return JDBC.sql("""
                INSERT INTO payment_ingest (id, tenant_id, source, event_id, payment_ref, amount_minor, currency,
                                            occurred_at, payload_hash, status, schema_version, hash_version, business_hash)
                VALUES (gen_random_uuid(), :t, 'ledgersim', :e, :ref, 100, 'USD', TIMESTAMPTZ '2026-01-01 10:00:00Z',
                        sha256('event'::bytea), 'RECEIVED', 1, 1, sha256(convert_to(:seed, 'UTF8')))
                RETURNING id""").param("t", t.value()).param("e", eventId).param("ref", paymentRef)
                .param("seed", businessSeed).query(UUID.class).single();
    }

    private static int resolve(UUID event, String status, UUID payment, UUID journal) {
        String code = switch (status) {
            case "PROCESSED" -> "PAYMENT_ACCEPTED";
            case "CONFLICT" -> "PAYMENT_CONFLICT";
            default -> status;
        };
        return JDBC.sql("""
                UPDATE payment_ingest SET status = :s, result_code = :c, payment_id = :p, journal_id = :j
                 WHERE id = :id""")
                .param("s", status).param("c", code).param("p", payment).param("j", journal).param("id", event).update();
    }

    // ---- event identity, payload and terminal results are immutable ---------------------------

    @Test
    void eventsMustBeInsertedAsReceived() {
        TenantId t = newTenant();
        UUID pay = payment(t, "pay-1", "b");
        assertThatThrownBy(() -> JDBC.sql("""
                INSERT INTO payment_ingest (id, tenant_id, source, event_id, payment_ref, amount_minor, currency,
                                            occurred_at, payload_hash, status, schema_version, hash_version,
                                            business_hash, payment_id, result_code)
                VALUES (gen_random_uuid(), :t, 'ledgersim', 'evt-1', 'pay-1', 100, 'USD', now(), sha256('e'::bytea),
                        'DUPLICATE_PAYMENT', 1, 1, sha256('b'::bytea), :p, 'DUPLICATE_PAYMENT')""")
                .param("t", t.value()).param("p", pay).update())
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("must be inserted as RECEIVED");
    }

    @Test
    void terminalEventCannotBeUpdatedInAnyColumn() {
        TenantId t = newTenant();
        UUID id = ingestion.ingest(sub(t, "evt-1", "pay-1", 100)).ingestId();
        // The resolution columns are the only ones the runtime role may update: the V4 trigger stops it there.
        for (String set : new String[]{"status = 'RECEIVED', payment_id = NULL, journal_id = NULL, result_code = NULL",
                "result_code = 'PAYMENT_ACCEPTED'"}) {
            assertThatThrownBy(() -> JDBC.sql("UPDATE payment_ingest SET " + set + " WHERE id = :id").param("id", id).update())
                    .as(set).isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("immutable");
        }
        // Every other column: no runtime privilege at all, and the trigger still stops the table owner.
        for (String set : new String[]{"amount_minor = 999", "event_id = 'evt-9'", "received_at = now()",
                "payload_hash = sha256('x'::bytea)"}) {
            assertDeniedToRuntimeAndRefusedForOwner("UPDATE payment_ingest SET " + set + " WHERE id = '" + id + "'",
                    "immutable");
        }
    }

    @Test
    void eventPayloadCannotChangeEvenBeforeResolution() {
        TenantId t = newTenant();
        UUID pay = payment(t, "pay-1", "b");
        UUID ev = receivedEvent(t, "evt-1", "pay-1", "b");
        assertDeniedToRuntimeAndRefusedForOwner("""
                UPDATE payment_ingest SET status = 'DUPLICATE_PAYMENT', result_code = 'DUPLICATE_PAYMENT',
                       payment_id = '%s', amount_minor = 101 WHERE id = '%s'""".formatted(pay, ev),
                "identity and payload are immutable");
        assertDeniedToRuntimeAndRefusedForOwner(
                "UPDATE payment_ingest SET business_hash = sha256('z'::bytea) WHERE id = '" + ev + "'",
                "the only permitted update of payment event");
    }

    @Test
    void eventsCannotBeDeletedOrTruncated() {
        TenantId t = newTenant();
        UUID id = ingestion.ingest(sub(t, "evt-1", "pay-1", 100)).ingestId();
        assertDeniedToRuntimeAndRefusedForOwner("DELETE FROM payment_ingest WHERE id = '" + id + "'", "immutable");
        assertRejectedAndRolledBack("TRUNCATE payment_ingest CASCADE");
        assertThat(JDBC.sql("SELECT count(*) FROM payment_ingest WHERE id = :id").param("id", id)
                .query(Long.class).single()).isOne();
    }

    /**
     * Runs a destructive statement, in transactions that are rolled back even if the database
     * accepted it: the runtime role lacks the privilege, and the table owner hits the trigger.
     */
    private static void assertRejectedAndRolledBack(String sql) {
        assertThatThrownBy(() -> TX.executeWithoutResult(s -> {
            s.setRollbackOnly();
            JDBC.sql(sql).update();
        })).isInstanceOf(DataAccessException.class).hasMessageContaining("permission denied");
        assertThatThrownBy(() -> OWNER_TX.executeWithoutResult(s -> {
            s.setRollbackOnly();
            OWNER.sql(sql).update();
        })).isInstanceOf(DataAccessException.class).hasMessageContaining("not allowed");
    }

    // ---- a resolution must agree with the payment and journal it names ------------------------

    @Test
    void equalFieldsWithDifferentHashesAreNeitherDuplicateNorConflict() {
        TenantId t = newTenant();
        UUID pay = payment(t, "pay-1", "original");
        UUID ev = receivedEvent(t, "evt-1", "pay-1", "different");
        assertThatThrownBy(() -> resolve(ev, "DUPLICATE_PAYMENT", pay, null))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("business hash differs");
        assertThatThrownBy(() -> resolve(ev, "CONFLICT", pay, null))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("is not a conflict");
    }

    @Test
    void conflictResolutionRequiresADifference() {
        TenantId t = newTenant();
        UUID pay = payment(t, "pay-1", "same");
        UUID ev = receivedEvent(t, "evt-1", "pay-1", "same");
        assertThatThrownBy(() -> resolve(ev, "CONFLICT", pay, null))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("is not a conflict");
        assertThat(resolve(ev, "DUPLICATE_PAYMENT", pay, null)).isOne();
    }

    @Test
    void resolutionMustNameThisEventsBusinessPayment() {
        TenantId t = newTenant();
        UUID other = payment(t, "pay-2", "same");
        UUID ev = receivedEvent(t, "evt-1", "pay-1", "same");
        assertThatThrownBy(() -> resolve(ev, "DUPLICATE_PAYMENT", other, null))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("different business payment");
    }

    @Test
    void acceptedResolutionRequiresThePaymentsSealedReceiptJournal() {
        TenantId t = newTenant();
        IngestionResult accepted = ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
        IngestionResult otherPayment = ingestion.ingest(sub(t, "evt-2", "pay-2", 100));
        UUID pay2 = payment(t, "pay-3", "b");
        UUID ev = receivedEvent(t, "evt-3", "pay-3", "b");

        assertThatThrownBy(() -> resolve(ev, "PROCESSED", pay2, null))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("sealed PAYMENT_RECEIVED journal");
        assertThatThrownBy(() -> resolve(ev, "PROCESSED", pay2, otherPayment.journalId()))
                .as("another payment's journal").isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("sealed PAYMENT_RECEIVED journal");
        assertThatThrownBy(() -> resolve(ev, "DUPLICATE_PAYMENT", pay2, accepted.journalId()))
                .as("only an accepted delivery links a journal").isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("payment_ingest_outcome_consistent");
    }

    @Test
    void aPaymentHasOnlyOneAcceptedDelivery() {
        TenantId t = newTenant();
        IngestionResult accepted = ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
        UUID businessHashCopy = JDBC.sql("""
                INSERT INTO payment_ingest (id, tenant_id, source, event_id, schema_version, payment_ref, invoice_source,
                                            invoice_ref, amount_minor, currency, occurred_at, received_at, hash_version,
                                            payload_hash, business_hash, status)
                SELECT gen_random_uuid(), tenant_id, source, 'evt-2', schema_version, payment_ref, invoice_source,
                       invoice_ref, amount_minor, currency, occurred_at, received_at, hash_version,
                       sha256('other'::bytea), business_hash, 'RECEIVED'
                  FROM payment_ingest WHERE id = :id
                RETURNING id""").param("id", accepted.ingestId()).query(UUID.class).single();
        assertThatThrownBy(() -> resolve(businessHashCopy, "PROCESSED", accepted.paymentId(), accepted.journalId()))
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageMatching("(?s).*payment_ingest_(one_accepted_per_payment|journal_unique).*");
    }

    // ---- forged hashes: the trigger compares the fields themselves ----------------------------

    /**
     * Inserts a RECEIVED event that copies the payment's business fields and its business hash, then
     * overrides one column with {@code override} (column = SQL expression). The hash is thus a copy
     * that no longer describes the event's fields. {@code null} overrides nothing (a faithful copy).
     */
    private static UUID copiedEvent(String eventId, UUID paymentId, String column, String override,
                                    String businessHashExpr) {
        String[][] cols = {{"invoice_source", "p.invoice_source"}, {"invoice_ref", "p.invoice_ref"},
                {"amount_minor", "p.amount_minor"}, {"currency", "p.currency"}, {"occurred_at", "p.occurred_at"}};
        StringBuilder select = new StringBuilder();
        for (String[] c : cols) {
            select.append(c[0].equals(column) ? override : c[1]).append(", ");
        }
        return JDBC.sql("""
                INSERT INTO payment_ingest (id, tenant_id, source, event_id, payment_ref, invoice_source, invoice_ref,
                                            amount_minor, currency, occurred_at, payload_hash, status, schema_version,
                                            hash_version, business_hash)
                SELECT gen_random_uuid(), p.tenant_id, p.source, :e, p.payment_ref, %s sha256(convert_to(:e, 'UTF8')),
                       'RECEIVED', 1, 1, %s
                  FROM payments p WHERE p.id = :p
                RETURNING id""".formatted(select, businessHashExpr))
                .param("e", eventId).param("p", paymentId).query(UUID.class).single();
    }

    /** One immutable business field changed, null-safely: values, null to value, value to null, one microsecond. */
    private static final String[][] FIELD_FORGERIES = {
            {"amount_minor", "p.amount_minor + 1"},
            {"occurred_at", "p.occurred_at + interval '1 microsecond'"},
            {"invoice_ref", "'inv-1'"},
            {"invoice_source", "NULL"}};   // applied to a payment that has billing/inv-1: value -> null

    private static UUID paymentWithInvoiceRef(TenantId t, String ref) {
        return JDBC.sql("""
                INSERT INTO payments (id, tenant_id, source, payment_ref, invoice_source, invoice_ref, amount_minor,
                                      currency, unapplied_minor, status, reconciliation_state, occurred_at, payload_hash)
                VALUES (gen_random_uuid(), :t, 'ledgersim', :ref, 'billing', 'inv-1', 100, 'USD', 100, 'UNAPPLIED',
                        'PENDING_EVALUATION', TIMESTAMPTZ '2026-01-01 10:00:00Z', sha256('b'::bytea))
                RETURNING id""").param("t", t.value()).param("ref", ref).query(UUID.class).single();
    }

    @Test
    void copiedHashCannotMakeDifferentFieldsADuplicate() {
        TenantId t = newTenant();
        UUID pay = payment(t, "pay-1", "b");                       // no invoice reference
        UUID withRef = paymentWithInvoiceRef(t, "pay-2");          // billing/inv-1
        int n = 0;
        for (String[] f : FIELD_FORGERIES) {
            // A source without a reference violates a CHECK, so the source forgery removes pay-2's source instead.
            UUID target = f[0].equals("invoice_source") ? withRef : pay;
            UUID ev = copiedEvent("evt-forged-" + n++, target, f[0], f[1], "p.payload_hash");
            assertThatThrownBy(() -> resolve(ev, "DUPLICATE_PAYMENT", target, null))
                    .as("forged %s", f[0]).isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("business fields differ");
        }
        // invoice_ref value -> null on pay-2 (and therefore source too, as the CHECK requires).
        UUID ev = JDBC.sql("""
                INSERT INTO payment_ingest (id, tenant_id, source, event_id, payment_ref, amount_minor, currency,
                                            occurred_at, payload_hash, status, schema_version, hash_version, business_hash)
                SELECT gen_random_uuid(), tenant_id, source, 'evt-forged-null', payment_ref, amount_minor, currency,
                       occurred_at, sha256('n'::bytea), 'RECEIVED', 1, 1, payload_hash
                  FROM payments WHERE id = :p RETURNING id""").param("p", withRef).query(UUID.class).single();
        assertThatThrownBy(() -> resolve(ev, "DUPLICATE_PAYMENT", withRef, null))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("business fields differ");
        // Control: a faithful copy (same fields, same hash) is accepted as a duplicate.
        UUID faithful = copiedEvent("evt-faithful", pay, null, null, "p.payload_hash");
        assertThat(resolve(faithful, "DUPLICATE_PAYMENT", pay, null)).isOne();
    }

    @Test
    void copiedHashCannotMakeDifferentFieldsAConflictEither() {
        TenantId t = newTenant();
        UUID pay = payment(t, "pay-1", "b");
        UUID ev = copiedEvent("evt-1", pay, "amount_minor", "p.amount_minor + 1", "p.payload_hash");
        assertThatThrownBy(() -> resolve(ev, "CONFLICT", pay, null))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("same business hash");
    }

    @Test
    void copiedHashCannotMakeDifferentFieldsAnAcceptedDelivery() {
        TenantId t = newTenant();
        IngestionResult accepted = ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
        UUID ev = copiedEvent("evt-2", accepted.paymentId(), "amount_minor", "p.amount_minor + 1", "p.payload_hash");
        assertThatThrownBy(() -> resolve(ev, "PROCESSED", accepted.paymentId(), accepted.journalId()))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("business fields differ");
    }

    // ---- balanced journals on the wrong accounts cannot back an accepted delivery -------------

    /** Writes and seals a journal with raw SQL, following the V3 lifecycle. Lines: account, debit, credit. */
    private static UUID rawJournal(TenantId t, String key, Object[][] lines) {
        return TX.execute(s -> {
            UUID id = JDBC.sql("""
                    INSERT INTO journal_transactions (id, tenant_id, operation_key, kind, currency)
                    VALUES (gen_random_uuid(), :t, :k, 'PAYMENT_RECEIVED', 'USD') RETURNING id""")
                    .param("t", t.value()).param("k", key).query(UUID.class).single();
            for (int i = 0; i < lines.length; i++) {
                JDBC.sql("""
                        INSERT INTO journal_lines (tenant_id, journal_id, line_no, account_code, debit_minor, credit_minor)
                        VALUES (:t, :j, :n, :a, :d, :c)""")
                        .param("t", t.value()).param("j", id).param("n", (short) (i + 1)).param("a", lines[i][0])
                        .param("d", lines[i][1]).param("c", lines[i][2]).update();
            }
            JDBC.sql("UPDATE journal_transactions SET sealed_at = now() WHERE id = :j").param("j", id).update();
            return id;
        });
    }

    @Test
    void balancedReceiptJournalsWithWrongAccountsOrSplitsAreRejected() {
        Object[][][] wrong = {
                {{"CASH", 100L, 0L}, {"REVENUE", 0L, 100L}},                                   // wrong credit account
                {{"ACCOUNTS_RECEIVABLE", 100L, 0L}, {"UNAPPLIED_RECEIPTS", 0L, 100L}},         // wrong debit account
                {{"UNAPPLIED_RECEIPTS", 100L, 0L}, {"CASH", 0L, 100L}},                        // sides swapped
                {{"CASH", 100L, 0L}, {"UNAPPLIED_RECEIPTS", 0L, 60L}, {"REVENUE", 0L, 40L}},   // split credit, total 100
                {{"CASH", 60L, 0L}, {"CASH", 40L, 0L}, {"UNAPPLIED_RECEIPTS", 0L, 100L}}};     // split debit, total 100
        for (int i = 0; i < wrong.length; i++) {
            TenantId t = newTenant();
            UUID pay = payment(t, "pay-1", "b");
            UUID ev = receivedEvent(t, "evt-1", "pay-1", "b");
            UUID journal = rawJournal(t, "payment-received/ledgersim/pay-1", wrong[i]);
            assertThatThrownBy(() -> resolve(ev, "PROCESSED", pay, journal))
                    .as("journal variant %d", i).isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("exactly CASH debit and UNAPPLIED_RECEIPTS credit");
        }
        // Control: the exact receipt journal is accepted.
        TenantId t = newTenant();
        UUID pay = payment(t, "pay-1", "b");
        UUID ev = receivedEvent(t, "evt-1", "pay-1", "b");
        UUID journal = rawJournal(t, "payment-received/ledgersim/pay-1",
                new Object[][]{{"CASH", 100L, 0L}, {"UNAPPLIED_RECEIPTS", 0L, 100L}});
        assertThat(resolve(ev, "PROCESSED", pay, journal)).isOne();
    }

    @Test
    void receiptJournalForAnotherAmountIsRejected() {
        TenantId t = newTenant();
        UUID pay = payment(t, "pay-1", "b");
        UUID ev = receivedEvent(t, "evt-1", "pay-1", "b");
        UUID journal = rawJournal(t, "payment-received/ledgersim/pay-1",
                new Object[][]{{"CASH", 99L, 0L}, {"UNAPPLIED_RECEIPTS", 0L, 99L}});
        assertThatThrownBy(() -> resolve(ev, "PROCESSED", pay, journal))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("PAYMENT_RECEIVED journal");
    }

    // ---- conflict evidence is insert-only and self-consistent ---------------------------------

    @Test
    void conflictEvidenceCannotBeChangedOrRemoved() {
        TenantId t = newTenant();
        ingestion.ingest(sub(t, "evt-1", "pay-1", 100));
        UUID conflict = ingestion.ingest(sub(t, "evt-1", "pay-1", 200)).conflictId();
        assertDeniedToRuntimeAndRefusedForOwner(
                "UPDATE payment_ingest_conflicts SET amount_minor = 100 WHERE id = '" + conflict + "'", "immutable");
        assertDeniedToRuntimeAndRefusedForOwner(
                "DELETE FROM payment_ingest_conflicts WHERE id = '" + conflict + "'", "immutable");
        assertRejectedAndRolledBack("TRUNCATE payment_ingest_conflicts");
    }

    @Test
    void conflictEvidenceMustShowADifference() {
        TenantId t = newTenant();
        UUID original = ingestion.ingest(sub(t, "evt-1", "pay-1", 100)).ingestId();
        assertThatThrownBy(() -> JDBC.sql("""
                INSERT INTO payment_ingest_conflicts (id, tenant_id, kind, source, event_id, schema_version, payment_ref,
                                                      amount_minor, currency, occurred_at, received_at, hash_version,
                                                      event_hash, business_hash, expected_hash, existing_ingest_id)
                SELECT gen_random_uuid(), tenant_id, 'EVENT_ID_REUSED', source, event_id, 1, payment_ref, amount_minor,
                       currency, occurred_at, now(), 1, payload_hash, business_hash, payload_hash, id
                  FROM payment_ingest WHERE id = :id""").param("id", original).update())
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("payment_ingest_conflicts_links_by_kind");
    }

    @Test
    void reviewQueueAcceptsEventIdConflictsOnly() {
        TenantId t = newTenant();
        assertThat(JDBC.sql("""
                INSERT INTO reconciliation_exceptions (id, tenant_id, reason_code, evidence_json, operation_key)
                VALUES (gen_random_uuid(), :t, 'EVENT_ID_CONFLICT', '{}'::jsonb, 'op-1')""")
                .param("t", t.value()).update()).isOne();
        assertThatThrownBy(() -> JDBC.sql("""
                INSERT INTO reconciliation_exceptions (id, tenant_id, reason_code, evidence_json, operation_key)
                VALUES (gen_random_uuid(), :t, 'MADE_UP', '{}'::jsonb, 'op-2')""").param("t", t.value()).update())
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("reconciliation_exceptions_reason_valid");
    }
}
