package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Sensitivity of {@link FinancialValidation}: a validator that never fails proves nothing.
 *
 * <p>A small hand-computed tenant is built through the real API and must validate clean. Then each financial
 * defect is introduced, one at a time, by a superuser with every trigger switched off (the guards the application
 * relies on are exactly what a defect would bypass), inside a transaction that is always rolled back, so nothing
 * ever commits to the shared test database. The validator must report each defect, and the cross-tenant one from
 * both tenants' point of view.
 */
class FinancialValidationIT extends ApiTestSupport {

    private static final DataSource ADMIN = new DriverManagerDataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(),
            POSTGRES.getPassword());

    /**
     * Invoice A1 (1000), A2 (300). P1 400 and P2 600 pay A1 exactly. P3 500 names an invoice that does not exist.
     * P4 100 names none. P5 500 pays A2 (300) and leaves a residual of 200.
     */
    private FinancialValidation.Expected scenario(TenantId t) {
        assertThat(post("/v1/invoices", t, invoice("A1", 1000)).status()).isEqualTo(201);
        assertThat(post("/v1/invoices", t, invoice("A2", 300)).status()).isEqualTo(201);
        assertThat(post("/v1/payment-events", t, payment("e1", "P1", "A1", 400)).status()).isEqualTo(202);
        assertThat(post("/v1/payment-events", t, payment("e2", "P2", "A1", 600)).status()).isEqualTo(202);
        assertThat(post("/v1/payment-events", t, payment("e3", "P3", "NOPE", 500)).status()).isEqualTo(202);
        assertThat(post("/v1/payment-events", t, payment("e4", "P4", null, 100)).status()).isEqualTo(202);
        assertThat(post("/v1/payment-events", t, payment("e5", "P5", "A2", 500)).status()).isEqualTo(202);
        return new FinancialValidation.Expected(2, 5, 3, 5, 0, 0, BigInteger.valueOf(1300), BigInteger.valueOf(1300),
                BigInteger.valueOf(2100), BigInteger.valueOf(1300), BigInteger.valueOf(800),
                Map.of("RECONCILED", 2L, "AWAITING_INVOICE", 1L, "NEEDS_REVIEW", 2L));
    }

    @Test
    void aCorrectLedgerValidatesCleanInOneSnapshot() {
        TenantId t = tenant();
        FinancialValidation.Expected expected = scenario(t);
        assertThat(ApiTestSupport.<List<String>>inSnapshot(jdbc -> new FinancialValidation(jdbc).validateFinal(t, expected))).isEmpty();
        assertThat(ApiTestSupport.<List<String>>inSnapshot(jdbc -> new FinancialValidation(jdbc).validateInFlight(t))).isEmpty();
        // The snapshot is a pure function of the committed data: taking it twice gives the same value.
        assertThat(ApiTestSupport.<List<String>>inSnapshot(jdbc -> new FinancialValidation(jdbc).snapshot(List.of(t))))
                .isEqualTo(ApiTestSupport.<List<String>>inSnapshot(jdbc -> new FinancialValidation(jdbc).snapshot(List.of(t))));
    }

    static Stream<Arguments> defects() {
        String one = "(SELECT %s FROM %s WHERE tenant_id = :t%s LIMIT 1)";
        return Stream.of(
                Arguments.of("invoice counter drifts by one", "ALTER TABLE invoices DROP CONSTRAINT invoices_status_consistent; "
                        + "UPDATE invoices SET allocated_minor = allocated_minor - 1 "
                        + "WHERE tenant_id = :t AND external_ref = 'A2'", "invoices whose counter differs", true),
                Arguments.of("invoice over-allocated", "ALTER TABLE invoices DROP CONSTRAINT invoices_allocation_bounds; "
                        + "ALTER TABLE invoices DROP CONSTRAINT invoices_status_consistent; "
                        + "UPDATE invoices SET allocated_minor = amount_minor + 5 "
                        + "WHERE tenant_id = :t AND external_ref = 'A2'", "allocated beyond their amount", true),
                Arguments.of("payment applied amount drifts", "UPDATE payments SET unapplied_minor = unapplied_minor - 1 "
                        + "WHERE tenant_id = :t AND payment_ref = 'P5'", "payment unapplied counters", true),
                Arguments.of("an allocation row is missing", "DELETE FROM allocations WHERE tenant_id = :t AND id = "
                        + one.formatted("id", "allocations", ""), "allocations: expected 3, actual 2", true),
                Arguments.of("an allocation journal is missing", "DELETE FROM journal_transactions WHERE tenant_id = :t "
                        + "AND id = " + one.formatted("id", "journal_transactions", " AND kind = 'ALLOCATION'"),
                        "ALLOCATION journals: expected 3, actual 2", true),
                Arguments.of("an accepted event was never stored", "DELETE FROM payment_ingest WHERE tenant_id = :t "
                        + "AND event_id = 'e2'", "stored deliveries PROCESSED: expected 5, actual 4", true),
                Arguments.of("an account balance is off by one", "UPDATE journal_lines SET debit_minor = debit_minor + 1 "
                        + "WHERE (journal_id, line_no) IN (SELECT journal_id, line_no FROM journal_lines "
                        + "WHERE tenant_id = :t AND account_code = 'CASH' LIMIT 1)", "CASH balance = received", true),
                Arguments.of("trial balance is off", "UPDATE journal_lines SET credit_minor = credit_minor + 1 "
                        + "WHERE (journal_id, line_no) IN (SELECT journal_id, line_no FROM journal_lines "
                        + "WHERE tenant_id = :t AND account_code = 'REVENUE' LIMIT 1)", "trial balance", true),
                Arguments.of("a payment is stuck pending evaluation", "UPDATE payments SET "
                        + "reconciliation_state = 'PENDING_EVALUATION' WHERE tenant_id = :t AND payment_ref = 'P4'",
                        "payments still PENDING_EVALUATION", false),
                Arguments.of("an awaiting payment's invoice exists", "UPDATE payments SET invoice_ref = 'A1' "
                        + "WHERE tenant_id = :t AND payment_ref = 'P3'", "AWAITING_INVOICE whose invoice exists", false),
                Arguments.of("a review state has no open item", "UPDATE reconciliation_exceptions SET status = 'RESOLVED', "
                        + "resolved_at = now() WHERE tenant_id = :t", "NEEDS_REVIEW without an open review item", true),
                Arguments.of("a payment is marked reconciled with a residual", "ALTER TABLE payments DROP CONSTRAINT payments_reconciled_fully_applied; "
                        + "UPDATE payments SET reconciliation_state = 'RECONCILED' WHERE tenant_id = :t AND payment_ref = 'P5'",
                        "RECONCILED without being fully applied", true));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("defects")
    void everyIntroducedDefectIsReported(String defect, String tamperSql, String expectedFinding, boolean structural) {
        TenantId t = tenant();
        FinancialValidation.Expected expected = scenario(t);
        List<String> found = tamperedAndRolledBack(t.value(), tamperSql, jdbc ->
                new FinancialValidation(jdbc).validateFinal(t, expected));
        assertThat(found).as("final validation: %s", defect).anyMatch(f -> f.contains(expectedFinding));
        // A real integrity defect must also be caught without a dataset or a drained workload.
        List<String> inFlight = tamperedAndRolledBack(t.value(), tamperSql, jdbc -> new FinancialValidation(jdbc).validateInFlight(t));
        if (structural) {
            assertThat(inFlight).as("in-flight validation: %s", defect).isNotEmpty();
        } else {
            assertThat(inFlight).as("a transient, explainable state is not a defect in flight: %s", defect).isEmpty();
        }
    }

    @Test
    void anAllocationLinkedAcrossTenantsIsReportedFromBothTenants() {
        TenantId a = tenant();
        TenantId b = tenant();
        FinancialValidation.Expected expectedA = scenario(a);
        assertThat(post("/v1/invoices", b, invoice("B1", 700)).status()).isEqualTo(201);
        FinancialValidation.Expected expectedB = new FinancialValidation.Expected(1, 0, 0, 0, 0, 0, BigInteger.valueOf(700),
                BigInteger.ZERO, BigInteger.ZERO, BigInteger.ZERO, BigInteger.ZERO, Map.of());
        assertThat(ApiTestSupport.<List<String>>inSnapshot(jdbc -> new FinancialValidation(jdbc).validateFinal(b, expectedB))).isEmpty();
        TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(ADMIN));
        List<List<String>> both = tx.execute(status -> {
            JdbcClient admin = JdbcClient.create(ADMIN);
            admin.sql("SET LOCAL session_replication_role = replica").update();
            admin.sql("""
                    UPDATE allocations SET invoice_id = (SELECT id FROM invoices WHERE tenant_id = :b AND external_ref = 'B1')
                     WHERE tenant_id = :a AND id = (SELECT id FROM allocations WHERE tenant_id = :a LIMIT 1)""")
                    .param("a", a.value()).param("b", b.value()).update();
            List<List<String>> result = List.of(new FinancialValidation(admin).validateInFlight(a), new FinancialValidation(admin).validateInFlight(b));
            status.setRollbackOnly();
            return result;
        });
        assertThat(both.get(0)).anyMatch(f -> f.contains("linked to another tenant's invoice or payment"));
        assertThat(both.get(1)).anyMatch(f -> f.contains("other tenants linked to this tenant's"));
    }

    @Test
    void anIncompleteButStructurallyCorrectWorkloadPassesInFlightAndFailsFinalValidation() {
        TenantId t = tenant();
        FinancialValidation.Expected full = new FinancialValidation.Expected(2, 5, 3, 5, 0, 0, BigInteger.valueOf(1300),
                BigInteger.valueOf(1300), BigInteger.valueOf(2100), BigInteger.valueOf(1300), BigInteger.valueOf(800),
                Map.of("RECONCILED", 2L, "AWAITING_INVOICE", 1L, "NEEDS_REVIEW", 2L));
        // Only part of the dataset has arrived: one invoice, a payment that matched it, and a payment awaiting another.
        assertThat(post("/v1/invoices", t, invoice("A1", 1000)).status()).isEqualTo(201);
        assertThat(post("/v1/payment-events", t, payment("e1", "P1", "A1", 400)).status()).isEqualTo(202);
        assertThat(post("/v1/payment-events", t, payment("e3", "P3", "NOPE", 500)).status()).isEqualTo(202);
        assertThat(ApiTestSupport.<List<String>>inSnapshot(jdbc -> new FinancialValidation(jdbc).validateInFlight(t)))
                .as("a correct but incomplete ledger").isEmpty();
        List<String> final_ = ApiTestSupport.<List<String>>inSnapshot(jdbc -> new FinancialValidation(jdbc).validateFinal(t, full));
        assertThat(final_).anyMatch(f -> f.startsWith("invoices: expected 2, actual 1"));
        assertThat(final_).anyMatch(f -> f.startsWith("sum of invoice amounts"));
        assertThat(final_).anyMatch(f -> f.startsWith("CASH balance = received"));
        assertThat(final_).anyMatch(f -> f.startsWith("payments in state NEEDS_REVIEW"));
        // The rest of the dataset arrives: the same ledger now passes the final validation too.
        assertThat(post("/v1/invoices", t, invoice("A2", 300)).status()).isEqualTo(201);
        assertThat(post("/v1/payment-events", t, payment("e2", "P2", "A1", 600)).status()).isEqualTo(202);
        assertThat(post("/v1/payment-events", t, payment("e4", "P4", null, 100)).status()).isEqualTo(202);
        assertThat(post("/v1/payment-events", t, payment("e5", "P5", "A2", 500)).status()).isEqualTo(202);
        assertThat(ApiTestSupport.<List<String>>inSnapshot(jdbc -> new FinancialValidation(jdbc).validateFinal(t, full))).isEmpty();
    }

    /** The scenario's per-invoice expectation: min(amount, payments naming it). */
    private static final Map<String, BigInteger> PER_INVOICE = Map.of("billing/A1", BigInteger.valueOf(1000),
            "billing/A2", BigInteger.valueOf(300));

    /**
     * Stage 2C.1: the order-independent final validation (asynchronous processing) passes the same correct ledger
     * and reports every defect above, plus a wrong per-invoice expectation and a residual left on a payment whose
     * invoice is still outstanding.
     */
    @Test
    void theOrderIndependentValidationPassesACorrectLedgerAndReportsEveryDefect() {
        TenantId t = tenant();
        FinancialValidation.Expected expected = scenario(t);
        assertThat(ApiTestSupport.<List<String>>inSnapshot(jdbc -> new FinancialValidation(jdbc)
                .validateFinalOrderIndependent(t, expected, PER_INVOICE))).isEmpty();
        defects().forEach(args -> {
            Object[] a = args.get();
            List<String> found = tamperedAndRolledBack(t.value(), (String) a[1], jdbc ->
                    new FinancialValidation(jdbc).validateFinalOrderIndependent(t, expected, PER_INVOICE));
            assertThat(found).as("order-independent validation: %s", a[0]).isNotEmpty();
        });
        List<String> wrongExpectation = ApiTestSupport.<List<String>>inSnapshot(jdbc -> new FinancialValidation(jdbc)
                .validateFinalOrderIndependent(t, expected, Map.of("billing/A1", BigInteger.valueOf(999),
                        "billing/A2", BigInteger.valueOf(300))));
        assertThat(wrongExpectation).anyMatch(f -> f.startsWith("invoices whose allocated amount is not min("));
        assertThat(wrongExpectation).anyMatch(f -> f.startsWith("per-invoice expectation adds up"));
        // P1 keeps 100 of its 400 although A1 then still has 100 outstanding (counters kept consistent).
        List<String> underApplied = tamperedAndRolledBack(t.value(), "ALTER TABLE invoices DROP CONSTRAINT "
                + "invoices_status_consistent; ALTER TABLE payments DROP CONSTRAINT payments_reconciled_fully_applied; "
                + "WITH p AS (UPDATE payments SET unapplied_minor = 100, status = 'PARTIALLY_APPLIED' "
                + "WHERE tenant_id = :t AND payment_ref = 'P1' "
                + "RETURNING id), a AS (UPDATE allocations SET amount_minor = 300 WHERE payment_id IN (SELECT id FROM p) "
                + "RETURNING invoice_id) UPDATE invoices SET allocated_minor = 900 WHERE id IN (SELECT invoice_id FROM a)",
                jdbc -> new FinancialValidation(jdbc).validateFinalOrderIndependent(t, expected, PER_INVOICE));
        assertThat(underApplied).anyMatch(f -> f.startsWith("payments with a residual while the invoice they name is "
                + "still outstanding"));
    }

    /**
     * Applies {@code sql} as the superuser with all triggers off, runs {@code check} in the same transaction, rolls
     * back. Some defects also need a CHECK constraint dropped first: the database refuses them even to a superuser.
     */
    private static <T> T tamperedAndRolledBack(String tenant, String sql, java.util.function.Function<JdbcClient, T> check) {
        TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(ADMIN));
        return tx.execute(status -> {
            JdbcClient admin = JdbcClient.create(ADMIN);
            admin.sql("SET LOCAL session_replication_role = replica").update();
            // "DDL; DML": constraints are dropped first where the database would otherwise refuse the defect.
            // PostgreSQL DDL is transactional, so this too is rolled back.
            String[] parts = sql.split("; ");
            for (int i = 0; i < parts.length - 1; i++) {
                admin.sql(parts[i]).update();
            }
            int changed = admin.sql(parts[parts.length - 1]).param("t", tenant).update();
            assertThat(changed).as("the defect must change a row: %s", sql).isPositive();
            T result = check.apply(admin);
            status.setRollbackOnly();
            return result;
        });
    }
}
