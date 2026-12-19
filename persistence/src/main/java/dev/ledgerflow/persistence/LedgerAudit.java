package dev.ledgerflow.persistence;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Independent SQL audit of ledger integrity. It recomputes every invariant from raw rows and does
 * not trust triggers, derived columns or Java code. Each check returns the number of violating
 * rows; a clean ledger has all zeros. Used by tests now and at the end of every benchmark run (1H).
 */
public class LedgerAudit {

    /** Check name → SQL returning one bigint: the count of violations. Order is stable for reports. */
    private static final Map<String, String> CHECKS = new LinkedHashMap<>();

    static {
        CHECKS.put("unsealed_journals",
                "SELECT count(*) FROM journal_transactions WHERE sealed_at IS NULL");
        CHECKS.put("unbalanced_journals", """
                SELECT count(*) FROM (
                  SELECT j.id FROM journal_transactions j LEFT JOIN journal_lines l ON l.journal_id = j.id
                   GROUP BY j.id
                  HAVING coalesce(sum(l.debit_minor), 0) <> coalesce(sum(l.credit_minor), 0)) x""");
        CHECKS.put("journals_with_fewer_than_two_lines", """
                SELECT count(*) FROM (
                  SELECT j.id FROM journal_transactions j LEFT JOIN journal_lines l ON l.journal_id = j.id
                   GROUP BY j.id HAVING count(l.line_no) < 2) x""");
        CHECKS.put("non_contiguous_line_numbers", """
                SELECT count(*) FROM (
                  SELECT journal_id FROM journal_lines GROUP BY journal_id
                  HAVING min(line_no) <> 1 OR max(line_no) <> count(*)) x""");
        CHECKS.put("seal_metadata_mismatch", """
                SELECT count(*) FROM journal_transactions j
                 WHERE j.sealed_at IS NOT NULL AND (
                       j.line_count <> (SELECT count(*) FROM journal_lines l WHERE l.journal_id = j.id)
                    OR j.total_minor <> (SELECT sum(debit_minor) FROM journal_lines l WHERE l.journal_id = j.id))""");
        CHECKS.put("cross_tenant_lines", """
                SELECT count(*) FROM journal_lines l JOIN journal_transactions j ON j.id = l.journal_id
                 WHERE l.tenant_id <> j.tenant_id""");
        CHECKS.put("compensations_not_exact_inverse", """
                SELECT count(*) FROM journal_transactions c
                 WHERE c.kind = 'COMPENSATION' AND EXISTS (
                   SELECT l.line_no, l.account_code, l.credit_minor, l.debit_minor
                     FROM journal_lines l WHERE l.journal_id = c.reverses_journal_id
                   EXCEPT
                   SELECT l.line_no, l.account_code, l.debit_minor, l.credit_minor
                     FROM journal_lines l WHERE l.journal_id = c.id
                   UNION ALL
                   (SELECT l.line_no, l.account_code, l.debit_minor, l.credit_minor
                      FROM journal_lines l WHERE l.journal_id = c.id
                    EXCEPT
                    SELECT l.line_no, l.account_code, l.credit_minor, l.debit_minor
                      FROM journal_lines l WHERE l.journal_id = c.reverses_journal_id))""");
        CHECKS.put("tenant_trial_balance_off", """
                SELECT count(*) FROM (
                  SELECT tenant_id FROM journal_lines GROUP BY tenant_id
                  HAVING sum(debit_minor) <> sum(credit_minor)) x""");
        CHECKS.put("invoice_allocation_drift", """
                SELECT count(*) FROM invoices i
                 WHERE i.allocated_minor <> coalesce((SELECT sum(a.amount_minor) FROM allocations a
                                                       WHERE a.invoice_id = i.id), 0)""");
        CHECKS.put("payment_allocation_drift", """
                SELECT count(*) FROM payments p
                 WHERE p.amount_minor - p.unapplied_minor <> coalesce((SELECT sum(a.amount_minor) FROM allocations a
                                                                        WHERE a.payment_id = p.id), 0)""");
        CHECKS.put("over_allocated_invoices", """
                SELECT count(*) FROM invoices i
                 WHERE (SELECT coalesce(sum(a.amount_minor), 0) FROM allocations a WHERE a.invoice_id = i.id) > i.amount_minor""");
        CHECKS.put("over_applied_payments", """
                SELECT count(*) FROM payments p
                 WHERE (SELECT coalesce(sum(a.amount_minor), 0) FROM allocations a WHERE a.payment_id = p.id) > p.amount_minor""");
        CHECKS.put("cross_tenant_allocations", """
                SELECT count(*) FROM allocations a
                  JOIN invoices i ON i.id = a.invoice_id
                  JOIN payments p ON p.id = a.payment_id
                 WHERE a.tenant_id <> i.tenant_id OR a.tenant_id <> p.tenant_id""");
        CHECKS.put("duplicate_operation_keys", """
                SELECT count(*) FROM (
                  SELECT tenant_id, operation_key FROM journal_transactions
                   GROUP BY tenant_id, operation_key HAVING count(*) > 1) x""");
    }

    private final JdbcClient jdbc;

    public LedgerAudit(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    public Report run() {
        Map<String, Long> results = new LinkedHashMap<>();
        CHECKS.forEach((name, sql) -> results.put(name, jdbc.sql(sql).query(Long.class).single()));
        return new Report(Map.copyOf(results));
    }

    public record Report(Map<String, Long> violations) {
        public boolean clean() {
            return violations.values().stream().allMatch(v -> v == 0L);
        }

        public Map<String, Long> nonZero() {
            Map<String, Long> bad = new LinkedHashMap<>();
            violations.forEach((k, v) -> {
                if (v != 0L) {
                    bad.put(k, v);
                }
            });
            return bad;
        }
    }
}
