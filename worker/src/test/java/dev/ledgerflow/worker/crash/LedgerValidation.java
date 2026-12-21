package dev.ledgerflow.worker.crash;

import dev.ledgerflow.domain.common.TenantId;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Final, order-independent financial validation of one tenant after a Stage 2F crash experiment: the same rules as the
 * api module's {@code FinancialValidation.validateFinalOrderIndependent} (which needs a LedgerSim dataset and the HTTP
 * API, neither available in the worker module), with the expectation taken from the experiment's own
 * {@link CrashWorkload}. Everything is recomputed from raw rows over {@code numeric}; no application code is called.
 * It runs next to, not instead of, {@code LedgerAudit} and {@code BusinessPostingAudit}. Run it only when the pipeline
 * is drained and every process is stopped.
 */
public final class LedgerValidation {

    private final JdbcClient jdbc;

    public LedgerValidation(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public List<String> validateFinal(TenantId tenant, CrashWorkload w) {
        List<String> found = new ArrayList<>();
        String t = tenant.value();
        structural(found, t);

        // ---- exact figures from the workload ----
        equal(found, "invoices", w.invoices(), count("SELECT count(*) FROM invoices WHERE tenant_id = :t", t));
        equal(found, "payments (one per unique business payment)", w.payments(),
                count("SELECT count(*) FROM payments WHERE tenant_id = :t", t));
        Map<String, Long> ingest = group("SELECT status, count(*) FROM payment_ingest WHERE tenant_id = :t GROUP BY 1", t);
        equal(found, "deliveries PROCESSED", w.payments(), ingest.getOrDefault("PROCESSED", 0L));
        equal(found, "deliveries DUPLICATE_PAYMENT", w.duplicates(), ingest.getOrDefault("DUPLICATE_PAYMENT", 0L));
        equal(found, "deliveries in any other status", 0L, ingest.entrySet().stream()
                .filter(e -> !List.of("PROCESSED", "DUPLICATE_PAYMENT").contains(e.getKey()))
                .mapToLong(Map.Entry::getValue).sum());
        BigInteger invoiced = BigInteger.valueOf(w.invoiced());
        BigInteger received = BigInteger.valueOf(w.received());
        BigInteger allocated = BigInteger.valueOf(w.allocated());
        equal(found, "sum of invoice amounts", invoiced, sum("SELECT sum(amount_minor) FROM invoices WHERE tenant_id = :t", t));
        equal(found, "sum of payment amounts", received, sum("SELECT sum(amount_minor) FROM payments WHERE tenant_id = :t", t));
        equal(found, "sum of allocation rows", allocated,
                sum("SELECT sum(amount_minor) FROM allocations WHERE tenant_id = :t", t));
        equal(found, "sum of invoice allocated counters", allocated,
                sum("SELECT sum(allocated_minor) FROM invoices WHERE tenant_id = :t", t));
        equal(found, "sum of payment unapplied counters", received.subtract(allocated),
                sum("SELECT sum(unapplied_minor) FROM payments WHERE tenant_id = :t", t));
        equal(found, "CASH balance = received", received, balance(t, "CASH", true));
        equal(found, "REVENUE balance = invoiced", invoiced, balance(t, "REVENUE", false));
        equal(found, "ACCOUNTS_RECEIVABLE balance = invoiced - allocated", invoiced.subtract(allocated),
                balance(t, "ACCOUNTS_RECEIVABLE", true));
        equal(found, "UNAPPLIED_RECEIPTS balance = received - allocated", received.subtract(allocated),
                balance(t, "UNAPPLIED_RECEIPTS", false));

        // ---- each invoice: allocated = min(amount, sum of the payments naming it) ----
        Map<String, Long> expected = w.allocatedByInvoice();
        Map<String, Long> actual = new LinkedHashMap<>();
        jdbc.sql("SELECT source || '/' || external_ref, allocated_minor FROM invoices WHERE tenant_id = :t").param("t", t)
                .query((rs, i) -> actual.put(rs.getString(1), rs.getLong(2))).list();
        equal(found, "invoices", expected.keySet().stream().sorted().toList(), actual.keySet().stream().sorted().toList());
        equal(found, "invoices whose allocated amount is not min(amount, payments naming it)", 0L,
                expected.entrySet().stream().filter(e -> !e.getValue().equals(actual.get(e.getKey()))).count());

        // ---- states: exact where order-independent, bounds elsewhere ----
        Map<String, Long> states = group("SELECT reconciliation_state, count(*) FROM payments WHERE tenant_id = :t GROUP BY 1", t);
        equal(found, "payments PENDING_EVALUATION", 0L, states.getOrDefault("PENDING_EVALUATION", 0L));
        equal(found, "payments AWAITING_INVOICE", w.awaitingInvoice(), states.getOrDefault("AWAITING_INVOICE", 0L));
        long settled = w.payments() - w.awaitingInvoice();
        equal(found, "payments RECONCILED + NEEDS_REVIEW", settled,
                states.getOrDefault("RECONCILED", 0L) + states.getOrDefault("NEEDS_REVIEW", 0L));
        long withAllocation = expected.values().stream().filter(v -> v > 0).count();
        long allocations = count("SELECT count(*) FROM allocations WHERE tenant_id = :t", t);
        if (allocations < withAllocation || allocations > settled) {
            found.add("allocations: expected between " + withAllocation + " and " + settled + ", actual " + allocations);
        }
        equal(found, "payments with more than one allocation", 0L, count("""
                SELECT count(*) FROM (SELECT payment_id FROM allocations WHERE tenant_id = :t
                                       GROUP BY payment_id HAVING count(*) > 1) d""", t));
        equal(found, "allocations whose payment names another invoice", 0L, count("""
                SELECT count(*) FROM allocations a JOIN payments p ON p.id = a.payment_id JOIN invoices i ON i.id = a.invoice_id
                 WHERE a.tenant_id = :t AND (p.invoice_source IS DISTINCT FROM i.source
                                             OR p.invoice_ref IS DISTINCT FROM i.external_ref)""", t));
        equal(found, "payments with a residual while the invoice they name is still outstanding", 0L, count("""
                SELECT count(*) FROM payments p JOIN invoices i ON i.tenant_id = p.tenant_id
                       AND i.source = p.invoice_source AND i.external_ref = p.invoice_ref
                 WHERE p.tenant_id = :t AND p.unapplied_minor > 0 AND i.allocated_minor < i.amount_minor""", t));
        equal(found, "payments with a residual against an existing invoice and no open OVERPAYMENT item", 0L, count("""
                SELECT count(*) FROM payments p JOIN invoices i ON i.tenant_id = p.tenant_id
                       AND i.source = p.invoice_source AND i.external_ref = p.invoice_ref
                 WHERE p.tenant_id = :t AND p.unapplied_minor > 0
                   AND (p.reconciliation_state <> 'NEEDS_REVIEW'
                        OR NOT EXISTS (SELECT 1 FROM reconciliation_exceptions x WHERE x.tenant_id = p.tenant_id
                                        AND x.payment_id = p.id AND x.reason_code = 'OVERPAYMENT' AND x.status = 'OPEN'))""", t));
        return found;
    }

    private void structural(List<String> found, String t) {
        Map<String, Long> kinds = group("SELECT kind, count(*) FROM journal_transactions WHERE tenant_id = :t GROUP BY 1", t);
        equal(found, "INVOICE_ISSUED journals = invoices", count("SELECT count(*) FROM invoices WHERE tenant_id = :t", t),
                kinds.getOrDefault("INVOICE_ISSUED", 0L));
        equal(found, "PAYMENT_RECEIVED journals = payments", count("SELECT count(*) FROM payments WHERE tenant_id = :t", t),
                kinds.getOrDefault("PAYMENT_RECEIVED", 0L));
        equal(found, "ALLOCATION journals = allocations", count("SELECT count(*) FROM allocations WHERE tenant_id = :t", t),
                kinds.getOrDefault("ALLOCATION", 0L));
        equal(found, "journals of any other kind", 0L, kinds.entrySet().stream()
                .filter(e -> !List.of("INVOICE_ISSUED", "PAYMENT_RECEIVED", "ALLOCATION").contains(e.getKey()))
                .mapToLong(Map.Entry::getValue).sum());
        equal(found, "operation keys used by more than one journal", 0L, count("""
                SELECT count(*) FROM (SELECT operation_key FROM journal_transactions WHERE tenant_id = :t
                                       GROUP BY operation_key HAVING count(*) > 1) d""", t));
        equal(found, "ALLOCATION journals without their allocation row", 0L, count("""
                SELECT count(*) FROM journal_transactions j WHERE j.tenant_id = :t AND j.kind = 'ALLOCATION'
                   AND NOT EXISTS (SELECT 1 FROM allocations a WHERE a.tenant_id = j.tenant_id
                                    AND j.operation_key = a.operation_key)""", t));
        equal(found, "trial balance (debits - credits)", BigInteger.ZERO, sum("""
                SELECT sum(debit_minor::numeric - credit_minor::numeric) FROM journal_lines WHERE tenant_id = :t""", t));
        equal(found, "invoices allocated beyond their amount or below zero", 0L, count("""
                SELECT count(*) FROM invoices WHERE tenant_id = :t AND (allocated_minor < 0 OR allocated_minor > amount_minor)""", t));
        equal(found, "payments with unapplied outside 0..amount", 0L, count("""
                SELECT count(*) FROM payments WHERE tenant_id = :t AND (unapplied_minor < 0 OR unapplied_minor > amount_minor)""", t));
        equal(found, "invoices whose counter differs from their allocation rows", 0L, count("""
                SELECT count(*) FROM invoices i WHERE i.tenant_id = :t
                   AND i.allocated_minor::numeric <> COALESCE((SELECT sum(a.amount_minor::numeric) FROM allocations a
                                                                WHERE a.invoice_id = i.id), 0)""", t));
        equal(found, "payments whose applied amount differs from their allocation rows", 0L, count("""
                SELECT count(*) FROM payments p WHERE p.tenant_id = :t
                   AND (p.amount_minor - p.unapplied_minor)::numeric <> COALESCE((SELECT sum(a.amount_minor::numeric)
                                                                                    FROM allocations a WHERE a.payment_id = p.id), 0)""", t));
        equal(found, "allocations linked across tenants", 0L, count("""
                SELECT count(*) FROM allocations a JOIN invoices i ON i.id = a.invoice_id JOIN payments p ON p.id = a.payment_id
                 WHERE (a.tenant_id = :t OR i.tenant_id = :t OR p.tenant_id = :t)
                   AND (i.tenant_id <> a.tenant_id OR p.tenant_id <> a.tenant_id)""", t));
        equal(found, "payments RECONCILED without being fully applied", 0L, count("""
                SELECT count(*) FROM payments p WHERE p.tenant_id = :t AND p.reconciliation_state = 'RECONCILED'
                   AND (p.unapplied_minor <> 0 OR NOT EXISTS (SELECT 1 FROM allocations a WHERE a.payment_id = p.id))""", t));
        equal(found, "payments NEEDS_REVIEW without an open review item", 0L, count("""
                SELECT count(*) FROM payments p WHERE p.tenant_id = :t AND p.reconciliation_state = 'NEEDS_REVIEW'
                   AND NOT EXISTS (SELECT 1 FROM reconciliation_exceptions x
                                    WHERE x.tenant_id = p.tenant_id AND x.payment_id = p.id AND x.status = 'OPEN')""", t));
        equal(found, "payments AWAITING_INVOICE whose invoice exists", 0L, count("""
                SELECT count(*) FROM payments p WHERE p.tenant_id = :t AND p.reconciliation_state = 'AWAITING_INVOICE'
                   AND EXISTS (SELECT 1 FROM invoices i WHERE i.tenant_id = p.tenant_id
                                AND i.source = p.invoice_source AND i.external_ref = p.invoice_ref)""", t));
    }

    /** Row counts, per-account debits and credits and counters: what a recovery must leave unchanged. */
    public String snapshot(TenantId tenant) {
        String t = tenant.value();
        StringBuilder s = new StringBuilder(t);
        for (String table : List.of("invoices", "payments", "payment_ingest", "allocations", "journal_transactions",
                "journal_lines", "reconciliation_exceptions")) {
            s.append(' ').append(table).append('=').append(count("SELECT count(*) FROM " + table + " WHERE tenant_id = :t", t));
        }
        for (String account : List.of("CASH", "ACCOUNTS_RECEIVABLE", "REVENUE", "UNAPPLIED_RECEIPTS")) {
            s.append(' ').append(account).append("=D").append(sum("SELECT sum(debit_minor::numeric) FROM journal_lines "
                    + "WHERE tenant_id = :t AND account_code = '" + account + "'", t)).append("/C").append(sum(
                    "SELECT sum(credit_minor::numeric) FROM journal_lines WHERE tenant_id = :t AND account_code = '"
                            + account + "'", t));
        }
        s.append(" invoice_counters=").append(sum("SELECT sum(allocated_minor) FROM invoices WHERE tenant_id = :t", t))
                .append(" payment_unapplied=").append(sum("SELECT sum(unapplied_minor) FROM payments WHERE tenant_id = :t", t));
        jdbc.sql("SELECT reconciliation_state || ':' || count(*) FROM payments WHERE tenant_id = :t GROUP BY reconciliation_state "
                + "ORDER BY reconciliation_state").param("t", t).query(String.class).list().forEach(x -> s.append(' ').append(x));
        return s.toString();
    }

    /**
     * Every column of every financial row of the tenant, plus its processed-event markers, as JSON text in a
     * deterministic order (the text itself). Two equal lists mean no row was added, removed or changed in any column:
     * amounts, counters, states, versions and timestamps included. Meant for small fixtures.
     */
    public List<String> financialRows(TenantId tenant) {
        List<String> out = new ArrayList<>();
        for (String table : List.of("invoices", "payments", "payment_ingest", "payment_ingest_conflicts", "allocations",
                "journal_transactions", "journal_lines", "reconciliation_exceptions", "consumer_processed_events")) {
            out.addAll(jdbc.sql("SELECT '" + table + " ' || row_to_json(x)::text FROM " + table
                    + " x WHERE tenant_id = :t ORDER BY 1").param("t", tenant.value()).query(String.class).list());
        }
        return out;
    }

    private BigInteger balance(String t, String account, boolean debitNormal) {
        String signed = debitNormal ? "debit_minor::numeric - credit_minor::numeric" : "credit_minor::numeric - debit_minor::numeric";
        return sum("SELECT sum(" + signed + ") FROM journal_lines WHERE tenant_id = :t AND account_code = '" + account + "'", t);
    }

    private Map<String, Long> group(String sql, String t) {
        Map<String, Long> m = new LinkedHashMap<>();
        jdbc.sql(sql).param("t", t).query((rs, i) -> m.put(rs.getString(1), rs.getLong(2))).list();
        return m;
    }

    private long count(String sql, String t) {
        return jdbc.sql(sql).param("t", t).query(Long.class).single();
    }

    private BigInteger sum(String sql, String t) {
        BigDecimal v = jdbc.sql(sql).param("t", t).query(BigDecimal.class).optional().orElse(BigDecimal.ZERO);
        return v.toBigIntegerExact();
    }

    private static void equal(List<String> found, String what, Object expected, Object actual) {
        if (!String.valueOf(expected).equals(String.valueOf(actual))) {
            found.add(what + ": expected " + expected + ", actual " + actual);
        }
    }
}
