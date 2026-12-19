package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.common.TenantId;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Independent SQL audit of <em>business</em> postings: payment ingestion (1C) and invoice issuance,
 * reconciliation and allocation (1D). {@link LedgerAudit} proves journals are structurally sound;
 * this proves they are the right journals: exactly one correct journal per payment, invoice and
 * allocation, none without its business record, every delivery and conflict consistently
 * recorded, counters and states agreeing with allocation rows, and the AR, UNAPPLIED_RECEIPTS,
 * CASH and REVENUE balances of each tenant equal to the totals of its business records.
 *
 * <p>Independence: every check is recomputed from raw rows. It does not call Java domain code and
 * does not rely on triggers or stored derived columns. In particular the canonical hashes (v1,
 * ADR-0006, ADR-0007) are recomputed here in SQL, as a second implementation of
 * {@code PaymentCanonicalForm} and {@code InvoiceCanonicalForm}. Every sum is taken over
 * {@code numeric}, so aggregation can neither overflow nor wrap.
 *
 * <p>Each check returns the number of violating rows; a clean ledger has all zeros. {@link #run()}
 * audits the whole database, {@link #run(TenantId)} one tenant (for tests sharing a database).
 */
public class BusinessPostingAudit {

    private static final String NL = "chr(10)";
    private static final String DEBIT_NORMAL = "l.debit_minor::numeric - l.credit_minor::numeric";
    private static final String CREDIT_NORMAL = "l.credit_minor::numeric - l.debit_minor::numeric";

    /** Check name → SQL counting violations. {@code :all} / {@code :tenant} scope it. Order is stable. */
    private static final Map<String, String> CHECKS = new LinkedHashMap<>();

    static {
        String receiptKey = "'payment-received/' || p.source || '/' || p.payment_ref";

        CHECKS.put("payments_missing_receipt_journal", """
                SELECT count(*) FROM payments p
                 WHERE (:all OR p.tenant_id = :tenant)
                   AND NOT EXISTS (SELECT 1 FROM journal_transactions j
                                    WHERE j.tenant_id = p.tenant_id AND j.operation_key = %s)""".formatted(receiptKey));

        // Exactly two lines: CASH debit and UNAPPLIED_RECEIPTS credit, both for the payment amount.
        CHECKS.put("payment_receipt_journals_incorrect", """
                SELECT count(*) FROM payments p
                  JOIN journal_transactions j ON j.tenant_id = p.tenant_id AND j.operation_key = %s
                 WHERE (:all OR p.tenant_id = :tenant)
                   AND (j.kind <> 'PAYMENT_RECEIVED' OR j.currency <> p.currency OR j.reverses_journal_id IS NOT NULL
                        OR (SELECT count(*) FROM journal_lines l WHERE l.journal_id = j.id) <> 2
                        OR NOT EXISTS (SELECT 1 FROM journal_lines l
                                        WHERE l.journal_id = j.id AND l.tenant_id = p.tenant_id
                                          AND l.account_code = 'CASH'
                                          AND l.debit_minor = p.amount_minor AND l.credit_minor = 0)
                        OR NOT EXISTS (SELECT 1 FROM journal_lines l
                                        WHERE l.journal_id = j.id AND l.tenant_id = p.tenant_id
                                          AND l.account_code = 'UNAPPLIED_RECEIPTS'
                                          AND l.credit_minor = p.amount_minor AND l.debit_minor = 0))"""
                .formatted(receiptKey));

        CHECKS.put("orphaned_payment_receipt_journals", """
                SELECT count(*) FROM journal_transactions j
                 WHERE (:all OR j.tenant_id = :tenant)
                   AND (j.kind = 'PAYMENT_RECEIVED' OR j.operation_key LIKE 'payment-received/%%')
                   AND NOT EXISTS (SELECT 1 FROM payments p
                                    WHERE p.tenant_id = j.tenant_id AND j.operation_key = %s)""".formatted(receiptKey));

        // A receipt journal is posted only by the one accepted delivery of its payment.
        CHECKS.put("receipt_journals_not_linked_to_one_accepted_event", """
                SELECT count(*) FROM journal_transactions j
                 WHERE (:all OR j.tenant_id = :tenant) AND j.kind = 'PAYMENT_RECEIVED'
                   AND (SELECT count(*) FROM payment_ingest e
                         WHERE e.tenant_id = j.tenant_id AND e.journal_id = j.id AND e.status = 'PROCESSED') <> 1""");

        CHECKS.put("payments_without_exactly_one_accepted_event", """
                SELECT count(*) FROM payments p
                 WHERE (:all OR p.tenant_id = :tenant)
                   AND (SELECT count(*) FROM payment_ingest e
                         WHERE e.tenant_id = p.tenant_id AND e.payment_id = p.id AND e.status = 'PROCESSED') <> 1""");

        CHECKS.put("payment_hash_mismatch", """
                SELECT count(*) FROM payments p
                 WHERE (:all OR p.tenant_id = :tenant) AND p.payload_hash <> %s""".formatted(businessHashV1("p")));

        CHECKS.put("ingest_hash_mismatch", """
                SELECT count(*) FROM payment_ingest e
                 WHERE (:all OR e.tenant_id = :tenant)
                   AND (e.hash_version <> 1 OR e.payload_hash <> %s OR e.business_hash <> %s)"""
                .formatted(eventHashV1("e"), businessHashV1("e")));

        CHECKS.put("conflict_hash_mismatch", """
                SELECT count(*) FROM payment_ingest_conflicts c
                 WHERE (:all OR c.tenant_id = :tenant)
                   AND (c.hash_version <> 1 OR c.event_hash <> %s OR c.business_hash <> %s)"""
                .formatted(eventHashV1("c"), businessHashV1("c")));

        CHECKS.put("accepted_events_inconsistent", """
                SELECT count(*) FROM payment_ingest e
                  JOIN payments p ON p.tenant_id = e.tenant_id AND p.id = e.payment_id
                  LEFT JOIN journal_transactions j ON j.tenant_id = e.tenant_id AND j.id = e.journal_id
                 WHERE (:all OR e.tenant_id = :tenant) AND e.status = 'PROCESSED'
                   AND (e.source <> p.source OR e.payment_ref <> p.payment_ref OR e.business_hash <> p.payload_hash
                        OR j.id IS NULL OR j.operation_key <> %s)""".formatted(receiptKey));

        CHECKS.put("duplicate_events_inconsistent", """
                SELECT count(*) FROM payment_ingest e
                  JOIN payments p ON p.tenant_id = e.tenant_id AND p.id = e.payment_id
                 WHERE (:all OR e.tenant_id = :tenant) AND e.status = 'DUPLICATE_PAYMENT'
                   AND (e.source <> p.source OR e.payment_ref <> p.payment_ref OR e.business_hash <> p.payload_hash
                        OR e.journal_id IS NOT NULL)""");

        CHECKS.put("conflict_events_inconsistent", """
                SELECT count(*) FROM payment_ingest e
                  JOIN payments p ON p.tenant_id = e.tenant_id AND p.id = e.payment_id
                 WHERE (:all OR e.tenant_id = :tenant) AND e.status = 'CONFLICT'
                   AND (e.source <> p.source OR e.payment_ref <> p.payment_ref OR e.business_hash = p.payload_hash
                        OR e.journal_id IS NOT NULL
                        OR NOT EXISTS (SELECT 1 FROM payment_ingest_conflicts c
                                        WHERE c.tenant_id = e.tenant_id AND c.conflicting_ingest_id = e.id
                                          AND c.kind = 'PAYMENT_REF_REUSED'))""");

        // Evidence must describe what it claims: the reused identity, a real difference, the right payment.
        CHECKS.put("conflict_evidence_inconsistent", """
                SELECT count(*) FROM payment_ingest_conflicts c
                  LEFT JOIN payment_ingest o ON o.tenant_id = c.tenant_id AND o.id = c.existing_ingest_id
                  LEFT JOIN payment_ingest d ON d.tenant_id = c.tenant_id AND d.id = c.conflicting_ingest_id
                  LEFT JOIN payments p ON p.tenant_id = c.tenant_id AND p.id = c.payment_id
                 WHERE (:all OR c.tenant_id = :tenant)
                   AND CASE c.kind
                       WHEN 'EVENT_ID_REUSED' THEN
                            o.id IS NULL OR o.source <> c.source OR o.event_id <> c.event_id
                            OR o.payload_hash <> c.expected_hash OR o.payload_hash = c.event_hash
                            OR c.payment_id IS DISTINCT FROM o.payment_id
                       WHEN 'PAYMENT_REF_REUSED' THEN
                            d.id IS NULL OR p.id IS NULL OR d.status <> 'CONFLICT' OR d.payment_id <> c.payment_id
                            OR d.payload_hash <> c.event_hash OR d.business_hash <> c.business_hash
                            OR p.source <> c.source OR p.payment_ref <> c.payment_ref
                            OR p.payload_hash <> c.expected_hash OR p.payload_hash = c.business_hash
                       ELSE true END""");

        CHECKS.put("conflicts_without_review_item", """
                SELECT count(*) FROM payment_ingest_conflicts c
                 WHERE (:all OR c.tenant_id = :tenant)
                   AND NOT EXISTS (SELECT 1 FROM reconciliation_exceptions x
                                    WHERE x.tenant_id = c.tenant_id
                                      AND x.payment_id IS NOT DISTINCT FROM c.payment_id
                                      AND x.reason_code = CASE c.kind WHEN 'EVENT_ID_REUSED' THEN 'EVENT_ID_CONFLICT'
                                                                      ELSE 'CONFLICTING_DUPLICATE' END)""");

        // The synchronous path resolves every event in the transaction that receives it (Stage 2 will revisit).
        CHECKS.put("unresolved_ingest_events", """
                SELECT count(*) FROM payment_ingest e
                 WHERE (:all OR e.tenant_id = :tenant) AND e.status = 'RECEIVED'""");

        // ---- 1D: invoice issuance ----------------------------------------------------------------
        String issueKey = "'invoice-issued/' || i.source || '/' || i.external_ref";

        CHECKS.put("invoices_missing_issuance_journal", """
                SELECT count(*) FROM invoices i
                 WHERE (:all OR i.tenant_id = :tenant)
                   AND NOT EXISTS (SELECT 1 FROM journal_transactions j
                                    WHERE j.tenant_id = i.tenant_id AND j.operation_key = %s)""".formatted(issueKey));

        // Exactly two lines: ACCOUNTS_RECEIVABLE debit and REVENUE credit, both for the invoice amount.
        CHECKS.put("invoice_issuance_journals_incorrect", """
                SELECT count(*) FROM invoices i
                  JOIN journal_transactions j ON j.tenant_id = i.tenant_id AND j.operation_key = %s
                 WHERE (:all OR i.tenant_id = :tenant)
                   AND (j.kind <> 'INVOICE_ISSUED' OR j.currency <> i.currency OR j.reverses_journal_id IS NOT NULL
                        OR (SELECT count(*) FROM journal_lines l WHERE l.journal_id = j.id) <> 2
                        OR NOT EXISTS (SELECT 1 FROM journal_lines l
                                        WHERE l.journal_id = j.id AND l.tenant_id = i.tenant_id
                                          AND l.account_code = 'ACCOUNTS_RECEIVABLE'
                                          AND l.debit_minor = i.amount_minor AND l.credit_minor = 0)
                        OR NOT EXISTS (SELECT 1 FROM journal_lines l
                                        WHERE l.journal_id = j.id AND l.tenant_id = i.tenant_id
                                          AND l.account_code = 'REVENUE'
                                          AND l.credit_minor = i.amount_minor AND l.debit_minor = 0))"""
                .formatted(issueKey));

        // Also catches a second issuance journal for one invoice: its key cannot be the invoice's.
        CHECKS.put("orphaned_invoice_issuance_journals", """
                SELECT count(*) FROM journal_transactions j
                 WHERE (:all OR j.tenant_id = :tenant)
                   AND (j.kind = 'INVOICE_ISSUED' OR j.operation_key LIKE 'invoice-issued/%%')
                   AND NOT EXISTS (SELECT 1 FROM invoices i
                                    WHERE i.tenant_id = j.tenant_id AND j.operation_key = %s)""".formatted(issueKey));

        CHECKS.put("invoice_hash_mismatch", """
                SELECT count(*) FROM invoices i
                 WHERE (:all OR i.tenant_id = :tenant) AND i.payload_hash <> %s""".formatted(invoiceHashV1("i")));

        // ---- 1D: allocations --------------------------------------------------------------------
        String allocationKey = "'allocation/' || a.payment_id || '/' || a.invoice_id";

        CHECKS.put("allocation_operation_key_mismatch", """
                SELECT count(*) FROM allocations a
                 WHERE (:all OR a.tenant_id = :tenant) AND a.operation_key <> %s""".formatted(allocationKey));

        CHECKS.put("allocations_missing_journal", """
                SELECT count(*) FROM allocations a
                 WHERE (:all OR a.tenant_id = :tenant)
                   AND NOT EXISTS (SELECT 1 FROM journal_transactions j
                                    WHERE j.tenant_id = a.tenant_id AND j.operation_key = %s)""".formatted(allocationKey));

        // Exactly two lines: UNAPPLIED_RECEIPTS debit and ACCOUNTS_RECEIVABLE credit, both for the allocated amount.
        CHECKS.put("allocation_journals_incorrect", """
                SELECT count(*) FROM allocations a
                  JOIN journal_transactions j ON j.tenant_id = a.tenant_id AND j.operation_key = %s
                 WHERE (:all OR a.tenant_id = :tenant)
                   AND (j.kind <> 'ALLOCATION' OR j.currency <> a.currency OR j.reverses_journal_id IS NOT NULL
                        OR (SELECT count(*) FROM journal_lines l WHERE l.journal_id = j.id) <> 2
                        OR NOT EXISTS (SELECT 1 FROM journal_lines l
                                        WHERE l.journal_id = j.id AND l.tenant_id = a.tenant_id
                                          AND l.account_code = 'UNAPPLIED_RECEIPTS'
                                          AND l.debit_minor = a.amount_minor AND l.credit_minor = 0)
                        OR NOT EXISTS (SELECT 1 FROM journal_lines l
                                        WHERE l.journal_id = j.id AND l.tenant_id = a.tenant_id
                                          AND l.account_code = 'ACCOUNTS_RECEIVABLE'
                                          AND l.credit_minor = a.amount_minor AND l.debit_minor = 0))"""
                .formatted(allocationKey));

        CHECKS.put("orphaned_allocation_journals", """
                SELECT count(*) FROM journal_transactions j
                 WHERE (:all OR j.tenant_id = :tenant)
                   AND (j.kind = 'ALLOCATION' OR j.operation_key LIKE 'allocation/%%')
                   AND NOT EXISTS (SELECT 1 FROM allocations a
                                    WHERE a.tenant_id = j.tenant_id AND j.operation_key = %s)""".formatted(allocationKey));

        // Looked up by id alone, so a link into another tenant is found even if a constraint were missing.
        CHECKS.put("cross_tenant_allocations", """
                SELECT count(*) FROM allocations a
                 WHERE (:all OR a.tenant_id = :tenant)
                   AND (NOT EXISTS (SELECT 1 FROM invoices i WHERE i.id = a.invoice_id AND i.tenant_id = a.tenant_id)
                        OR NOT EXISTS (SELECT 1 FROM payments p WHERE p.id = a.payment_id AND p.tenant_id = a.tenant_id)
                        OR EXISTS (SELECT 1 FROM invoices i WHERE i.id = a.invoice_id AND i.tenant_id <> a.tenant_id)
                        OR EXISTS (SELECT 1 FROM payments p WHERE p.id = a.payment_id AND p.tenant_id <> a.tenant_id))""");

        // Exact matching only: the invoice is the one the payment's own source-qualified reference names.
        CHECKS.put("allocations_not_matching_reference", """
                SELECT count(*) FROM allocations a
                  JOIN payments p ON p.tenant_id = a.tenant_id AND p.id = a.payment_id
                  JOIN invoices i ON i.tenant_id = a.tenant_id AND i.id = a.invoice_id
                 WHERE (:all OR a.tenant_id = :tenant)
                   AND (p.invoice_source IS NULL OR p.invoice_source <> i.source OR p.invoice_ref <> i.external_ref
                        OR a.currency <> p.currency OR a.currency <> i.currency)""");

        CHECKS.put("invoice_counters_inconsistent", """
                SELECT count(*) FROM invoices i
                  LEFT JOIN (SELECT tenant_id, invoice_id, sum(amount_minor::numeric) AS total
                               FROM allocations GROUP BY tenant_id, invoice_id) s
                         ON s.tenant_id = i.tenant_id AND s.invoice_id = i.id
                 WHERE (:all OR i.tenant_id = :tenant)
                   AND (i.allocated_minor::numeric <> coalesce(s.total, 0)
                        OR coalesce(s.total, 0) > i.amount_minor::numeric
                        OR i.status <> CASE WHEN coalesce(s.total, 0) = 0 THEN 'OPEN'
                                            WHEN coalesce(s.total, 0) < i.amount_minor::numeric THEN 'PARTIALLY_PAID'
                                            ELSE 'PAID' END)""");

        CHECKS.put("payment_counters_inconsistent", """
                SELECT count(*) FROM payments p
                  LEFT JOIN (SELECT tenant_id, payment_id, sum(amount_minor::numeric) AS total
                               FROM allocations GROUP BY tenant_id, payment_id) s
                         ON s.tenant_id = p.tenant_id AND s.payment_id = p.id
                 WHERE (:all OR p.tenant_id = :tenant)
                   AND (p.amount_minor::numeric - p.unapplied_minor::numeric <> coalesce(s.total, 0)
                        OR coalesce(s.total, 0) > p.amount_minor::numeric
                        OR p.status <> CASE WHEN p.unapplied_minor = 0 THEN 'APPLIED'
                                            WHEN p.unapplied_minor < p.amount_minor THEN 'PARTIALLY_APPLIED'
                                            ELSE 'UNAPPLIED' END)""");

        // ---- 1D: reconciliation states and review items -----------------------------------------
        // Unevaluated payments have nothing applied; RECONCILED ones are fully applied to one invoice;
        // NEEDS_REVIEW ones carry the review item that explains why.
        CHECKS.put("reconciliation_states_inconsistent", """
                SELECT count(*) FROM payments p
                 WHERE (:all OR p.tenant_id = :tenant)
                   AND CASE p.reconciliation_state
                       WHEN 'PENDING_EVALUATION' THEN p.unapplied_minor <> p.amount_minor
                       WHEN 'AWAITING_INVOICE' THEN p.unapplied_minor <> p.amount_minor OR p.invoice_source IS NULL
                       WHEN 'RECONCILED' THEN p.unapplied_minor <> 0
                            OR (SELECT count(*) FROM allocations a
                                 WHERE a.tenant_id = p.tenant_id AND a.payment_id = p.id) <> 1
                       WHEN 'NEEDS_REVIEW' THEN NOT EXISTS (
                            SELECT 1 FROM reconciliation_exceptions x
                             WHERE x.tenant_id = p.tenant_id AND x.payment_id = p.id
                               AND x.reason_code = CASE WHEN p.invoice_ref IS NULL THEN 'MISSING_REFERENCE'
                                                        WHEN p.invoice_source IS NULL THEN 'UNQUALIFIED_REFERENCE'
                                                        ELSE 'OVERPAYMENT' END)
                       ELSE true END""");

        // Residual funds are never discarded: after evaluation, any unapplied balance is under review.
        CHECKS.put("residuals_without_review", """
                SELECT count(*) FROM payments p
                 WHERE (:all OR p.tenant_id = :tenant)
                   AND p.unapplied_minor > 0
                   AND EXISTS (SELECT 1 FROM allocations a WHERE a.tenant_id = p.tenant_id AND a.payment_id = p.id)
                   AND NOT EXISTS (SELECT 1 FROM reconciliation_exceptions x
                                    WHERE x.tenant_id = p.tenant_id AND x.payment_id = p.id
                                      AND x.reason_code = 'OVERPAYMENT' AND x.status = 'OPEN')""");

        // A review item must describe its payment: the reason matches the reference it has.
        CHECKS.put("review_items_inconsistent", """
                SELECT count(*) FROM reconciliation_exceptions x
                  JOIN payments p ON p.tenant_id = x.tenant_id AND p.id = x.payment_id
                 WHERE (:all OR x.tenant_id = :tenant)
                   AND CASE x.reason_code
                       WHEN 'MISSING_REFERENCE' THEN p.invoice_ref IS NOT NULL
                       WHEN 'UNQUALIFIED_REFERENCE' THEN p.invoice_ref IS NULL OR p.invoice_source IS NOT NULL
                       WHEN 'OVERPAYMENT' THEN p.invoice_source IS NULL
                            OR NOT EXISTS (SELECT 1 FROM invoices i
                                            WHERE i.tenant_id = p.tenant_id AND i.source = p.invoice_source
                                              AND i.external_ref = p.invoice_ref)
                            OR (x.status = 'OPEN' AND p.unapplied_minor = 0)
                       ELSE false END""");

        // ---- 1D: tenant balances from journals vs. business records (numeric, overflow-safe) -----
        CHECKS.put("accounts_receivable_balance_off", balanceCheck("ACCOUNTS_RECEIVABLE", DEBIT_NORMAL,
                "(SELECT coalesce(sum(i.amount_minor::numeric), 0) FROM invoices i WHERE i.tenant_id = t.id)"
                        + " - (SELECT coalesce(sum(a.amount_minor::numeric), 0) FROM allocations a WHERE a.tenant_id = t.id)"));
        CHECKS.put("unapplied_receipts_balance_off", balanceCheck("UNAPPLIED_RECEIPTS", CREDIT_NORMAL,
                "(SELECT coalesce(sum(p.unapplied_minor::numeric), 0) FROM payments p WHERE p.tenant_id = t.id)"));
        CHECKS.put("cash_balance_off", balanceCheck("CASH", DEBIT_NORMAL,
                "(SELECT coalesce(sum(p.amount_minor::numeric), 0) FROM payments p WHERE p.tenant_id = t.id)"));
        CHECKS.put("revenue_balance_off", balanceCheck("REVENUE", CREDIT_NORMAL,
                "(SELECT coalesce(sum(i.amount_minor::numeric), 0) FROM invoices i WHERE i.tenant_id = t.id)"));
    }

    /** Tenants whose journal balance on {@code account} differs from the expected business total. */
    private static String balanceCheck(String account, String signedLine, String expected) {
        return """
                SELECT count(*) FROM tenants t
                 WHERE (:all OR t.id = :tenant)
                   AND (SELECT coalesce(sum(%s), 0) FROM journal_lines l
                         WHERE l.tenant_id = t.id AND l.account_code = '%s') <> %s"""
                .formatted(signedLine, account, expected);
    }

    private final JdbcClient jdbc;

    public BusinessPostingAudit(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /** Audits every tenant. */
    public LedgerAudit.Report run() {
        return run(true, "");
    }

    /** Audits one tenant only. */
    public LedgerAudit.Report run(TenantId tenant) {
        return run(false, tenant.value());
    }

    /** Names of all checks, in report order. */
    public static Set<String> checkNames() {
        return Collections.unmodifiableSet(CHECKS.keySet());
    }

    private LedgerAudit.Report run(boolean all, String tenant) {
        Map<String, Long> results = new LinkedHashMap<>();
        CHECKS.forEach((name, sql) -> results.put(name,
                jdbc.sql(sql).param("all", all).param("tenant", tenant).query(Long.class).single()));
        return new LedgerAudit.Report(Map.copyOf(results));
    }

    // ---- canonical form v1 in SQL (second implementation of PaymentCanonicalForm) ------------

    /** {@code ~} for null, else {@code <UTF-8 byte length>:<value>}. */
    private static String field(String name, String expr) {
        return "'" + name + "=' || (CASE WHEN (" + expr + ") IS NULL THEN '~' ELSE octet_length(convert_to(("
                + expr + "), 'UTF8'))::text || ':' || (" + expr + ") END) || " + NL;
    }

    private static String timestamp(String expr) {
        return "to_char((" + expr + ") AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')";
    }

    private static String businessFields(String a) {
        return field("tenant_id", a + ".tenant_id")
                + " || " + field("source", a + ".source")
                + " || " + field("payment_ref", a + ".payment_ref")
                + " || " + field("invoice_source", a + ".invoice_source")
                + " || " + field("invoice_ref", a + ".invoice_ref")
                + " || " + field("amount_minor", a + ".amount_minor::text")
                + " || " + field("currency", a + ".currency")
                + " || " + field("occurred_at", timestamp(a + ".occurred_at"));
    }

    static String businessHashV1(String a) {
        return "sha256(convert_to('ledgerflow.payment' || " + NL + " || 'v=1' || " + NL + " || "
                + businessFields(a) + ", 'UTF8'))";
    }

    /** Second implementation of {@code InvoiceCanonicalForm} v1. */
    static String invoiceHashV1(String a) {
        return "sha256(convert_to('ledgerflow.invoice' || " + NL + " || 'v=1' || " + NL
                + " || " + field("tenant_id", a + ".tenant_id")
                + " || " + field("source", a + ".source")
                + " || " + field("external_ref", a + ".external_ref")
                + " || " + field("amount_minor", a + ".amount_minor::text")
                + " || " + field("currency", a + ".currency")
                + " || " + field("issued_at", timestamp(a + ".issued_at"))
                + " || " + field("due_at", timestamp(a + ".due_at"))
                + ", 'UTF8'))";
    }

    static String eventHashV1(String a) {
        return "sha256(convert_to('ledgerflow.payment-event' || " + NL + " || 'v=1' || " + NL
                + " || " + field("type", "'payment.received'::text")
                + " || " + field("schema_version", a + ".schema_version::text")
                + " || " + field("tenant_id", a + ".tenant_id")
                + " || " + field("source", a + ".source")
                + " || " + field("event_id", a + ".event_id")
                + " || " + field("payment_ref", a + ".payment_ref")
                + " || " + field("invoice_source", a + ".invoice_source")
                + " || " + field("invoice_ref", a + ".invoice_ref")
                + " || " + field("amount_minor", a + ".amount_minor::text")
                + " || " + field("currency", a + ".currency")
                + " || " + field("occurred_at", timestamp(a + ".occurred_at"))
                + ", 'UTF8'))";
    }
}
