package dev.ledgerflow.api;

import dev.ledgerflow.domain.common.TenantId;
import java.io.BufferedReader;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Final financial validation of one tenant, written for 1G as a third, independent opinion next to
 * {@code LedgerAudit} and {@code BusinessPostingAudit}.
 *
 * <p>What is different here: the expected side never comes from the database or from LedgerFlow. It
 * is an {@link Expected} built from LedgerSim's ground truth and from its per-delivery expectations,
 * so a ledger that is internally consistent but wrong (a missing event, a lost effect, a total that
 * is off by one) is still caught. Everything is recomputed from raw rows over {@code numeric}, joins
 * between tenant-scoped tables go through ids only (never through the composite foreign keys that
 * would hide a cross-tenant link), and the checks do not call any application code.
 *
 * <p>Two modes. {@link #validateInFlight} holds at every committed instant and may run under load; it
 * compares the ledger with the business records persisted right now. {@link #validateFinal} adds every
 * figure of the dataset and needs a drained workload (all responses received, all post-commit reconciliation
 * finished, nothing writing). See docs/testing.md. Run inside one repeatable-read transaction so every query sees the same snapshot.
 */
final class FinancialValidation {

    /** What the dataset says must be in the ledger. Amounts are exact; none can overflow. */
    record Expected(long invoices, long payments, long allocations, long ingestProcessed, long ingestDuplicate,
                    long ingestConflict, BigInteger invoiced, BigInteger allocated, BigInteger received,
                    BigInteger applied, BigInteger unapplied, Map<String, Long> paymentStates) {
    }

    /**
     * The expectation of every tenant of a LedgerSim dataset. Totals and states come from truth.json (the
     * oracle); the stored-delivery counts are derived separately, by counting in expected.jsonl which deliveries
     * were new (not replays) and what each stored, and then cross-checked against the oracle's own totals.
     */
    static Map<String, Expected> fromDataset(Path dataset, JsonNode truth, JsonMapper json) throws IOException {
        Map<String, long[]> stored = new LinkedHashMap<>();       // tenant -> processed, duplicate, conflict
        try (BufferedReader events = Files.newBufferedReader(dataset.resolve("events.jsonl"));
             BufferedReader expected = Files.newBufferedReader(dataset.resolve("expected.jsonl"))) {
            String eventLine;
            while ((eventLine = events.readLine()) != null) {
                JsonNode ev = json.readTree(eventLine);
                JsonNode x = json.readTree(expected.readLine());
                if (ev.get("seq").asLong() != x.get("seq").asLong()) {
                    throw new IllegalStateException("events and expectations are misaligned at " + ev.get("seq"));
                }
                long[] c = stored.computeIfAbsent(ev.get("tenant").asString(), k -> new long[3]);
                boolean replayed = x.has("replayed") && x.get("replayed").asBoolean();
                if (x.get("status").asInt() == 202 && !replayed) {
                    c["ACCEPTED".equals(x.get("outcome").asString()) ? 0 : 1]++;
                } else if (x.get("status").asInt() == 409 && "PAYMENT_CONFLICT".equals(x.path("code").asString()) && !replayed) {
                    c[2]++;
                }
            }
        }
        Map<String, Expected> out = new LinkedHashMap<>();
        for (Map.Entry<String, JsonNode> tenant : truth.get("tenants").properties()) {
            JsonNode d = tenant.getValue().get("dashboard");
            JsonNode u = tenant.getValue().get("unique_business");
            long[] c = stored.getOrDefault(tenant.getKey(), new long[3]);
            BigInteger received = new BigInteger(d.get("payments").get("received_minor").asString());
            BigInteger unapplied = new BigInteger(d.get("payments").get("unapplied_minor").asString());
            Map<String, Long> states = new LinkedHashMap<>();
            for (Map.Entry<String, JsonNode> s : d.get("payments").get("by_reconciliation_state").properties()) {
                states.put(s.getKey(), s.getValue().asLong());
            }
            JsonNode byStatus = d.get("payment_events").get("by_status");
            if (byStatus.path("PROCESSED").asLong() != c[0] || byStatus.path("DUPLICATE_PAYMENT").asLong() != c[1]
                    || byStatus.path("CONFLICT").asLong() != c[2]) {
                throw new IllegalStateException("the oracle's stored-delivery counts disagree with the per-delivery "
                        + "expectations for " + tenant.getKey());
            }
            out.put(tenant.getKey(), new Expected(u.get("invoices").asLong(), u.get("payments").asLong(),
                    d.get("allocations").get("count").asLong(), c[0], c[1], c[2],
                    new BigInteger(d.get("invoices").get("amount_minor").asString()),
                    new BigInteger(d.get("invoices").get("allocated_minor").asString()), received,
                    new BigInteger(d.get("payments").get("applied_minor").asString()), unapplied, states));
        }
        return out;
    }

    /**
     * Stage 2C.1: each invoice's allocated amount once asynchronous processing has drained, computed here from the
     * dataset's raw deliveries (not from the oracle, not from the database): min(invoice amount, sum of the new
     * accepted payments that name it with a qualified reference). Reconciliation applies min(payment, outstanding)
     * to each payment in turn, so this holds whatever order the worker and the sweeper chose. Keyed by tenant, then
     * {@code source/external_ref}.
     */
    static Map<String, Map<String, BigInteger>> expectedAllocatedByInvoice(Path dataset, JsonMapper json)
            throws IOException {
        Map<String, Map<String, BigInteger>> amounts = new LinkedHashMap<>();
        Map<String, Map<String, BigInteger>> paid = new LinkedHashMap<>();
        try (BufferedReader events = Files.newBufferedReader(dataset.resolve("events.jsonl"));
             BufferedReader expected = Files.newBufferedReader(dataset.resolve("expected.jsonl"))) {
            String eventLine;
            while ((eventLine = events.readLine()) != null) {
                JsonNode ev = json.readTree(eventLine);
                JsonNode x = json.readTree(expected.readLine());
                if (ev.get("seq").asLong() != x.get("seq").asLong()) {
                    throw new IllegalStateException("events and expectations are misaligned at " + ev.get("seq"));
                }
                String tenant = ev.get("tenant").asString();
                JsonNode body = ev.get("body");
                BigInteger amount = new BigInteger(body.get("amount_minor").asString());
                if ("invoice".equals(ev.get("op").asString())) {
                    if (x.get("status").asInt() == 201) {
                        String key = body.get("source").asString() + "/" + body.get("external_ref").asString();
                        if (amounts.computeIfAbsent(tenant, k -> new LinkedHashMap<>()).put(key, amount) != null) {
                            throw new IllegalStateException("invoice created twice in the expectations: " + key);
                        }
                    }
                } else if (x.get("status").asInt() == 202 && "ACCEPTED".equals(x.get("outcome").asString())
                        && !x.get("replayed").asBoolean() && body.hasNonNull("invoice_source")
                        && body.hasNonNull("invoice_ref")) {
                    String key = body.get("invoice_source").asString() + "/" + body.get("invoice_ref").asString();
                    paid.computeIfAbsent(tenant, k -> new LinkedHashMap<>()).merge(key, amount, BigInteger::add);
                }
            }
        }
        Map<String, Map<String, BigInteger>> out = new LinkedHashMap<>();
        amounts.forEach((tenant, invoices) -> {
            Map<String, BigInteger> named = paid.getOrDefault(tenant, Map.of());
            Map<String, BigInteger> m = new LinkedHashMap<>();
            invoices.forEach((key, amount) -> m.put(key, amount.min(named.getOrDefault(key, BigInteger.ZERO))));
            out.put(tenant, m);
        });
        return out;
    }

    private final JdbcClient jdbc;

    FinancialValidation(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * In-flight validation: what must hold at every committed instant, with no dataset and no drained workload.
     * The ledger is compared with the <em>currently persisted</em> business records, never with final totals,
     * counts or state distributions, so a workload that is merely incomplete passes. Real integrity defects
     * (drift, over-allocation, a journal without its record, an unbalanced ledger, a cross-tenant link, an
     * unexplained state) are still reported. An AWAITING_INVOICE payment whose invoice has just committed is
     * legitimate here: its recovery (the wake-up) is a later transaction.
     */
    List<String> validateInFlight(TenantId tenant) {
        List<String> found = new ArrayList<>();
        structural(found, tenant.value(), false);
        return found;
    }

    /**
     * Final validation of a drained workload: everything in {@link #validateInFlight} (with awaiting payments
     * required to still lack their invoice), plus every figure of the dataset. Only valid once all responses have
     * arrived, all post-commit reconciliation and wake-ups have finished, and nothing else writes to the tenant.
     */
    List<String> validateFinal(TenantId tenant, Expected e) {
        List<String> found = new ArrayList<>();
        String t = tenant.value();
        structural(found, t, true);

        // ---- every accepted event is accounted for; no missing or duplicate financial effect ----
        equal(found, "invoices", e.invoices(), count("SELECT count(*) FROM invoices WHERE tenant_id = :t", t));
        equal(found, "payments (one per accepted new payment)", e.payments(),
                count("SELECT count(*) FROM payments WHERE tenant_id = :t", t));
        equal(found, "allocations", e.allocations(), count("SELECT count(*) FROM allocations WHERE tenant_id = :t", t));
        Map<String, Long> ingest = ingestByStatus(t);
        equal(found, "stored deliveries PROCESSED", e.ingestProcessed(), ingest.getOrDefault("PROCESSED", 0L));
        equal(found, "stored deliveries DUPLICATE_PAYMENT", e.ingestDuplicate(), ingest.getOrDefault("DUPLICATE_PAYMENT", 0L));
        equal(found, "stored deliveries CONFLICT", e.ingestConflict(), ingest.getOrDefault("CONFLICT", 0L));
        equal(found, "deliveries neither resolved nor rejected", 0, ingest.entrySet().stream()
                .filter(x -> !List.of("PROCESSED", "DUPLICATE_PAYMENT", "CONFLICT").contains(x.getKey()))
                .mapToLong(Map.Entry::getValue).sum());
        Map<String, Long> kinds = kinds(t);
        equal(found, "INVOICE_ISSUED journals", e.invoices(), kinds.getOrDefault("INVOICE_ISSUED", 0L));
        equal(found, "PAYMENT_RECEIVED journals", e.payments(), kinds.getOrDefault("PAYMENT_RECEIVED", 0L));
        equal(found, "ALLOCATION journals", e.allocations(), kinds.getOrDefault("ALLOCATION", 0L));

        // ---- aggregate figures against the dataset's own totals, exact ----
        equal(found, "sum of invoice amounts", e.invoiced(), sum("SELECT sum(amount_minor) FROM invoices WHERE tenant_id = :t", t));
        equal(found, "sum of invoice allocated counters", e.allocated(),
                sum("SELECT sum(allocated_minor) FROM invoices WHERE tenant_id = :t", t));
        equal(found, "sum of allocation rows", e.allocated(), sum("SELECT sum(amount_minor) FROM allocations WHERE tenant_id = :t", t));
        equal(found, "sum of payment amounts", e.received(), sum("SELECT sum(amount_minor) FROM payments WHERE tenant_id = :t", t));
        equal(found, "sum of payment unapplied counters", e.unapplied(),
                sum("SELECT sum(unapplied_minor) FROM payments WHERE tenant_id = :t", t));
        equal(found, "sum of payment applied amounts", e.applied(),
                sum("SELECT sum(amount_minor - unapplied_minor) FROM payments WHERE tenant_id = :t", t));
        equal(found, "CASH balance = received", e.received(), balance(t, "CASH", true));
        equal(found, "REVENUE balance = invoiced", e.invoiced(), balance(t, "REVENUE", false));
        equal(found, "ACCOUNTS_RECEIVABLE balance = invoiced - allocated", e.invoiced().subtract(e.allocated()),
                balance(t, "ACCOUNTS_RECEIVABLE", true));
        equal(found, "UNAPPLIED_RECEIPTS balance = received - allocated", e.received().subtract(e.allocated()),
                balance(t, "UNAPPLIED_RECEIPTS", false));

        // ---- the distribution of payment states ----
        Map<String, Long> states = states(t);
        for (String state : List.of("RECONCILED", "AWAITING_INVOICE", "NEEDS_REVIEW")) {
            equal(found, "payments in state " + state, e.paymentStates().getOrDefault(state, 0L), states.getOrDefault(state, 0L));
        }
        // A payment is evaluated by a transaction after the one that stores it, so only a drained workload has none.
        equal(found, "payments still PENDING_EVALUATION", 0, states.getOrDefault("PENDING_EVALUATION", 0L));
        return found;
    }

    /**
     * Stage 2C.1: final validation of a drained workload processed <em>asynchronously</em>. Everything in
     * {@link #validateFinal} that does not depend on the order in which payments were reconciled is compared
     * exactly: every row count and total of the dataset, every account balance, the stored deliveries, each
     * invoice's allocated amount ({@code allocatedByInvoice}, from {@link #expectedAllocatedByInvoice}), the
     * AWAITING_INVOICE count, and no PENDING_EVALUATION. What legitimately depends on the order (which payment of an
     * over-paid invoice carries the residual) is compared by its exact sum (RECONCILED + NEEDS_REVIEW) and by
     * properties every order satisfies: at most one allocation per payment, allocations between the number of paid
     * invoices and the number of settled payments, no residual left on a payment whose invoice still has an
     * outstanding balance, and an open OVERPAYMENT item for every payment that kept a residual against an invoice.
     */
    List<String> validateFinalOrderIndependent(TenantId tenant, Expected e, Map<String, BigInteger> allocatedByInvoice) {
        List<String> found = new ArrayList<>();
        String t = tenant.value();
        structural(found, t, true);

        equal(found, "invoices", e.invoices(), count("SELECT count(*) FROM invoices WHERE tenant_id = :t", t));
        equal(found, "payments (one per accepted new payment)", e.payments(),
                count("SELECT count(*) FROM payments WHERE tenant_id = :t", t));
        Map<String, Long> ingest = ingestByStatus(t);
        equal(found, "stored deliveries PROCESSED", e.ingestProcessed(), ingest.getOrDefault("PROCESSED", 0L));
        equal(found, "stored deliveries DUPLICATE_PAYMENT", e.ingestDuplicate(), ingest.getOrDefault("DUPLICATE_PAYMENT", 0L));
        equal(found, "stored deliveries CONFLICT", e.ingestConflict(), ingest.getOrDefault("CONFLICT", 0L));
        equal(found, "deliveries neither resolved nor rejected", 0, ingest.entrySet().stream()
                .filter(x -> !List.of("PROCESSED", "DUPLICATE_PAYMENT", "CONFLICT").contains(x.getKey()))
                .mapToLong(Map.Entry::getValue).sum());
        Map<String, Long> kinds = kinds(t);
        equal(found, "INVOICE_ISSUED journals", e.invoices(), kinds.getOrDefault("INVOICE_ISSUED", 0L));
        equal(found, "PAYMENT_RECEIVED journals", e.payments(), kinds.getOrDefault("PAYMENT_RECEIVED", 0L));

        equal(found, "sum of invoice amounts", e.invoiced(), sum("SELECT sum(amount_minor) FROM invoices WHERE tenant_id = :t", t));
        equal(found, "sum of invoice allocated counters", e.allocated(),
                sum("SELECT sum(allocated_minor) FROM invoices WHERE tenant_id = :t", t));
        equal(found, "sum of allocation rows", e.allocated(), sum("SELECT sum(amount_minor) FROM allocations WHERE tenant_id = :t", t));
        equal(found, "sum of payment amounts", e.received(), sum("SELECT sum(amount_minor) FROM payments WHERE tenant_id = :t", t));
        equal(found, "sum of payment unapplied counters", e.unapplied(),
                sum("SELECT sum(unapplied_minor) FROM payments WHERE tenant_id = :t", t));
        equal(found, "sum of payment applied amounts", e.applied(),
                sum("SELECT sum(amount_minor - unapplied_minor) FROM payments WHERE tenant_id = :t", t));
        equal(found, "CASH balance = received", e.received(), balance(t, "CASH", true));
        equal(found, "REVENUE balance = invoiced", e.invoiced(), balance(t, "REVENUE", false));
        equal(found, "ACCOUNTS_RECEIVABLE balance = invoiced - allocated", e.invoiced().subtract(e.allocated()),
                balance(t, "ACCOUNTS_RECEIVABLE", true));
        equal(found, "UNAPPLIED_RECEIPTS balance = received - allocated", e.received().subtract(e.allocated()),
                balance(t, "UNAPPLIED_RECEIPTS", false));

        // ---- each invoice: allocated = min(amount, sum of the payments naming it), from the raw deliveries ----
        BigInteger expectedTotal = allocatedByInvoice.values().stream().reduce(BigInteger.ZERO, BigInteger::add);
        equal(found, "per-invoice expectation adds up to the oracle's allocated total", e.allocated(), expectedTotal);
        Map<String, BigInteger> actual = new LinkedHashMap<>();
        jdbc.sql("SELECT source || '/' || external_ref, allocated_minor FROM invoices WHERE tenant_id = :t").param("t", t)
                .query((rs, i) -> actual.put(rs.getString(1), BigInteger.valueOf(rs.getLong(2)))).list();
        equal(found, "invoices with an expectation", allocatedByInvoice.keySet().stream().sorted().toList(),
                actual.keySet().stream().sorted().toList());
        long wrong = allocatedByInvoice.entrySet().stream()
                .filter(x -> !x.getValue().equals(actual.get(x.getKey()))).count();
        equal(found, "invoices whose allocated amount is not min(amount, payments naming it)", 0, wrong);
        long withAllocation = allocatedByInvoice.values().stream().filter(v -> v.signum() > 0).count();

        // ---- states: the order-independent parts exactly, the rest by exact sums and bounds ----
        Map<String, Long> states = states(t);
        equal(found, "payments still PENDING_EVALUATION", 0, states.getOrDefault("PENDING_EVALUATION", 0L));
        equal(found, "payments AWAITING_INVOICE", e.paymentStates().getOrDefault("AWAITING_INVOICE", 0L),
                states.getOrDefault("AWAITING_INVOICE", 0L));
        long settled = e.paymentStates().getOrDefault("RECONCILED", 0L) + e.paymentStates().getOrDefault("NEEDS_REVIEW", 0L);
        equal(found, "payments RECONCILED + NEEDS_REVIEW", settled,
                states.getOrDefault("RECONCILED", 0L) + states.getOrDefault("NEEDS_REVIEW", 0L));
        long allocations = count("SELECT count(*) FROM allocations WHERE tenant_id = :t", t);
        if (allocations < withAllocation || allocations > settled) {
            found.add("allocations: expected between " + withAllocation + " (invoices with an allocation) and " + settled
                    + " (settled payments), actual " + allocations);
        }
        equal(found, "payments with more than one allocation", 0, count("""
                SELECT count(*) FROM (SELECT payment_id FROM allocations WHERE tenant_id = :t
                                       GROUP BY payment_id HAVING count(*) > 1) d""", t));
        equal(found, "allocations whose payment names another invoice", 0, count("""
                SELECT count(*) FROM allocations a JOIN payments p ON p.id = a.payment_id JOIN invoices i ON i.id = a.invoice_id
                 WHERE a.tenant_id = :t AND (p.invoice_source IS DISTINCT FROM i.source
                                             OR p.invoice_ref IS DISTINCT FROM i.external_ref)""", t));
        equal(found, "payments with a residual while the invoice they name is still outstanding", 0, count("""
                SELECT count(*) FROM payments p JOIN invoices i ON i.tenant_id = p.tenant_id
                       AND i.source = p.invoice_source AND i.external_ref = p.invoice_ref
                 WHERE p.tenant_id = :t AND p.unapplied_minor > 0 AND i.allocated_minor < i.amount_minor""", t));
        equal(found, "payments with a residual against an existing invoice and no open OVERPAYMENT item", 0, count("""
                SELECT count(*) FROM payments p JOIN invoices i ON i.tenant_id = p.tenant_id
                       AND i.source = p.invoice_source AND i.external_ref = p.invoice_ref
                 WHERE p.tenant_id = :t AND p.unapplied_minor > 0
                   AND (p.reconciliation_state <> 'NEEDS_REVIEW'
                        OR NOT EXISTS (SELECT 1 FROM reconciliation_exceptions x WHERE x.tenant_id = p.tenant_id
                                        AND x.payment_id = p.id AND x.reason_code = 'OVERPAYMENT' AND x.status = 'OPEN'))""", t));
        return found;
    }

    /** The checks shared by both modes. {@code drained} only tightens the AWAITING_INVOICE explanation. */
    private void structural(List<String> found, String t, boolean drained) {
        // ---- journals match the persisted business records; no duplicate effect ----
        Map<String, Long> kinds = kinds(t);
        equal(found, "INVOICE_ISSUED journals = invoices", count("SELECT count(*) FROM invoices WHERE tenant_id = :t", t),
                kinds.getOrDefault("INVOICE_ISSUED", 0L));
        equal(found, "PAYMENT_RECEIVED journals = payments", count("SELECT count(*) FROM payments WHERE tenant_id = :t", t),
                kinds.getOrDefault("PAYMENT_RECEIVED", 0L));
        equal(found, "ALLOCATION journals = allocations", count("SELECT count(*) FROM allocations WHERE tenant_id = :t", t),
                kinds.getOrDefault("ALLOCATION", 0L));
        equal(found, "journals of any other kind", 0, kinds.entrySet().stream()
                .filter(x -> !List.of("INVOICE_ISSUED", "PAYMENT_RECEIVED", "ALLOCATION").contains(x.getKey()))
                .mapToLong(Map.Entry::getValue).sum());
        equal(found, "accepted (PROCESSED) deliveries = payments", count("SELECT count(*) FROM payments WHERE tenant_id = :t", t),
                ingestByStatus(t).getOrDefault("PROCESSED", 0L));
        equal(found, "operation keys used by more than one journal", 0, count("""
                SELECT count(*) FROM (SELECT operation_key FROM journal_transactions WHERE tenant_id = :t
                                       GROUP BY operation_key HAVING count(*) > 1) d""", t));
        equal(found, "ALLOCATION journals without an allocation row of the same tenant", 0, count("""
                SELECT count(*) FROM journal_transactions j
                 WHERE j.tenant_id = :t AND j.kind = 'ALLOCATION'
                   AND NOT EXISTS (SELECT 1 FROM allocations a WHERE a.tenant_id = j.tenant_id
                                    AND j.operation_key = a.operation_key)""", t));

        // ---- account balances against the persisted records (not against any dataset) ----
        BigInteger invoiced = sum("SELECT sum(amount_minor) FROM invoices WHERE tenant_id = :t", t);
        BigInteger received = sum("SELECT sum(amount_minor) FROM payments WHERE tenant_id = :t", t);
        BigInteger allocated = sum("SELECT sum(amount_minor) FROM allocations WHERE tenant_id = :t", t);
        equal(found, "CASH balance = sum of payments", received, balance(t, "CASH", true));
        equal(found, "REVENUE balance = sum of invoices", invoiced, balance(t, "REVENUE", false));
        equal(found, "ACCOUNTS_RECEIVABLE balance = invoices - allocations", invoiced.subtract(allocated),
                balance(t, "ACCOUNTS_RECEIVABLE", true));
        equal(found, "UNAPPLIED_RECEIPTS balance = payments - allocations", received.subtract(allocated),
                balance(t, "UNAPPLIED_RECEIPTS", false));
        equal(found, "UNAPPLIED_RECEIPTS balance = sum of payment unapplied counters",
                sum("SELECT sum(unapplied_minor) FROM payments WHERE tenant_id = :t", t), balance(t, "UNAPPLIED_RECEIPTS", false));
        equal(found, "sum of invoice allocated counters = sum of allocation rows",
                sum("SELECT sum(allocated_minor) FROM invoices WHERE tenant_id = :t", t), allocated);
        equal(found, "trial balance (debits - credits)", BigInteger.ZERO, sum("""
                SELECT sum(debit_minor::numeric - credit_minor::numeric) FROM journal_lines WHERE tenant_id = :t""", t));

        // ---- no over-allocation, no counter drift (recomputed from the allocation rows) ----
        equal(found, "invoices allocated beyond their amount or below zero", 0, count("""
                SELECT count(*) FROM invoices WHERE tenant_id = :t AND (allocated_minor < 0 OR allocated_minor > amount_minor)""", t));
        equal(found, "payments with unapplied outside 0..amount", 0, count("""
                SELECT count(*) FROM payments WHERE tenant_id = :t AND (unapplied_minor < 0 OR unapplied_minor > amount_minor)""", t));
        equal(found, "invoices whose counter differs from their allocation rows", 0, count("""
                SELECT count(*) FROM invoices i
                 WHERE i.tenant_id = :t
                   AND i.allocated_minor::numeric <> COALESCE((SELECT sum(a.amount_minor::numeric) FROM allocations a
                                                                WHERE a.invoice_id = i.id), 0)""", t));
        equal(found, "payments whose applied amount differs from their allocation rows", 0, count("""
                SELECT count(*) FROM payments p
                 WHERE p.tenant_id = :t
                   AND (p.amount_minor - p.unapplied_minor)::numeric <> COALESCE((SELECT sum(a.amount_minor::numeric)
                                                                                    FROM allocations a WHERE a.payment_id = p.id), 0)""", t));

        // ---- tenant isolation, joined by id only so that no foreign key can hide a leak ----
        equal(found, "allocations of this tenant linked to another tenant's invoice or payment", 0, count("""
                SELECT count(*) FROM allocations a
                  JOIN invoices i ON i.id = a.invoice_id
                  JOIN payments p ON p.id = a.payment_id
                 WHERE a.tenant_id = :t AND (i.tenant_id <> a.tenant_id OR p.tenant_id <> a.tenant_id)""", t));
        equal(found, "allocations of other tenants linked to this tenant's invoice or payment", 0, count("""
                SELECT count(*) FROM allocations a
                  JOIN invoices i ON i.id = a.invoice_id
                  JOIN payments p ON p.id = a.payment_id
                 WHERE a.tenant_id <> :t AND (i.tenant_id = :t OR p.tenant_id = :t)""", t));
        equal(found, "journal lines whose tenant differs from their journal", 0, count("""
                SELECT count(*) FROM journal_lines l JOIN journal_transactions j ON j.id = l.journal_id
                 WHERE (l.tenant_id = :t OR j.tenant_id = :t) AND l.tenant_id <> j.tenant_id""", t));

        // ---- payment states: every one explainable (PENDING_EVALUATION is explainable in flight) ----
        equal(found, "payments RECONCILED without being fully applied", 0, count("""
                SELECT count(*) FROM payments p WHERE p.tenant_id = :t AND p.reconciliation_state = 'RECONCILED'
                   AND (p.unapplied_minor <> 0 OR NOT EXISTS (SELECT 1 FROM allocations a WHERE a.payment_id = p.id))""", t));
        equal(found, "payments AWAITING_INVOICE with no reference, a partial amount or an allocation", 0, count("""
                SELECT count(*) FROM payments p WHERE p.tenant_id = :t AND p.reconciliation_state = 'AWAITING_INVOICE'
                   AND (p.invoice_source IS NULL OR p.invoice_ref IS NULL OR p.unapplied_minor <> p.amount_minor
                        OR EXISTS (SELECT 1 FROM allocations a WHERE a.payment_id = p.id))""", t));
        equal(found, "payments NEEDS_REVIEW without an open review item", 0, count("""
                SELECT count(*) FROM payments p WHERE p.tenant_id = :t AND p.reconciliation_state = 'NEEDS_REVIEW'
                   AND NOT EXISTS (SELECT 1 FROM reconciliation_exceptions x
                                    WHERE x.tenant_id = p.tenant_id AND x.payment_id = p.id AND x.status = 'OPEN')""", t));
        if (drained) {
            // With nothing in flight the wake-up has run: an awaited invoice that exists would have been matched.
            equal(found, "payments AWAITING_INVOICE whose invoice exists", 0, count("""
                    SELECT count(*) FROM payments p WHERE p.tenant_id = :t AND p.reconciliation_state = 'AWAITING_INVOICE'
                       AND EXISTS (SELECT 1 FROM invoices i WHERE i.tenant_id = p.tenant_id
                                    AND i.source = p.invoice_source AND i.external_ref = p.invoice_ref)""", t));
        }
    }

    private Map<String, Long> ingestByStatus(String t) {
        Map<String, Long> m = new LinkedHashMap<>();
        jdbc.sql("SELECT status, count(*) AS n FROM payment_ingest WHERE tenant_id = :t GROUP BY status")
                .param("t", t).query((rs, i) -> m.put(rs.getString(1), rs.getLong(2))).list();
        return m;
    }

    private Map<String, Long> kinds(String t) {
        Map<String, Long> m = new LinkedHashMap<>();
        jdbc.sql("SELECT kind, count(*) FROM journal_transactions WHERE tenant_id = :t GROUP BY kind").param("t", t)
                .query((rs, i) -> m.put(rs.getString(1), rs.getLong(2))).list();
        return m;
    }

    private Map<String, Long> states(String t) {
        Map<String, Long> m = new LinkedHashMap<>();
        jdbc.sql("SELECT reconciliation_state, count(*) FROM payments WHERE tenant_id = :t GROUP BY 1").param("t", t)
                .query((rs, i) -> m.put(rs.getString(1), rs.getLong(2))).list();
        return m;
    }

    /** Totals that replaying must never change: per-account balances and row counts of the tenants. */
    List<String> snapshot(List<TenantId> tenants) {
        List<String> out = new ArrayList<>();
        for (TenantId tenant : tenants) {
            String t = tenant.value();
            StringBuilder s = new StringBuilder(t);
            for (String table : List.of("invoices", "payments", "payment_ingest", "payment_ingest_conflicts",
                    "allocations", "journal_transactions", "journal_lines", "reconciliation_exceptions")) {
                s.append(' ').append(table).append('=').append(count("SELECT count(*) FROM " + table + " WHERE tenant_id = :t", t));
            }
            for (String account : List.of("CASH", "ACCOUNTS_RECEIVABLE", "REVENUE", "UNAPPLIED_RECEIPTS")) {
                s.append(' ').append(account).append("=D").append(sum("""
                        SELECT sum(debit_minor::numeric) FROM journal_lines WHERE tenant_id = :t AND account_code = '%s'"""
                        .formatted(account), t)).append("/C").append(sum("""
                        SELECT sum(credit_minor::numeric) FROM journal_lines WHERE tenant_id = :t AND account_code = '%s'"""
                        .formatted(account), t));
            }
            s.append(" invoice_counters=").append(sum("SELECT sum(allocated_minor) FROM invoices WHERE tenant_id = :t", t))
                    .append(" payment_unapplied=").append(sum("SELECT sum(unapplied_minor) FROM payments WHERE tenant_id = :t", t));
            out.add(s.toString());
        }
        return out;
    }

    private BigInteger balance(String t, String account, boolean debitNormal) {
        String signed = debitNormal ? "debit_minor::numeric - credit_minor::numeric" : "credit_minor::numeric - debit_minor::numeric";
        return sum("SELECT sum(" + signed + ") FROM journal_lines WHERE tenant_id = :t AND account_code = '" + account + "'", t);
    }

    private long count(String sql, String tenant) {
        return jdbc.sql(sql).param("t", tenant).query(Long.class).single();
    }

    /** Exact sum over numeric; an empty set sums to zero. */
    private BigInteger sum(String sql, String tenant) {
        BigDecimal v = jdbc.sql(sql).param("t", tenant).query(BigDecimal.class).optional().orElse(BigDecimal.ZERO);
        return v.toBigIntegerExact();
    }

    private static void equal(List<String> found, String what, Object expected, Object actual) {
        if (!String.valueOf(expected).equals(String.valueOf(actual))) {
            found.add(what + ": expected " + expected + ", actual " + actual);
        }
    }
}
