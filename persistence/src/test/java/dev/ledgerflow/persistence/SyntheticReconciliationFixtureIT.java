package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.persistence.ReconciliationFaults.Point;
import java.math.BigInteger;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * A large, deterministic synthetic workload (seeded, synthetic data only) delivered out of order,
 * with redeliveries, duplicates under new event ids, and crashes both between ingestion and
 * matching and between invoice creation and wake-up. After one bounded recovery sweep, the
 * result is checked three ways:
 * <ol>
 *   <li>the independent SQL audit over the whole database must be clean;</li>
 *   <li>the database must agree with a model computed in Java from the generated plan alone.
 *       It is order-independent: an issued invoice's allocated total is min(amount, sum of the
 *       payments naming it), whatever the arrival order;</li>
 *   <li>a second sequential run gives exactly the same per-payment results (determinism), and a
 *       concurrent run gives the same order-independent results.</li>
 * </ol>
 */
class SyntheticReconciliationFixtureIT extends PostgresTestSupport {

    private static final long SEED = 0x1D_2026_12_19L;
    private static final int TENANTS = 3;
    private static final int INVOICES_PER_TENANT = 100;
    private static final Instant T0 = Instant.parse("2026-03-01T00:00:00Z");

    private static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }

    // ---- the plan ------------------------------------------------------------------------------

    private sealed interface Step {
    }

    private record Issue(InvoiceSubmission submission, boolean crashBeforeWakeUp) implements Step {
    }

    private record Deliver(PaymentSubmission submission, boolean crashBeforeMatching) implements Step {
    }

    private enum Kind { TO_INVOICE, MISSING, UNQUALIFIED, AWAITING }

    private record PlannedPayment(TenantId tenant, String paymentRef, long amount, Kind kind, String invoiceRef) {
    }

    private record Plan(List<Step> steps, Map<String, Long> issuedInvoices, List<PlannedPayment> payments) {
    }

    private static String key(TenantId t, String ref) {
        return t.value() + "|" + ref;
    }

    private static Plan plan() {
        Random rnd = new Random(SEED);
        List<Step> steps = new ArrayList<>();
        Map<String, Long> issued = new TreeMap<>();
        List<PlannedPayment> pays = new ArrayList<>();
        int crashes = 0;
        for (int ti = 0; ti < TENANTS; ti++) {
            TenantId t = TenantId.of("fixture-" + ti);
            AtomicInteger payNo = new AtomicInteger();
            for (int i = 0; i < INVOICES_PER_TENANT; i++) {
                String ref = "inv-%04d".formatted(i);
                long amount = 1_000 + rnd.nextInt(49_000);
                int scenario = rnd.nextInt(100);
                boolean issue = scenario >= 10; // 10%: never issued, payments wait for it
                if (issue) {
                    issued.put(key(t, ref), amount);
                    steps.add(new Issue(new InvoiceSubmission(t, "billing", ref, usd(amount), T0, T0.plusSeconds(2_592_000)),
                            rnd.nextInt(17) == 0));
                }
                List<Long> parts = new ArrayList<>();
                if (scenario < 45) {
                    parts.add(amount);                                    // exact (or awaiting: < 10)
                } else if (scenario < 65) {
                    long left = amount;                                   // split into 2-4 parts
                    int n = 2 + rnd.nextInt(3);
                    for (int k = 1; k < n; k++) {
                        long part = 1 + rnd.nextInt((int) Math.max(1, left / 2));
                        parts.add(part);
                        left -= part;
                    }
                    parts.add(left);
                } else if (scenario < 75) {
                    parts.add(1L + rnd.nextInt((int) amount - 1));        // under-paid
                } else if (scenario < 85) {
                    parts.add(amount + 1 + rnd.nextInt(5_000));           // over-paid
                } else if (scenario < 95) {
                    parts.add(amount / 2);                                // split, then over-paid
                    parts.add(amount - amount / 2 + 1 + rnd.nextInt(2_000));
                }                                                         // else: issued, never paid
                for (long part : parts) {
                    String payRef = "pay-%05d".formatted(payNo.incrementAndGet());
                    pays.add(new PlannedPayment(t, payRef, part, issue ? Kind.TO_INVOICE : Kind.AWAITING, ref));
                }
            }
            for (int i = 0; i < 40; i++) { // references that must never match anything
                String payRef = "pay-%05d".formatted(payNo.incrementAndGet());
                long amount = 100 + rnd.nextInt(10_000);
                String ref = "inv-%04d".formatted(rnd.nextInt(INVOICES_PER_TENANT));
                Kind kind = switch (i % 4) {
                    case 0 -> Kind.MISSING;
                    case 1 -> Kind.UNQUALIFIED;
                    default -> Kind.AWAITING; // same ref under another source ("erp"): never this invoice
                };
                pays.add(new PlannedPayment(t, payRef, amount, kind, ref));
            }
        }
        for (PlannedPayment p : pays) {
            InvoiceReference ref = switch (p.kind()) {
                case MISSING -> null;
                case UNQUALIFIED -> InvoiceReference.unqualified(p.invoiceRef());
                case TO_INVOICE -> InvoiceReference.qualified("billing", p.invoiceRef());
                case AWAITING -> issued.containsKey(key(p.tenant(), p.invoiceRef()))
                        ? InvoiceReference.qualified("erp", p.invoiceRef())
                        : InvoiceReference.qualified("billing", p.invoiceRef());
            };
            PaymentSubmission s = PaymentSubmission.v1(p.tenant(), "ledgersim", "evt-" + p.paymentRef(), p.paymentRef(),
                    ref, usd(p.amount()), T0.plusSeconds(rnd.nextInt(86_400)).plusNanos(1_000L * rnd.nextInt(1_000_000)));
            boolean crash = rnd.nextInt(13) == 0;
            crashes += crash ? 1 : 0;
            steps.add(new Deliver(s, crash));
            int extra = rnd.nextInt(20);
            if (extra == 0) {
                steps.add(new Deliver(s, false));                                    // identical redelivery
            } else if (extra == 1) {
                steps.add(new Deliver(s.withEventId("evt-dup-" + p.paymentRef()), false)); // same payment, new event id
            }
        }
        assertThat(crashes).as("the plan exercises crash recovery").isPositive();
        Collections.shuffle(steps, rnd); // out-of-order delivery across tenants, invoices and payments
        return new Plan(steps, issued, pays);
    }

    // ---- running it ----------------------------------------------------------------------------

    private static void run(ScratchDatabase db, Plan plan, int threads) throws Exception {
        for (int ti = 0; ti < TENANTS; ti++) {
            new TenantRepository(db.jdbc).ensureExists(TenantId.of("fixture-" + ti));
        }
        PaymentIntake crashingIntake = new PaymentIntake(db.txm, db.jdbc, Clock.systemUTC(),
                ReconciliationTestSupport.crashAt(Point.PAYMENT_INGESTED));
        InvoiceIssuanceService crashingIssuance = new InvoiceIssuanceService(db.txm, db.jdbc, Clock.systemUTC(),
                ReconciliationTestSupport.crashAt(Point.INVOICE_COMMITTED));
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> done = new ArrayList<>();
            AtomicInteger next = new AtomicInteger();
            for (int w = 0; w < threads; w++) {
                done.add(pool.submit(() -> {
                    for (int i = next.getAndIncrement(); i < plan.steps().size(); i = next.getAndIncrement()) {
                        try {
                            switch (plan.steps().get(i)) {
                                case Issue is -> (is.crashBeforeWakeUp() ? crashingIssuance : db.issuance).issue(is.submission());
                                case Deliver d -> (d.crashBeforeMatching() ? crashingIntake : db.intake).receive(d.submission());
                            }
                        } catch (ReconciliationTestSupport.SimulatedCrash expected) {
                            // the committed work stays durable; the sweep recovers the rest
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> f : done) {
                f.get(10, TimeUnit.MINUTES);
            }
        } finally {
            pool.shutdownNow();
        }
        // One bounded recovery pass over every tenant, page by page with the continuation cursor.
        int pages = 0;
        ReconciliationService.SweepCursor cursor = null;
        do {
            ReconciliationService.BatchReport page = db.reconciliation.sweep(null, 50, cursor);
            assertThat(page.failures()).isEmpty();
            assertThat(++pages).as("the pass terminates").isLessThan(100);
            cursor = page.next();
        } while (cursor != null);
    }

    /** Per payment: tenant|ref → unapplied, state. Exactly reproducible only for the same order. */
    private static Map<String, String> perPayment(ScratchDatabase db) {
        Map<String, String> out = new TreeMap<>();
        db.jdbc.sql("SELECT tenant_id, payment_ref, unapplied_minor, reconciliation_state FROM payments")
                .query(rs -> {
                    out.put(rs.getString(1) + "|" + rs.getString(2), rs.getLong(3) + " " + rs.getString(4));
                });
        return out;
    }

    /** Results that must not depend on arrival order. */
    private static Map<String, String> orderIndependent(ScratchDatabase db) {
        Map<String, String> out = new TreeMap<>();
        db.jdbc.sql("SELECT tenant_id, external_ref, allocated_minor, status FROM invoices")
                .query(rs -> {
                    out.put("invoice|" + rs.getString(1) + "|" + rs.getString(2), rs.getLong(3) + " " + rs.getString(4));
                });
        db.jdbc.sql("""
                SELECT p.tenant_id, p.payment_ref, p.reconciliation_state, x.reason_code
                  FROM payments p LEFT JOIN reconciliation_exceptions x
                    ON x.tenant_id = p.tenant_id AND x.payment_id = p.id AND x.reason_code <> 'OVERPAYMENT'
                 WHERE p.reconciliation_state <> 'RECONCILED' AND (x.reason_code IS NOT NULL
                       OR p.reconciliation_state = 'AWAITING_INVOICE')""")
                .query(rs -> {
                    out.put("payment|" + rs.getString(1) + "|" + rs.getString(2), rs.getString(3) + " " + rs.getString(4));
                });
        db.jdbc.sql("""
                SELECT tenant_id, sum(unapplied_minor::numeric)::text, count(*) FROM payments GROUP BY tenant_id""")
                .query(rs -> {
                    out.put("tenant|" + rs.getString(1), rs.getString(2) + " " + rs.getLong(3));
                });
        return out;
    }

    private static long count(ScratchDatabase db, String sql) {
        return db.jdbc.sql(sql).query(Long.class).single();
    }

    @Test
    void largeOutOfOrderWorkloadReconcilesExactlyAndAuditsClean() throws Exception {
        Plan plan = plan();
        Map<String, String> first;
        Map<String, String> firstOrderIndependent;
        try (ScratchDatabase db = new ScratchDatabase(POSTGRES, JDBC, "fixture")) {
            run(db, plan, 1);

            // 1. Independent SQL audit over everything.
            assertThat(db.audit.run().nonZero()).as("business audit").isEmpty();
            assertThat(db.ledgerAudit.run().nonZero()).as("structural audit").isEmpty();

            // 2. Agreement with the model computed from the plan alone.
            verifyAgainstModel(db, plan);

            first = perPayment(db);
            firstOrderIndependent = orderIndependent(db);
        }

        // 3a. Same seed, same order: identical results, payment by payment.
        try (ScratchDatabase again = new ScratchDatabase(POSTGRES, JDBC, "fixture")) {
            run(again, plan, 1);
            assertThat(perPayment(again)).isEqualTo(first);
        }

        // 3b. Same workload processed concurrently: arrival order changes, the order-independent results do not.
        try (ScratchDatabase parallel = new ScratchDatabase(POSTGRES, JDBC, "fixture")) {
            run(parallel, plan, 8);
            assertThat(parallel.audit.run().nonZero()).as("business audit, concurrent run").isEmpty();
            assertThat(parallel.ledgerAudit.run().nonZero()).isEmpty();
            verifyAgainstModel(parallel, plan);
            assertThat(orderIndependent(parallel)).isEqualTo(firstOrderIndependent);
        }
    }

    private static void verifyAgainstModel(ScratchDatabase db, Plan plan) {
        Map<String, Long> paidTowards = new HashMap<>();
        Map<String, BigInteger> paymentsPerTenant = new TreeMap<>();
        TreeSet<String> awaiting = new TreeSet<>();
        TreeSet<String> missing = new TreeSet<>();
        TreeSet<String> unqualified = new TreeSet<>();
        for (PlannedPayment p : plan.payments()) {
            String pk = key(p.tenant(), p.paymentRef());
            paymentsPerTenant.merge(p.tenant().value(), BigInteger.valueOf(p.amount()), BigInteger::add);
            switch (p.kind()) {
                case TO_INVOICE -> paidTowards.merge(key(p.tenant(), p.invoiceRef()), p.amount(), Math::addExact);
                case AWAITING -> awaiting.add(pk);
                case MISSING -> missing.add(pk);
                case UNQUALIFIED -> unqualified.add(pk);
            }
        }
        Map<String, Long> expectedAllocated = new TreeMap<>();
        Map<String, BigInteger> allocatedPerTenant = new TreeMap<>();
        plan.issuedInvoices().forEach((k, amount) -> {
            long allocated = Math.min(amount, paidTowards.getOrDefault(k, 0L));
            expectedAllocated.put(k, allocated);
            allocatedPerTenant.merge(k.substring(0, k.indexOf('|')), BigInteger.valueOf(allocated), BigInteger::add);
        });

        Map<String, Long> actualAllocated = new TreeMap<>();
        db.jdbc.sql("SELECT tenant_id, external_ref, allocated_minor FROM invoices").query(rs -> {
            actualAllocated.put(rs.getString(1) + "|" + rs.getString(2), rs.getLong(3));
        });
        assertThat(actualAllocated).as("allocated per invoice = min(amount, payments naming it)").isEqualTo(expectedAllocated);

        Map<String, TreeSet<String>> byState = new HashMap<>();
        db.jdbc.sql("""
                SELECT p.tenant_id || '|' || p.payment_ref,
                       CASE WHEN p.reconciliation_state = 'NEEDS_REVIEW'
                            THEN (SELECT min(x.reason_code) FROM reconciliation_exceptions x
                                   WHERE x.tenant_id = p.tenant_id AND x.payment_id = p.id)
                            ELSE p.reconciliation_state END
                  FROM payments p""").query(rs -> {
                    byState.computeIfAbsent(rs.getString(2), s -> new TreeSet<>()).add(rs.getString(1));
                });
        assertThat(byState.getOrDefault("AWAITING_INVOICE", new TreeSet<>())).isEqualTo(awaiting);
        assertThat(byState.getOrDefault("MISSING_REFERENCE", new TreeSet<>())).isEqualTo(missing);
        assertThat(byState.getOrDefault("UNQUALIFIED_REFERENCE", new TreeSet<>())).isEqualTo(unqualified);
        assertThat(byState).as("nothing left unevaluated").doesNotContainKey("PENDING_EVALUATION");

        assertThat(count(db, "SELECT count(*) FROM payments")).as("one payment per business payment")
                .isEqualTo(plan.payments().size());
        assertThat(count(db, "SELECT count(*) FROM invoices")).isEqualTo(plan.issuedInvoices().size());
        assertThat(count(db, "SELECT count(*) FROM journal_transactions WHERE kind = 'PAYMENT_RECEIVED'"))
                .isEqualTo(plan.payments().size());
        assertThat(count(db, "SELECT count(*) FROM journal_transactions WHERE kind = 'INVOICE_ISSUED'"))
                .isEqualTo(plan.issuedInvoices().size());
        assertThat(count(db, "SELECT count(*) FROM journal_transactions WHERE kind = 'ALLOCATION'"))
                .isEqualTo(count(db, "SELECT count(*) FROM allocations"));

        // Per tenant: remaining unapplied = received - allocated, also as a journal balance.
        for (String tenant : paymentsPerTenant.keySet()) {
            BigInteger expectedUnapplied = paymentsPerTenant.get(tenant)
                    .subtract(allocatedPerTenant.getOrDefault(tenant, BigInteger.ZERO));
            BigInteger ledgerUnapplied = new BigInteger(db.jdbc.sql("""
                    SELECT coalesce(sum(credit_minor::numeric - debit_minor::numeric), 0)::text FROM journal_lines
                     WHERE tenant_id = :t AND account_code = 'UNAPPLIED_RECEIPTS'""")
                    .param("t", tenant).query(String.class).single());
            assertThat(ledgerUnapplied).as("unapplied receipts of " + tenant).isEqualTo(expectedUnapplied);
        }
    }
}
