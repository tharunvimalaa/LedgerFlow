package dev.ledgerflow.worker.crash;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.persistence.InvoiceIssuanceService;
import dev.ledgerflow.persistence.PaymentIntake;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * A small, seeded workload for the Stage 2F crash experiments, applied through the asynchronous services (nothing is
 * reconciled inline: every financial effect comes from the worker processes under test). It mixes exact payments,
 * partial payments, split payments, overpayments, over-subscribed invoices, payments that arrive before their invoice
 * (wake-ups), one repeated business payment under a new event id (a duplicate: no second payment) and one payment
 * naming an invoice that never exists (legitimately AWAITING_INVOICE).
 *
 * <p>The expectation is computed here, from the workload's own definition, never from LedgerFlow: received and
 * invoiced totals, and per invoice {@code allocated = min(amount, sum of the unique payments naming it)}, which does
 * not depend on the order in which notifications are reconciled.
 */
public final class CrashWorkload {

    public static final String SOURCE = "billing";
    public static final String PAYMENT_SOURCE = "ledgersim";
    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00Z");

    public sealed interface Step permits Issue, Pay {
    }

    public record Issue(String ref, long amount) implements Step {
    }

    /** @param invoiceRef null never happens here; {@code duplicate}: repeats an earlier payment under a new event id */
    public record Pay(String eventId, String paymentRef, String invoiceRef, long amount, boolean duplicate)
            implements Step {
    }

    private final List<Step> steps;

    private CrashWorkload(List<Step> steps) {
        this.steps = List.copyOf(steps);
    }

    /** {@code invoices} invoices and their payments, deterministic for a seed; the prefix keeps batches apart. */
    public static CrashWorkload generate(long seed, int invoices, String prefix) {
        return generate(seed, invoices, 0, 0, prefix);
    }

    /**
     * The same workload plus {@code hot} hot invoices (Stage 2G): each is large, is named by {@code paymentsPerHot}
     * payments whose total exceeds it by half (over-subscribed, so the last ones leave residuals), has a third of its
     * payments accepted before the invoice itself (out of order) and two of its payments repeated under new event
     * ids (duplicates). All of a hot invoice's notifications share one key, so they all land in one partition of
     * each topic and its payments are applied one after another there, while its invoice and payment notifications
     * sit in different topics and so can be handled by different replicas at the same time. The hot steps are spread
     * through the ordinary ones. With {@code hot == 0} the result is identical to {@link #generate(long, int, String)}.
     */
    public static CrashWorkload generate(long seed, int invoices, int hot, int paymentsPerHot, String prefix) {
        Random r = new Random(seed);
        List<Step> steps = new ArrayList<>();
        int pay = 0;
        Pay repeatable = null;
        for (int i = 0; i < invoices; i++) {
            String ref = prefix + "inv-" + i;
            long amount = 500 + r.nextInt(4500);
            List<Long> payments = switch (i % 5) {
                case 0 -> List.of(amount);                                        // exact
                case 1 -> List.of(amount / 3);                                    // partial
                case 2 -> List.of(amount / 2, amount - amount / 2);               // split, exact in total
                case 3 -> List.of(amount + 1 + r.nextInt(300));                   // overpayment: residual to review
                default -> List.of(amount * 7 / 10, amount * 7 / 10);            // over-subscribed
            };
            List<Pay> mine = new ArrayList<>();
            for (long p : payments) {
                Pay step = new Pay(prefix + "evt-" + pay, prefix + "pay-" + pay, ref, p, false);
                pay++;
                mine.add(step);
            }
            if (repeatable == null) {
                repeatable = mine.getFirst();
            }
            boolean paymentsFirst = i % 3 == 1;                                    // out of order: wake-up path
            if (!paymentsFirst) {
                steps.add(new Issue(ref, amount));
            }
            steps.addAll(mine);
            if (paymentsFirst) {
                steps.add(new Issue(ref, amount));
            }
        }
        if (hot > 0) {
            Random h = new Random(seed ^ 0x5DEECE66DL);
            List<List<Step>> groups = new ArrayList<>();
            for (int k = 0; k < hot; k++) {
                groups.add(hotInvoice(h, prefix, k, paymentsPerHot));
            }
            int gap = Math.max(1, steps.size() / (hot + 1));
            for (int k = hot - 1; k >= 0; k--) {                                  // back to front keeps indexes valid
                steps.addAll(Math.min(steps.size(), (k + 1) * gap), groups.get(k));
            }
        }
        if (repeatable != null) {
            steps.add(new Pay(prefix + "evt-dup", repeatable.paymentRef(), repeatable.invoiceRef(), repeatable.amount(),
                    true));
        }
        steps.add(new Pay(prefix + "evt-orphan", prefix + "pay-orphan", prefix + "inv-never-issued", 321, false));
        return new CrashWorkload(steps);
    }

    private static List<Step> hotInvoice(Random h, String prefix, int k, int payments) {
        String ref = prefix + "hot-" + k;
        long amount = 20_000 + h.nextInt(5_000);
        long each = amount * 3 / 2 / payments;                                     // together: about 150 % of the invoice
        List<Pay> pays = new ArrayList<>();
        for (int j = 0; j < payments; j++) {
            long a = each / 2 + h.nextInt((int) each);
            pays.add(new Pay(prefix + "hot-" + k + "-evt-" + j, prefix + "hot-" + k + "-pay-" + j, ref, a, false));
        }
        List<Step> out = new ArrayList<>();
        int early = payments / 3;
        out.addAll(pays.subList(0, early));                                       // before the invoice
        out.add(new Issue(ref, amount));
        out.addAll(pays.subList(early, payments));
        for (int d = 0; d < 2; d++) {                                             // the same business payment, new event id
            Pay original = pays.get(d * 5 % payments);
            out.add(new Pay(prefix + "hot-" + k + "-evt-dup-" + d, original.paymentRef(), ref, original.amount(), true));
        }
        return out;
    }

    public List<Step> steps() {
        return steps;
    }

    /** Applies steps {@code [from, to)} through the asynchronous services, as the API would. */
    public void apply(TenantId tenant, InvoiceIssuanceService issuing, PaymentIntake paying, int from, int to) {
        for (Step s : steps.subList(from, to)) {
            switch (s) {
                case Issue i -> issuing.issue(new InvoiceSubmission(tenant, SOURCE, i.ref(), usd(i.amount()), T0, null));
                case Pay p -> paying.receive(PaymentSubmission.v1(tenant, PAYMENT_SOURCE, p.eventId(), p.paymentRef(),
                        InvoiceReference.qualified(SOURCE, p.invoiceRef()), usd(p.amount()), T0));
            }
        }
    }

    public void apply(TenantId tenant, InvoiceIssuanceService issuing, PaymentIntake paying) {
        apply(tenant, issuing, paying, 0, steps.size());
    }

    private static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }

    // ---- the expectation, from the workload alone -------------------------------------------------------------

    private List<Issue> issues() {
        return steps.stream().filter(Issue.class::isInstance).map(Issue.class::cast).toList();
    }

    private List<Pay> uniquePayments() {
        return steps.stream().filter(Pay.class::isInstance).map(Pay.class::cast).filter(p -> !p.duplicate()).toList();
    }

    public long invoices() {
        return issues().size();
    }

    public long payments() {
        return uniquePayments().size();
    }

    public long duplicates() {
        return steps.stream().filter(s -> s instanceof Pay p && p.duplicate()).count();
    }

    public long invoiced() {
        return issues().stream().mapToLong(Issue::amount).reduce(0, Math::addExact);
    }

    public long received() {
        return uniquePayments().stream().mapToLong(Pay::amount).reduce(0, Math::addExact);
    }

    /** {@code source/ref -> min(amount, sum of unique payments naming it)} for every invoice. */
    public Map<String, Long> allocatedByInvoice() {
        Map<String, Long> named = new LinkedHashMap<>();
        for (Pay p : uniquePayments()) {
            named.merge(p.invoiceRef(), p.amount(), Math::addExact);
        }
        Map<String, Long> out = new LinkedHashMap<>();
        for (Issue i : issues()) {
            out.put(SOURCE + "/" + i.ref(), Math.min(i.amount(), named.getOrDefault(i.ref(), 0L)));
        }
        return out;
    }

    public long allocated() {
        return allocatedByInvoice().values().stream().mapToLong(Long::longValue).reduce(0, Math::addExact);
    }

    /** Payments naming an invoice that is never issued: they rest in AWAITING_INVOICE, correctly. */
    public long awaitingInvoice() {
        List<String> refs = issues().stream().map(Issue::ref).toList();
        return uniquePayments().stream().filter(p -> !refs.contains(p.invoiceRef())).count();
    }
}
