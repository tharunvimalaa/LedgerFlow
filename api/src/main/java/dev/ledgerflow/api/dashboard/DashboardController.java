package dev.ledgerflow.api.dashboard;

import dev.ledgerflow.api.web.JsonValues;
import dev.ledgerflow.api.web.QueryParams;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.persistence.DashboardQuery;
import dev.ledgerflow.persistence.ReadSnapshot;
import jakarta.servlet.http.HttpServletRequest;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * {@code GET /v1/dashboard/summary}: derived totals for one tenant, every figure from one
 * consistent snapshot ({@link DashboardQuery}), labelled with that snapshot's {@code as_of} time.
 */
@RestController
@RequestMapping("/v1/dashboard")
public class DashboardController {

    static final String CONSISTENCY = "SNAPSHOT";

    public record InvoiceTotalsView(long count, String amountMinor, String allocatedMinor, String outstandingMinor) {
    }

    public record PaymentTotalsView(long count, String receivedMinor, String appliedMinor, String unappliedMinor) {
    }

    public record AllocationTotalsView(long count, String amountMinor) {
    }

    public record InvoicesView(long count, Map<String, Long> byStatus, Map<String, InvoiceTotalsView> totals) {
    }

    public record PaymentsView(long count, Map<String, Long> byReconciliationState,
                               Map<String, PaymentTotalsView> totals) {
    }

    public record AllocationsView(long count, Map<String, AllocationTotalsView> totals) {
    }

    public record PaymentEventsView(long stored, Map<String, Long> byStatus, long rejectedEventIdReuses) {
    }

    public record ReviewItemsView(long open, Map<String, Long> openByReason) {
    }

    /**
     * @param consistency always SNAPSHOT: every figure below was read from one REPEATABLE READ snapshot
     * @param asOf        when that snapshot was taken; the figures are derived and may be stale afterwards
     */
    public record DashboardSummaryView(String asOf, String consistency, InvoicesView invoices, PaymentsView payments,
                                       AllocationsView allocations, PaymentEventsView paymentEvents,
                                       ReviewItemsView reviewItems) {
    }

    private final DashboardQuery dashboard;

    DashboardController(DashboardQuery dashboard) {
        this.dashboard = Objects.requireNonNull(dashboard);
    }

    @GetMapping("/summary")
    DashboardSummaryView summary(TenantId tenant, HttpServletRequest request) {
        QueryParams.allowOnly(request, Set.of());
        ReadSnapshot.Snapshot<DashboardQuery.Summary> read = dashboard.summary(tenant);
        DashboardQuery.Summary s = read.value();
        return new DashboardSummaryView(JsonValues.timestamp(read.asOf()), CONSISTENCY,
                new InvoicesView(sum(s.invoicesByStatus()), names(s.invoicesByStatus(), Function.identity()),
                        names(s.invoiceTotals(), t -> new InvoiceTotalsView(t.count(), JsonValues.money(t.amount()),
                                JsonValues.money(t.allocated()), JsonValues.money(t.outstanding())))),
                new PaymentsView(sum(s.paymentsByState()), names(s.paymentsByState(), Function.identity()),
                        names(s.paymentTotals(), t -> new PaymentTotalsView(t.count(), JsonValues.money(t.received()),
                                JsonValues.money(t.applied()), JsonValues.money(t.unapplied())))),
                new AllocationsView(s.allocationTotals().values().stream().mapToLong(DashboardQuery.AllocationTotals::count)
                        .reduce(0, Math::addExact),
                        names(s.allocationTotals(), t -> new AllocationTotalsView(t.count(), JsonValues.money(t.amount())))),
                new PaymentEventsView(sum(s.deliveriesByStatus()), names(s.deliveriesByStatus(), Function.identity()),
                        s.rejectedEventIdReuses()),
                new ReviewItemsView(sum(s.openReviewItems()), names(s.openReviewItems(), Function.identity())));
    }

    private static long sum(Map<?, Long> counts) {
        return counts.values().stream().mapToLong(Long::longValue).reduce(0, Math::addExact);
    }

    /** Enum-keyed map to a name-keyed one, keeping the enum's declaration order. */
    private static <K extends Enum<K>, V, R> Map<String, R> names(Map<K, V> map, Function<V, R> convert) {
        Map<String, R> out = new LinkedHashMap<>();
        map.forEach((k, v) -> out.put(k.name(), convert.apply(v)));
        return out;
    }
}
