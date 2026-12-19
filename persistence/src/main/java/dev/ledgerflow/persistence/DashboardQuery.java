package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceStatus;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.payment.PaymentEventStatus;
import dev.ledgerflow.domain.payment.ReconciliationState;
import dev.ledgerflow.domain.reconciliation.ExceptionReason;
import java.math.BigInteger;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Per-tenant operational totals (Stage 1E.1), derived from the authoritative tables.
 *
 * <ul>
 *   <li><b>One snapshot.</b> Every query runs in one {@link ReadSnapshot} transaction, so all
 *       figures describe the same committed state: for example invoice allocated totals and
 *       payment applied totals always agree, even while payments are being reconciled.</li>
 *   <li><b>No overflow.</b> PostgreSQL sums {@code bigint} into {@code numeric}. Sums are read as
 *       decimal text into {@link BigInteger}, never through {@code long} or floating point, so a
 *       total above {@code Long.MAX_VALUE} is still exact.</li>
 *   <li><b>Per currency.</b> Amounts are never added across currencies. Only USD exists today.</li>
 * </ul>
 */
public final class DashboardQuery {

    private final ReadSnapshot snapshot;
    private final JdbcClient jdbc;

    public DashboardQuery(PlatformTransactionManager transactions, JdbcClient jdbc) {
        this.snapshot = new ReadSnapshot(transactions, jdbc);
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    public record InvoiceTotals(long count, BigInteger amount, BigInteger allocated, BigInteger outstanding) {
        static final InvoiceTotals ZERO = new InvoiceTotals(0, BigInteger.ZERO, BigInteger.ZERO, BigInteger.ZERO);

        InvoiceTotals plus(InvoiceTotals o) {
            return new InvoiceTotals(Math.addExact(count, o.count), amount.add(o.amount), allocated.add(o.allocated),
                    outstanding.add(o.outstanding));
        }
    }

    public record PaymentTotals(long count, BigInteger received, BigInteger applied, BigInteger unapplied) {
        static final PaymentTotals ZERO = new PaymentTotals(0, BigInteger.ZERO, BigInteger.ZERO, BigInteger.ZERO);

        PaymentTotals plus(PaymentTotals o) {
            return new PaymentTotals(Math.addExact(count, o.count), received.add(o.received), applied.add(o.applied),
                    unapplied.add(o.unapplied));
        }
    }

    public record AllocationTotals(long count, BigInteger amount) {
        static final AllocationTotals ZERO = new AllocationTotals(0, BigInteger.ZERO);
    }

    /**
     * @param invoicesByStatus      invoice counts; every status present, zero if none
     * @param invoiceTotals         per currency; every currency present
     * @param paymentsByState       payment counts per reconciliation state; every state present
     * @param paymentTotals         per currency; every currency present
     * @param allocationTotals      per currency; every currency present
     * @param deliveriesByStatus    stored deliveries ({@code payment_ingest}) per status
     * @param rejectedEventIdReuses deliveries that reused an event id with a different payload; they
     *                              have no delivery row of their own, only conflict evidence
     * @param openReviewItems       open review items per reason; every reason present
     */
    public record Summary(Map<InvoiceStatus, Long> invoicesByStatus, Map<CurrencyCode, InvoiceTotals> invoiceTotals,
                          Map<ReconciliationState, Long> paymentsByState, Map<CurrencyCode, PaymentTotals> paymentTotals,
                          Map<CurrencyCode, AllocationTotals> allocationTotals,
                          Map<PaymentEventStatus, Long> deliveriesByStatus, long rejectedEventIdReuses,
                          Map<ExceptionReason, Long> openReviewItems) {
        public Summary {
            invoicesByStatus = Collections.unmodifiableMap(new EnumMap<>(invoicesByStatus));
            invoiceTotals = Collections.unmodifiableMap(new EnumMap<>(invoiceTotals));
            paymentsByState = Collections.unmodifiableMap(new EnumMap<>(paymentsByState));
            paymentTotals = Collections.unmodifiableMap(new EnumMap<>(paymentTotals));
            allocationTotals = Collections.unmodifiableMap(new EnumMap<>(allocationTotals));
            deliveriesByStatus = Collections.unmodifiableMap(new EnumMap<>(deliveriesByStatus));
            openReviewItems = Collections.unmodifiableMap(new EnumMap<>(openReviewItems));
        }
    }

    public ReadSnapshot.Snapshot<Summary> summary(TenantId tenant) {
        Objects.requireNonNull(tenant, "tenant");
        return snapshot.read(() -> load(tenant));
    }

    private Summary load(TenantId tenant) {
        Map<InvoiceStatus, Long> invoicesByStatus = zeros(InvoiceStatus.class);
        Map<CurrencyCode, InvoiceTotals> invoiceTotals = filled(InvoiceTotals.ZERO);
        jdbc.sql("""
                        SELECT status, currency, count(*) AS n,
                               sum(amount_minor)::text AS amount,
                               sum(allocated_minor)::text AS allocated,
                               sum(amount_minor::numeric - allocated_minor)::text AS outstanding
                          FROM invoices WHERE tenant_id = :tenant
                         GROUP BY status, currency""")
                .param("tenant", tenant.value())
                .query((ResultSet rs) -> {
                    invoicesByStatus.merge(InvoiceStatus.valueOf(rs.getString("status")), rs.getLong("n"), Math::addExact);
                    invoiceTotals.merge(CurrencyCode.valueOf(rs.getString("currency")), new InvoiceTotals(rs.getLong("n"),
                            exact(rs, "amount"), exact(rs, "allocated"), exact(rs, "outstanding")), InvoiceTotals::plus);
                });

        Map<ReconciliationState, Long> paymentsByState = zeros(ReconciliationState.class);
        Map<CurrencyCode, PaymentTotals> paymentTotals = filled(PaymentTotals.ZERO);
        jdbc.sql("""
                        SELECT reconciliation_state, currency, count(*) AS n,
                               sum(amount_minor)::text AS received,
                               sum(amount_minor::numeric - unapplied_minor)::text AS applied,
                               sum(unapplied_minor)::text AS unapplied
                          FROM payments WHERE tenant_id = :tenant
                         GROUP BY reconciliation_state, currency""")
                .param("tenant", tenant.value())
                .query((ResultSet rs) -> {
                    paymentsByState.merge(ReconciliationState.valueOf(rs.getString("reconciliation_state")),
                            rs.getLong("n"), Math::addExact);
                    paymentTotals.merge(CurrencyCode.valueOf(rs.getString("currency")), new PaymentTotals(rs.getLong("n"),
                            exact(rs, "received"), exact(rs, "applied"), exact(rs, "unapplied")), PaymentTotals::plus);
                });

        Map<CurrencyCode, AllocationTotals> allocationTotals = filled(AllocationTotals.ZERO);
        jdbc.sql("""
                        SELECT currency, count(*) AS n, sum(amount_minor)::text AS amount
                          FROM allocations WHERE tenant_id = :tenant
                         GROUP BY currency""")
                .param("tenant", tenant.value())
                .query((ResultSet rs) -> {
                    allocationTotals.put(CurrencyCode.valueOf(rs.getString("currency")),
                            new AllocationTotals(rs.getLong("n"), exact(rs, "amount")));
                });

        Map<PaymentEventStatus, Long> deliveries = zeros(PaymentEventStatus.class);
        jdbc.sql("SELECT status, count(*) AS n FROM payment_ingest WHERE tenant_id = :tenant GROUP BY status")
                .param("tenant", tenant.value())
                .query((ResultSet rs) -> {
                    deliveries.put(PaymentEventStatus.valueOf(rs.getString("status")), rs.getLong("n"));
                });

        long eventIdReuses = jdbc.sql("""
                        SELECT count(*) FROM payment_ingest_conflicts
                         WHERE tenant_id = :tenant AND kind = 'EVENT_ID_REUSED'""")
                .param("tenant", tenant.value())
                .query(Long.class).single();

        Map<ExceptionReason, Long> openReviewItems = zeros(ExceptionReason.class);
        jdbc.sql("""
                        SELECT reason_code, count(*) AS n FROM reconciliation_exceptions
                         WHERE tenant_id = :tenant AND status = 'OPEN'
                         GROUP BY reason_code""")
                .param("tenant", tenant.value())
                .query((ResultSet rs) -> {
                    openReviewItems.put(ExceptionReason.valueOf(rs.getString("reason_code")), rs.getLong("n"));
                });

        return new Summary(invoicesByStatus, invoiceTotals, paymentsByState, paymentTotals, allocationTotals,
                deliveries, eventIdReuses, openReviewItems);
    }

    /** A {@code numeric} sum of integers, read exactly; null (no rows) is never passed here. */
    private static BigInteger exact(ResultSet rs, String column) throws SQLException {
        return new BigInteger(Objects.requireNonNull(rs.getString(column), column));
    }

    private static <E extends Enum<E>> Map<E, Long> zeros(Class<E> type) {
        Map<E, Long> map = new EnumMap<>(type);
        for (E e : type.getEnumConstants()) {
            map.put(e, 0L);
        }
        return map;
    }

    private static <V> Map<CurrencyCode, V> filled(V zero) {
        Map<CurrencyCode, V> map = new EnumMap<>(CurrencyCode.class);
        for (CurrencyCode c : CurrencyCode.values()) {
            map.put(c, zero);
        }
        return map;
    }
}
