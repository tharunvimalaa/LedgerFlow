package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.reconciliation.ReconciliationOutcome;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * One bounded pass of the recovery sweep, fair across tenants (Stage 2C.1, ADR-0016). Kafka-free: it finds work
 * only in PostgreSQL, so it recovers everything the notification path missed, including notifications the outbox
 * already marked {@code PUBLISHED} that Kafka then lost. It never reads or changes the outbox, and never writes a
 * financial row itself: every payment goes through {@link ReconciliationService#sweep}, the Stage 1D bounded,
 * cursor-based sweep, so the posting engine, lock order, lock timeout and bounded retries are exactly Stage 1's.
 *
 * <p><b>What it recovers.</b> PENDING_EVALUATION payments, and AWAITING_INVOICE payments whose invoice now
 * exists. An AWAITING_INVOICE payment whose invoice does not exist is in its legitimate resting state and is never
 * touched (it is not even listed); RECONCILED and NEEDS_REVIEW payments are never listed either.
 *
 * <p><b>Fair traversal.</b> A pass lists at most {@code tenantBatch} tenants that have work, in tenant id order,
 * continuing after the last tenant of the previous pass and wrapping around at the end, so every tenant is reached
 * within a bounded number of passes however many there are. Within a pass it runs up to {@code maxRounds} rounds;
 * each round gives every tenant still active one page of at most {@code pageSize} payments. A large backlog in one
 * tenant therefore costs every other tenant at most one page of waiting per round.
 *
 * <p><b>No starvation by failures.</b> Each tenant keeps its own {@link ReconciliationService.SweepCursor} across
 * passes. A page continues strictly after the previous one, so a payment that fails (it is reported, keeps its
 * durable pending state and stays eligible) is passed over until the tenant's traversal reaches the end; only then
 * does the tenant start a new cycle at the beginning, where the failed payment is tried again. However many
 * payments keep failing, the ones after them are reached in a bounded number of pages.
 *
 * <p>Bounded: a pass reconciles at most {@code tenantBatch x maxRounds x pageSize} payments, each in its own
 * transaction. It never polls and never loops: scheduling, overlap control and backoff belong to the caller (the
 * worker module's {@code RecoverySweeper}). Not thread-safe by design; one caller drives it.
 */
public final class RecoverySweep {

    /**
     * @param tenantBatch        tenants listed per pass (1 to 1000)
     * @param pageSize           payments per tenant per round (1 to 1000)
     * @param maxRounds          rounds per pass (1 to 100)
     * @param failureReportLimit individual failures kept in one {@link PassReport} (0 to 1000); all are counted
     */
    public record Limits(int tenantBatch, int pageSize, int maxRounds, int failureReportLimit) {
        public Limits {
            between("tenantBatch", tenantBatch, 1, 1000);
            between("pageSize", pageSize, 1, 1000);
            between("maxRounds", maxRounds, 1, 100);
            between("failureReportLimit", failureReportLimit, 0, 1000);
        }

        public static Limits defaults() {
            return new Limits(50, 50, 4, 20);
        }

        /** The most payments one pass can evaluate. */
        public long maxPaymentsPerPass() {
            return (long) tenantBatch * pageSize * maxRounds;
        }

        private static void between(String name, int v, int min, int max) {
            if (v < min || v > max) {
                throw new IllegalArgumentException(name + " must be between " + min + " and " + max);
            }
        }
    }

    /**
     * One payment the pass could not reconcile, for logs and operators. Carries no financial values and no
     * database message text beyond a bounded, printable first line (PgJDBC puts row values on later lines).
     */
    public record FailureReport(TenantId tenantId, UUID paymentId, ReconciliationService.FailureKind kind,
                                boolean retryable, String sqlState, String exceptionType, String firstLine) {
        public FailureReport {
            Objects.requireNonNull(tenantId, "tenantId");
            Objects.requireNonNull(paymentId, "paymentId");
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(exceptionType, "exceptionType");
            Objects.requireNonNull(firstLine, "firstLine");
        }

        static FailureReport of(ReconciliationService.Failure f) {
            return new FailureReport(f.tenantId(), f.paymentId(), f.kind(), f.retryable(), f.sqlState(),
                    f.exceptionType(), RecoverySweep.firstLine(f.message()));
        }

        /** {@code key=value} pairs on one line: tenant, payment, kind, retryable, SQLState, exception, cause. */
        public String toLogFields() {
            return "tenant=" + tenantId.value() + " payment=" + paymentId + " kind=" + kind + " retryable=" + retryable
                    + " sql_state=" + (sqlState == null ? "-" : sqlState) + " exception=" + exceptionType
                    + " cause=\"" + firstLine + "\"";
        }
    }

    /**
     * What one pass did.
     *
     * @param pass           1-based number of this pass for this sweep instance
     * @param tenantsListed  tenants with work listed for this pass
     * @param examined       payments evaluated (outcomes plus failures)
     * @param outcomes       counts by {@link ReconciliationOutcome#code()}, sorted by code
     * @param failures       payments that failed in this pass (all of them, counted)
     * @param failureSample  the first {@code failureReportLimit} failures
     * @param completedCycles tenants whose traversal reached the end in this pass (their next pass starts over)
     * @param moreWork       true if the pass stopped at a bound with work known to remain (a tenant still active
     *                       after the last round, or more tenants after this batch): the caller may continue soon.
     *                       False says only that this pass ran out of listed work; failed payments are retried on
     *                       a later cycle, so the caller should wait its normal interval.
     */
    public record PassReport(long pass, int tenantsListed, int examined, Map<String, Integer> outcomes, int failures,
                             List<FailureReport> failureSample, int completedCycles, boolean moreWork,
                             Duration elapsed) {
        public PassReport {
            outcomes = Map.copyOf(outcomes);
            failureSample = List.copyOf(failureSample);
            Objects.requireNonNull(elapsed, "elapsed");
        }

        /** Payments whose evaluation committed in this pass (any outcome, including Unchanged). */
        public int evaluated() {
            return examined - failures;
        }

        /** {@code key=value} summary on one line. */
        public String toLogFields() {
            return "pass=" + pass + " tenants=" + tenantsListed + " examined=" + examined + " outcomes="
                    + new TreeMap<>(outcomes) + " failures=" + failures + " completed_cycles=" + completedCycles
                    + " more_work=" + moreWork + " elapsed_ms=" + elapsed.toMillis();
        }
    }

    /** Per-tenant cursors kept across passes are bounded; beyond this many, every tenant starts a new cycle. */
    static final int MAX_TRACKED_TENANTS = 10_000;

    private final ReconciliationService reconciliation;
    private final PaymentRepository payments;
    private final Limits limits;
    private final Clock clock;
    private final Map<TenantId, ReconciliationService.SweepCursor> cursors = new HashMap<>();
    private TenantId lastTenant;           // the previous pass ended its tenant listing here; null: start of the list
    private long passes;

    public RecoverySweep(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock, Limits limits) {
        this(new ReconciliationService(transactions, jdbc, clock), new PaymentRepository(jdbc), clock, limits);
    }

    RecoverySweep(ReconciliationService reconciliation, PaymentRepository payments, Clock clock, Limits limits) {
        this.reconciliation = Objects.requireNonNull(reconciliation, "reconciliation");
        this.payments = Objects.requireNonNull(payments, "payments");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.limits = Objects.requireNonNull(limits, "limits");
    }

    public Limits limits() {
        return limits;
    }

    /**
     * Runs one bounded pass. A failure of one payment is reported in the result; an exception means the pass as a
     * whole could not proceed (for example the database is unreachable). Everything committed before it stays
     * committed and every cursor stays where it was, so the next pass continues safely.
     */
    public PassReport runPass() {
        return runPass(() -> true);
    }

    /**
     * {@link #runPass()} that checks {@code keepGoing} before every page and stops early when it turns false (a
     * shutdown). Pages already done stay committed; an early stop reports {@code moreWork} and does not rotate.
     */
    public PassReport runPass(BooleanSupplier keepGoing) {
        Objects.requireNonNull(keepGoing, "keepGoing");
        long started = clock.millis();
        long number = ++passes;
        List<TenantId> listed = payments.findTenantsWithPendingWork(lastTenant, limits.tenantBatch());
        boolean moreTenants = listed.size() == limits.tenantBatch();
        if (cursors.size() > MAX_TRACKED_TENANTS) {
            cursors.clear();                       // bounded memory; only restarts cycles, loses no work
        }
        Map<String, Integer> outcomes = new HashMap<>();
        List<FailureReport> sample = new ArrayList<>();
        int examined = 0;
        int failures = 0;
        int completed = 0;
        List<TenantId> active = new ArrayList<>(listed);
        boolean stopped = false;
        for (int round = 1; round <= limits.maxRounds() && !active.isEmpty() && !stopped; round++) {
            List<TenantId> stillActive = new ArrayList<>();
            for (TenantId tenant : active) {
                if (stopped || !keepGoing.getAsBoolean()) {
                    stopped = true;
                    stillActive.add(tenant);       // not visited: still has work
                    continue;
                }
                ReconciliationService.BatchReport page =
                        reconciliation.sweep(tenant, limits.pageSize(), cursors.get(tenant));
                for (ReconciliationOutcome o : page.outcomes()) {
                    outcomes.merge(o.code(), 1, Integer::sum);
                }
                for (ReconciliationService.Failure f : page.failures()) {
                    if (sample.size() < limits.failureReportLimit()) {
                        sample.add(FailureReport.of(f));
                    }
                }
                examined += page.outcomes().size() + page.failures().size();
                failures += page.failures().size();
                if (page.next() == null) {
                    cursors.remove(tenant);        // end of this tenant's cycle: its next page starts over
                    completed++;
                } else {
                    cursors.put(tenant, page.next());
                    stillActive.add(tenant);
                }
            }
            active = stillActive;
        }
        // Rotate: the next pass lists the tenants after this batch, or wraps to the beginning.
        if (!stopped) {
            lastTenant = moreTenants ? listed.getLast() : null;
        }
        return new PassReport(number, listed.size(), examined, outcomes, failures, sample, completed,
                !active.isEmpty() || moreTenants, Duration.ofMillis(Math.max(0, clock.millis() - started)));
    }

    /** Tenants whose traversal is mid-cycle (tests and diagnostics). */
    int trackedTenants() {
        return cursors.size();
    }

    /** A bounded, printable first line of a failure message (no row values: PgJDBC puts them on later lines). */
    static String firstLine(String message) {
        if (message == null || message.isEmpty()) {
            return "-";
        }
        int nl = message.indexOf('\n');
        String line = nl < 0 ? message : message.substring(0, nl);
        StringBuilder out = new StringBuilder(Math.min(line.length(), 240));
        line.codePoints().limit(240).forEach(c -> out.append(c >= 0x20 && c < 0x7f && c != '"' ? (char) c : '?'));
        String s = out.toString().strip();
        return s.isEmpty() ? "-" : s;
    }
}
