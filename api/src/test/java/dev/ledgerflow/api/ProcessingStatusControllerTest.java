package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import dev.ledgerflow.api.processing.ProcessingStatusController;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.persistence.NotificationMode;
import dev.ledgerflow.persistence.ProcessingMode;
import dev.ledgerflow.persistence.ProcessingStatusQuery;
import dev.ledgerflow.persistence.ReadSnapshot;
import jakarta.servlet.http.HttpServletRequest;
import java.lang.reflect.Method;
import java.time.Instant;
import java.util.EnumMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Stage 3B (ADR-0025): how a status becomes zero, not applicable or unavailable for every combination of
 * processing and notification mode, including notifications left over from an earlier configuration. The query
 * itself is tested against PostgreSQL; here it is stubbed so each combination is exact.
 */
class ProcessingStatusControllerTest {

    private static final Instant NOW = Instant.parse("2026-01-05T09:45:00Z");
    private static final TenantId TENANT = TenantId.of("t-1");

    private static ProcessingStatusQuery.Parked parked(long total) {
        Map<ProcessingStatusQuery.Recovery, Long> by = new EnumMap<>(ProcessingStatusQuery.Recovery.class);
        for (ProcessingStatusQuery.Recovery r : ProcessingStatusQuery.Recovery.values()) {
            by.put(r, 0L);
        }
        by.put(ProcessingStatusQuery.Recovery.NOT_ENROLLED, total);
        return new ProcessingStatusQuery.Parked(total, by);
    }

    private static ProcessingStatusController.ProcessingStatusView view(ProcessingMode processing,
                                                                        NotificationMode notifications, long outboxPending,
                                                                        long outboxPublished) throws Exception {
        ProcessingStatusQuery query = mock(ProcessingStatusQuery.class);
        when(query.status(any(), any())).thenReturn(new ReadSnapshot.Snapshot<>(NOW, new ProcessingStatusQuery.Status(
                new ProcessingStatusQuery.Backlog(0, 0, 0, null),
                new ProcessingStatusQuery.Outbox(outboxPending, 0, 0, outboxPublished, null, null),
                new ProcessingStatusQuery.Consumption("g", 0, 0, 0, null), parked(0))));
        var controller = newController(query, processing, notifications);
        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getParameterMap()).thenReturn(Map.of());
        Method m = ProcessingStatusController.class.getDeclaredMethod("status", TenantId.class, HttpServletRequest.class);
        m.setAccessible(true);
        return (ProcessingStatusController.ProcessingStatusView) m.invoke(controller, TENANT, request);
    }

    private static ProcessingStatusController newController(ProcessingStatusQuery query, ProcessingMode processing,
                                                            NotificationMode notifications) throws Exception {
        var ctor = ProcessingStatusController.class.getDeclaredConstructors()[0];
        ctor.setAccessible(true);
        return (ProcessingStatusController) ctor.newInstance(query, processing, notifications, "g");
    }

    @Test
    void synchronousWithoutNotificationsAndWithoutAnyRowsIsNotApplicableNotZero() throws Exception {
        var v = view(ProcessingMode.SYNCHRONOUS, NotificationMode.NONE, 0, 0);
        assertThat(v.outbox().availability()).isEqualTo("NOT_APPLICABLE");
        assertThat(v.outbox().pending()).isNull();
        assertThat(v.notificationProcessing().processed()).isNull();
        assertThat(v.parkedNotifications().byRecovery()).isNull();
        assertThat(v.reconciliationBacklog().availability()).isEqualTo("AVAILABLE");
        assertThat(v.notProvided().get("worker_liveness").availability()).isEqualTo("NOT_APPLICABLE");
        assertThat(v.notProvided().get("kafka_consumer_lag").availability()).isEqualTo("NOT_APPLICABLE");
        assertThat(v.configuration().reconciliationPerformedBy()).isEqualTo("REQUEST");
    }

    @Test
    void notificationsThatExistAreReportedEvenWhenThisInstanceNoLongerWritesThem() throws Exception {
        var v = view(ProcessingMode.SYNCHRONOUS, NotificationMode.NONE, 2, 3);
        assertThat(v.outbox().availability()).isEqualTo("AVAILABLE");
        assertThat(v.outbox().pending()).isEqualTo(2);
        assertThat(v.outbox().published()).isEqualTo(3);
        assertThat(v.outbox().reason()).contains("written earlier");
        assertThat(v.parkedNotifications().byRecovery()).containsKeys("NOT_ENROLLED", "SCHEDULED", "LEASED",
                "RECOVERED", "MANUAL_REVIEW");
        assertThat(v.notProvided().get("kafka_consumer_lag").availability()).isEqualTo("UNAVAILABLE");
    }

    @Test
    void withNotificationsEnabledZeroIsARealZero() throws Exception {
        var v = view(ProcessingMode.SYNCHRONOUS, NotificationMode.OUTBOX, 0, 0);
        assertThat(v.configuration().notificationMode()).isEqualTo("OUTBOX");
        assertThat(v.outbox().availability()).isEqualTo("AVAILABLE");
        assertThat(v.outbox().reason()).isNull();
        assertThat(v.outbox().pending()).isZero();
        assertThat(v.outbox().oldestPendingSince()).isNull();
        assertThat(v.notificationProcessing().processed().total()).isZero();
        assertThat(v.parkedNotifications().parkedEver()).isZero();
        assertThat(v.parkedNotifications().unresolved()).isZero();
        assertThat(v.notProvided().get("worker_liveness").availability()).isEqualTo("UNAVAILABLE");
    }

    @Test
    void asynchronousProcessingNamesWorkersAndNeverClaimsToKnowTheirHealth() throws Exception {
        var v = view(ProcessingMode.ASYNCHRONOUS, NotificationMode.OUTBOX, 1, 4);
        assertThat(v.configuration().reconciliationPerformedBy()).isEqualTo("WORKERS_AND_SWEEPER");
        assertThat(v.notProvided().get("worker_liveness").availability()).isEqualTo("UNAVAILABLE");
        assertThat(v.notProvided().get("throughput").availability()).isEqualTo("UNAVAILABLE");
        assertThat(v.notProvided().get("history").availability()).isEqualTo("UNAVAILABLE");
        assertThat(v.notProvided().values()).allSatisfy(m -> assertThat(m.reason()).isNotBlank());
    }
}
