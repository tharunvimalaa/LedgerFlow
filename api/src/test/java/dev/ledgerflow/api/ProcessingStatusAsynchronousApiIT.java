package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.events.EventCodec;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.LedgerEvent;
import dev.ledgerflow.persistence.ConsumerFailureRepository;
import dev.ledgerflow.persistence.FailureCategory;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.NotificationProcessor.Delivery;
import dev.ledgerflow.persistence.OutboxRepository;
import dev.ledgerflow.persistence.RecoveryRepository;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.test.context.TestPropertySource;
import tools.jackson.databind.JsonNode;

/**
 * Stage 3B (ADR-0025): the processing status with notifications on. Nothing here fabricates infrastructure state:
 * notifications come from the unchanged write endpoints; publication goes through the real
 * {@link OutboxRepository#claim claim}/{@link OutboxRepository#markPublished markPublished} (the relay's own calls,
 * with no Kafka: the real relay and worker are proven end to end by AsynchronousPipelineIT); consumption is the real
 * {@link NotificationProcessor}; parking and recovery are the real repositories. A dedicated consumer group keeps
 * the group-wide recovery enrolment from touching any other suite's rows.
 */
@TestPropertySource(properties = {"ledgerflow.notifications.mode=outbox", "ledgerflow.processing.mode=asynchronous",
        "ledgerflow.status.consumer-group=" + ProcessingStatusAsynchronousApiIT.GROUP})
class ProcessingStatusAsynchronousApiIT extends ApiTestSupport {

    static final String GROUP = "api-it-status";
    private static final UUID TOPIC_ID = UUID.randomUUID();
    private static final AtomicLong OFFSETS = new AtomicLong();

    private final OutboxRepository outbox = new OutboxRepository(RUNTIME);
    private final ConsumerFailureRepository failures = new ConsumerFailureRepository(RUNTIME);
    private final RecoveryRepository recovery = new RecoveryRepository(RUNTIME);
    private final NotificationProcessor processor = new NotificationProcessor(GROUP,
            new DataSourceTransactionManager(RUNTIME_DATA_SOURCE), RUNTIME, Clock.systemUTC(),
            NotificationProcessor.Limits.defaults());

    private JsonNode status(TenantId t) {
        Response r = get("/v1/processing/status", t);
        assertThat(r.status()).as(r.body()).isEqualTo(200);
        return r.json();
    }

    private static List<String> keysOf(JsonNode node) {
        List<String> keys = new ArrayList<>();
        node.propertyNames().forEach(keys::add);
        return keys;
    }

    private List<Delivery> deliveries(TenantId t) {
        return outbox.findByTenant(t).stream()
                .map(e -> new Delivery(e.topic(), TOPIC_ID, 0, OFFSETS.incrementAndGet(),
                        e.partitionKey().getBytes(StandardCharsets.UTF_8), e.payload(), 1))
                .toList();
    }

    /** The relay's own steps, minus Kafka: claim, then mark this tenant's rows published; hand the rest back. */
    private int publish(TenantId t) {
        int published = 0;
        // Oldest first and bounded per call, so keep claiming until nothing is due. Other tenants' rows are handed
        // straight back (due again in a second), so the loop ends once only those remain.
        for (List<OutboxRepository.Claim> claims = outbox.claim(1_000, Duration.ofMinutes(5)); !claims.isEmpty();
             claims = outbox.claim(1_000, Duration.ofMinutes(5))) {
            for (OutboxRepository.Claim c : claims) {
                if (c.tenantId().equals(t)) {
                    assertThat(outbox.markPublished(c.eventId(), c.leaseToken(), 0, OFFSETS.incrementAndGet())).isTrue();
                    published++;
                } else {
                    outbox.release(c.eventId(), c.leaseToken(), Duration.ofSeconds(1), "released: not this test's tenant");
                }
            }
        }
        return published;
    }

    @Test
    void anEmptyTenantHasMeasuredZerosEverywhereAndEveryRecoveryBucket() {
        JsonNode s = status(tenant());
        JsonNode config = s.get("configuration");
        assertThat(config.get("processing_mode").asString()).isEqualTo("ASYNCHRONOUS");
        assertThat(config.get("notification_mode").asString()).isEqualTo("OUTBOX");
        assertThat(config.get("reconciliation_performed_by").asString()).isEqualTo("WORKERS_AND_SWEEPER");
        assertThat(config.get("consumer_group").asString()).isEqualTo(GROUP);

        assertThat(s.get("reconciliation_backlog").get("total").asLong()).isZero();
        JsonNode box = s.get("outbox");
        assertThat(box.get("availability").asString()).isEqualTo("AVAILABLE");
        assertThat(box.get("reason").isNull()).isTrue();
        for (String f : List.of("pending", "leased", "retrying", "published")) {
            assertThat(box.get(f).isNumber()).as(f + " is a number: a real zero").isTrue();
            assertThat(box.get(f).asLong()).isZero();
        }
        assertThat(box.get("oldest_pending_since").isNull()).isTrue();
        assertThat(box.get("last_published_at").isNull()).isTrue();
        JsonNode done = s.get("notification_processing");
        assertThat(done.get("availability").asString()).isEqualTo("AVAILABLE");
        assertThat(done.get("processed").get("total").asLong()).isZero();
        assertThat(done.get("published_not_processed").asLong()).isZero();
        assertThat(done.get("last_processed_at").isNull()).isTrue();
        JsonNode parked = s.get("parked_notifications");
        assertThat(parked.get("availability").asString()).isEqualTo("AVAILABLE");
        assertThat(parked.get("parked_ever").asLong()).isZero();
        assertThat(parked.get("unresolved").asLong()).isZero();
        assertThat(parked.get("recovered").asLong()).isZero();
        assertThat(keysOf(parked.get("by_recovery"))).containsExactly("NOT_ENROLLED", "SCHEDULED", "LEASED", "RECOVERED",
                "MANUAL_REVIEW");
        parked.get("by_recovery").forEach(v -> assertThat(v.asLong()).isZero());
        assertThat(s.get("not_provided").get("worker_liveness").get("availability").asString()).isEqualTo("UNAVAILABLE");
        assertThat(s.get("not_provided").get("kafka_consumer_lag").get("availability").asString()).isEqualTo("UNAVAILABLE");
        assertThat(s.get("not_provided").get("throughput").get("availability").asString()).isEqualTo("UNAVAILABLE");
    }

    @Test
    void theStatusFollowsAnAcceptedWorkItemThroughPublicationAndProcessingWithoutDoubleCounting() {
        TenantId t = tenant();
        assertThat(post("/v1/invoices", t, invoice("inv-1", 1_000)).status()).isEqualTo(201);
        assertThat(post("/v1/payment-events", t, payment("e1", "pay-1", "inv-1", 1_000)).status()).isEqualTo(202);

        JsonNode accepted = status(t);
        assertThat(accepted.get("outbox").get("pending").asLong()).as("invoice + payment notifications").isEqualTo(2);
        assertThat(accepted.get("outbox").get("published").asLong()).isZero();
        assertThat(accepted.get("outbox").get("oldest_pending_since").isNull()).isFalse();
        assertThat(accepted.get("outbox").get("last_published_at").isNull()).isTrue();
        assertThat(accepted.get("notification_processing").get("published_not_processed").asLong())
                .as("not published yet, so not 'published and unprocessed'").isZero();
        assertThat(accepted.get("reconciliation_backlog").get("total").asLong()).as("the payment awaits a worker").isEqualTo(1);
        assertThat(accepted.get("reconciliation_backlog").get("oldest_since").isNull()).isFalse();
        assertThat(get("/v1/payments", t).json().get("items").get(0).get("reconciliation_state").asString())
                .as("the financial state agrees: not reconciled yet").isNotEqualTo("RECONCILED");

        assertThat(publish(t)).isEqualTo(2);
        JsonNode published = status(t);
        assertThat(published.get("outbox").get("pending").asLong()).isZero();
        assertThat(published.get("outbox").get("published").asLong()).isEqualTo(2);
        assertThat(published.get("outbox").get("oldest_pending_since").isNull()).isTrue();
        assertThat(published.get("outbox").get("last_published_at").isNull()).isFalse();
        assertThat(published.get("notification_processing").get("published_not_processed").asLong()).isEqualTo(2);
        assertThat(published.get("notification_processing").get("processed").get("total").asLong()).isZero();
        assertThat(published.get("reconciliation_backlog").get("total").asLong()).as("still unreconciled").isEqualTo(1);

        List<Delivery> deliveries = deliveries(t);
        assertThat(deliveries).hasSize(2);
        for (Delivery d : deliveries) {
            processor.process(d);
        }
        JsonNode processed = status(t);
        JsonNode counts = processed.get("notification_processing");
        assertThat(counts.get("processed").get("total").asLong()).isEqualTo(2);
        assertThat(counts.get("processed").get("invoice_created").asLong()).isEqualTo(1);
        assertThat(counts.get("processed").get("payment_received").asLong()).isEqualTo(1);
        assertThat(counts.get("published_not_processed").asLong()).isZero();
        assertThat(counts.get("last_processed_at").isNull()).isFalse();
        assertThat(processed.get("reconciliation_backlog").get("total").asLong()).as("the worker reconciled it").isZero();
        assertThat(get("/v1/payments", t).json().get("items").get(0).get("reconciliation_state").asString())
                .isEqualTo("RECONCILED");

        // A duplicate delivery (Kafka is at-least-once) is acknowledged without a second effect or a second count.
        for (Delivery d : deliveries) {
            processor.process(d);
        }
        assertThat(status(t).get("notification_processing").get("processed").get("total").asLong()).isEqualTo(2);
        assertThat(count("outbox", t)).isEqualTo(2);
    }

    @Test
    void parkedNotificationsAreCountedByTheirRecoveryStatusForTheirOwnTenantOnly() {
        TenantId a = tenant();
        TenantId b = tenant();
        post("/v1/invoices", a, invoice("inv-1", 500));
        post("/v1/payment-events", a, payment("e1", "pay-1", "inv-1", 500));
        post("/v1/payment-events", a, payment("e2", "pay-2", "inv-1", 100));
        post("/v1/payment-events", b, payment("e1", "pay-1", "inv-1", 500));
        publish(a);

        List<Delivery> mine = deliveries(a).stream().filter(d -> d.topic().contains("payment")).toList();
        assertThat(mine).hasSize(2);
        List<UUID> failedIds = new ArrayList<>();
        for (Delivery d : mine) {
            LedgerEvent claimed = EventCodec.parse(EventType.PAYMENT_RECEIVED, d.key(), d.value());
            UUID id = failures.recordFailure(GROUP, d.topic(), d.topicId(), d.partition(), d.offset(), d.key(), d.value(),
                    claimed);
            failures.recordAttempt(id, FailureCategory.PROCESSING_FAILED, null, "staged by the status IT", 1);
            failures.park(id, FailureCategory.PROCESSING_FAILED, claimed.eventId(), "staged by the status IT");
            failedIds.add(id);
        }

        JsonNode parked = status(a).get("parked_notifications");
        assertThat(parked.get("parked_ever").asLong()).isEqualTo(2);
        assertThat(parked.get("unresolved").asLong()).as("parked and not recovered: needs attention").isEqualTo(2);
        assertThat(parked.get("recovered").asLong()).isZero();
        assertThat(parked.get("by_recovery").get("NOT_ENROLLED").asLong()).isEqualTo(2);
        assertThat(status(a).get("notification_processing").get("published_not_processed").asLong())
                .as("parked is not processed; it stays visible here too").isEqualTo(3);
        JsonNode other = status(b).get("parked_notifications");
        assertThat(other.get("parked_ever").asLong()).as("another tenant sees none of it").isZero();
        assertThat(status(b).get("notification_processing").get("published_not_processed").asLong()).isZero();

        assertThat(recovery.enroll(GROUP, 100)).isEqualTo(2);
        parked = status(a).get("parked_notifications");
        assertThat(parked.get("by_recovery").get("SCHEDULED").asLong()).isEqualTo(2);
        assertThat(parked.get("by_recovery").get("NOT_ENROLLED").asLong()).isZero();

        List<RecoveryRepository.Claim> claims = recovery.claim(GROUP, 2, Duration.ofMinutes(5), "api-it");
        assertThat(claims).hasSize(2);
        assertThat(status(a).get("parked_notifications").get("by_recovery").get("LEASED").asLong()).isEqualTo(2);

        // The database refuses RECOVERED without a processed marker: the same notification, redelivered at a new
        // offset, is processed for real first (as a later delivery would be), then recovery finds it complete.
        Delivery redelivered = mine.get(0);
        processor.process(new Delivery(redelivered.topic(), redelivered.topicId(), 0, OFFSETS.incrementAndGet(),
                redelivered.key(), redelivered.value(), 1));
        UUID recoveredRecord = claims.stream().map(RecoveryRepository.Claim::id)
                .filter(id -> id.equals(failedIds.get(0))).findFirst().orElseThrow();
        RecoveryRepository.Claim recoveredClaim = claims.stream().filter(c -> c.id().equals(recoveredRecord)).findFirst()
                .orElseThrow();
        RecoveryRepository.Claim exhaustedClaim = claims.stream().filter(c -> !c.id().equals(recoveredRecord)).findFirst()
                .orElseThrow();
        assertThat(recovery.complete(recoveredClaim.id(), recoveredClaim.token(),
                RecoveryRepository.Completion.ALREADY_COMPLETE, "api-it", "staged")).isTrue();
        assertThat(recovery.exhaust(exhaustedClaim.id(), exhaustedClaim.token(), FailureCategory.PROCESSING_FAILED, null,
                "staged", "api-it")).isTrue();
        parked = status(a).get("parked_notifications");
        assertThat(parked.get("parked_ever").asLong()).as("recovered ones stay in the history").isEqualTo(2);
        assertThat(parked.get("recovered").asLong()).isEqualTo(1);
        assertThat(parked.get("unresolved").asLong()).as("only the manual-review one still needs attention").isEqualTo(1);
        assertThat(parked.get("by_recovery").get("RECOVERED").asLong()).isEqualTo(1);
        assertThat(parked.get("by_recovery").get("MANUAL_REVIEW").asLong()).isEqualTo(1);
        assertThat(parked.get("by_recovery").get("LEASED").asLong()).isZero();
        long sum = 0;
        for (JsonNode v : parked.get("by_recovery")) {
            sum += v.asLong();
        }
        assertThat(sum).as("the buckets partition the parked total").isEqualTo(parked.get("parked_ever").asLong());
        assertThat(status(b).get("parked_notifications").get("parked_ever").asLong()).isZero();
    }

    @Test
    void theAsynchronousExampleHasTheShapeOfARealResponseWithParkedWork() throws Exception {
        TenantId t = tenant();
        post("/v1/invoices", t, invoice("inv-1", 500));
        post("/v1/payment-events", t, payment("e1", "pay-1", "inv-1", 500));
        publish(t);
        deliveries(t).forEach(processor::process);
        // Mid-flight, like the example: something processed, and something accepted but not yet published.
        post("/v1/payment-events", t, payment("e2", "pay-2", "inv-1", 100));
        OpenApiExamplesIT.assertSameShape(OpenApiExamplesIT.example("/v1/processing/status", "asynchronous"),
                status(t), "asynchronous status");
    }

    /** Claims until nothing is due; hands other tenants' rows back, and returns this tenant's claim(s). */
    private List<OutboxRepository.Claim> claimFor(TenantId t) {
        List<OutboxRepository.Claim> mine = new ArrayList<>();
        for (List<OutboxRepository.Claim> claims = outbox.claim(1_000, Duration.ofMinutes(5)); !claims.isEmpty();
             claims = outbox.claim(1_000, Duration.ofMinutes(5))) {
            for (OutboxRepository.Claim c : claims) {
                if (c.tenantId().equals(t)) {
                    mine.add(c);
                } else {
                    outbox.release(c.eventId(), c.leaseToken(), Duration.ofSeconds(1), "released: not this test's tenant");
                }
            }
        }
        return mine;
    }

    @Test
    void aFirstPublicationAttemptIsLeasedNotRetryingAndOnlyARecordedFailureIsARetry() throws Exception {
        TenantId t = tenant();
        post("/v1/payment-events", t, payment("e1", "pay-1", null, 10));

        JsonNode fresh = status(t).get("outbox");
        assertThat(fresh.get("pending").asLong()).isEqualTo(1);
        assertThat(fresh.get("leased").asLong()).isZero();
        assertThat(fresh.get("retrying").asLong()).isZero();

        List<OutboxRepository.Claim> first = claimFor(t);
        assertThat(first).hasSize(1);
        assertThat(first.get(0).attempts()).as("the claim itself counts the first attempt").isEqualTo(1);
        JsonNode attempting = status(t).get("outbox");
        assertThat(attempting.get("pending").asLong()).isEqualTo(1);
        assertThat(attempting.get("leased").asLong()).as("a publisher holds it").isEqualTo(1);
        assertThat(attempting.get("retrying").asLong()).as("attempts > 0 is not a retry").isZero();

        assertThat(outbox.release(first.get(0).eventId(), first.get(0).leaseToken(), Duration.ofSeconds(1),
                "broker unavailable (staged)")).isTrue();
        JsonNode failed = status(t).get("outbox");
        assertThat(failed.get("pending").asLong()).isEqualTo(1);
        assertThat(failed.get("leased").asLong()).isZero();
        assertThat(failed.get("retrying").asLong()).as("a failed attempt with a recorded error").isEqualTo(1);

        Thread.sleep(1_200);
        List<OutboxRepository.Claim> second = claimFor(t);
        assertThat(second).hasSize(1);
        assertThat(second.get(0).attempts()).isEqualTo(2);
        JsonNode again = status(t).get("outbox");
        assertThat(again.get("leased").asLong()).isEqualTo(1);
        assertThat(again.get("retrying").asLong()).as("still a retry until it publishes").isEqualTo(1);

        assertThat(outbox.markPublished(second.get(0).eventId(), second.get(0).leaseToken(), 0, OFFSETS.incrementAndGet()))
                .isTrue();
        JsonNode done = status(t).get("outbox");
        assertThat(done.get("pending").asLong()).isZero();
        assertThat(done.get("leased").asLong()).isZero();
        assertThat(done.get("retrying").asLong()).as("published rows are not retrying").isZero();
        assertThat(done.get("published").asLong()).isEqualTo(1);
    }

    @Test
    void oneTenantsNotificationsNeverAppearInAnothersStatus() {
        TenantId a = tenant();
        TenantId b = tenant();
        for (int i = 0; i < 3; i++) {
            post("/v1/payment-events", a, payment("e" + i, "pay-" + i, null, 10));
        }
        publish(a);
        assertThat(status(a).get("outbox").get("published").asLong()).isEqualTo(3);
        JsonNode other = status(b);
        assertThat(other.get("outbox").get("pending").asLong()).isZero();
        assertThat(other.get("outbox").get("published").asLong()).isZero();
        assertThat(other.get("reconciliation_backlog").get("total").asLong()).isZero();
    }

    @Test
    void oneSnapshotKeepsTheBlocksConsistentWhileWorkIsBeingAccepted() throws Exception {
        TenantId t = tenant();
        post("/v1/invoices", t, invoice("inv-1", 100_000_000));
        AtomicBoolean done = new AtomicBoolean();
        CompletableFuture<Void> writer = CompletableFuture.runAsync(() -> {
            try {
                for (int i = 0; i < 60; i++) {
                    assertThat(post("/v1/payment-events", t, payment("e" + i, "pay-" + i, "inv-1", 100)).status())
                            .isEqualTo(202);
                }
            } finally {
                done.set(true);
            }
        });
        int checked = 0;
        long lastBacklog = -1;
        while (!done.get() || checked < 5) {
            JsonNode s = status(t);
            long backlog = s.get("reconciliation_backlog").get("total").asLong();
            long pending = s.get("outbox").get("pending").asLong();
            // No worker runs: every accepted payment is backlog and has exactly one pending notification, and
            // the invoice has one. A reader that mixed two moments could not satisfy this.
            assertThat(pending).as("outbox.pending == 1 invoice + backlog: %s", s).isEqualTo(backlog + 1);
            assertThat(backlog).as("the backlog only grows while nothing reconciles").isGreaterThanOrEqualTo(lastBacklog);
            lastBacklog = backlog;
            checked++;
        }
        writer.get(120, TimeUnit.SECONDS);
        JsonNode last = status(t);
        assertThat(last.get("reconciliation_backlog").get("total").asLong()).isEqualTo(60);
        assertThat(last.get("outbox").get("pending").asLong()).isEqualTo(61);
    }
}
