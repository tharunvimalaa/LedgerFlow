package dev.ledgerflow.worker.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.events.EventCodec;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.LedgerEvent;
import dev.ledgerflow.events.LedgerTopics;
import dev.ledgerflow.events.PartitionKeys;
import dev.ledgerflow.persistence.OutboxRepository;
import dev.ledgerflow.persistence.OutboxRepository.Claim;
import dev.ledgerflow.persistence.OutboxRepository.Entry;
import dev.ledgerflow.persistence.OutboxRepository.Status;
import dev.ledgerflow.worker.outbox.OutboxPublisher.BatchReport;
import dev.ledgerflow.worker.outbox.PublisherFaults.Point;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Stage 2B, the relay against real PostgreSQL and real Kafka (ADR-0014). Crashes are simulated with
 * {@link PublisherFaults} hooks at fixed points, and lease expiry is awaited as a database condition, so the
 * interleavings do not depend on timing.
 */
class OutboxPublisherIT extends WorkerTestSupport {

    Database db;
    TenantId tenant;

    @BeforeEach
    void setUp() {
        db = new Database();
        tenant = db.tenant();
    }

    @AfterEach
    void tearDown() {
        db.close();
    }

    static final class SimulatedCrash extends RuntimeException {
        private static final long serialVersionUID = 1L;

        SimulatedCrash(Point point) {
            super("simulated crash at " + point);
        }
    }

    static PublisherFaults crashAt(Point at) {
        return (point, claim) -> {
            if (point == at) {
                throw new SimulatedCrash(point);
            }
        };
    }

    List<ConsumerRecord<byte[], byte[]>> allPublished() {
        return Stream.of(EventType.values()).flatMap(t -> published(t, tenant).stream()).toList();
    }

    static String eventId(ConsumerRecord<byte[], byte[]> r) {
        EventType type = r.topic().equals(EventType.INVOICE_CREATED.topic()) ? EventType.INVOICE_CREATED
                : EventType.PAYMENT_RECEIVED;
        return EventCodec.parse(type, r.key(), r.value()).eventId().toString();
    }

    /** Short lease for publishers that are about to "crash": it must expire within the test. */
    static PublisherSettings shortLease() {
        return settings(50, Duration.ofSeconds(3), Duration.ofSeconds(1), Duration.ofSeconds(1));
    }

    @Test
    void publishesEveryPendingNotificationAndRecordsItsKafkaCoordinates() {
        List<UUID> ids = db.notifications(tenant, 6);                       // 6 invoice.created + 6 payment.received
        assertThat(ids).hasSize(12);
        try (OutboxPublisher p = publisher("p1", db, healthy(100))) {
            assertThat(p.publishBatch()).isEqualTo(new BatchReport(12, 12, 0, 0, 0));
            assertThat(p.publishBatch()).isEqualTo(BatchReport.EMPTY);
        }
        List<ConsumerRecord<byte[], byte[]>> records = allPublished();
        assertThat(records).hasSize(12);
        for (ConsumerRecord<byte[], byte[]> r : records) {
            LedgerEvent event = EventCodec.parse(r.topic().equals(EventType.INVOICE_CREATED.topic())
                    ? EventType.INVOICE_CREATED : EventType.PAYMENT_RECEIVED, r.key(), r.value());
            Entry row = db.row(event.eventId());
            assertThat(row.status()).isEqualTo(Status.PUBLISHED);
            assertThat(row.attempts()).isOne();
            assertThat(row.leaseToken()).isNull();
            assertThat(r.value()).isEqualTo(row.payload());
            assertThat(new String(r.key(), StandardCharsets.UTF_8)).isEqualTo(row.partitionKey());
            assertThat(r.topic()).isEqualTo(row.topic());
            assertThat(r.partition()).isEqualTo(row.publishedPartition())
                    .isEqualTo(PartitionKeys.partitionFor(row.partitionKey(), LedgerTopics.PARTITIONS));
            assertThat(r.offset()).isEqualTo(row.publishedOffset());
        }
        assertThat(records).extracting(OutboxPublisherIT::eventId).doesNotHaveDuplicates()
                .containsExactlyInAnyOrderElementsOf(ids.stream().map(UUID::toString).toList());
        assertThat(db.outbox.summary().pending()).isZero();
    }

    @Test
    void twoConcurrentPublishersShareTheBacklogWithoutEverHoldingTheSameRow() throws Exception {
        List<UUID> ids = db.notifications(tenant, 30);                      // 60 rows
        CyclicBarrier start = new CyclicBarrier(2);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try (OutboxPublisher a = publisher("a", db, healthy(7)); OutboxPublisher b = publisher("b", db, healthy(7))) {
            List<Future<Integer>> futures = new ArrayList<>();
            for (OutboxPublisher p : List.of(a, b)) {
                futures.add(pool.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    int published = 0;
                    for (BatchReport r = p.publishBatch(); r.claimed() > 0; r = p.publishBatch()) {
                        assertThat(r.lost()).isZero();
                        published += r.published();
                    }
                    return published;
                }));
            }
            int total = 0;
            for (Future<Integer> f : futures) {
                total += f.get(120, TimeUnit.SECONDS);
            }
            assertThat(total).isEqualTo(ids.size());
        } finally {
            pool.shutdownNow();
        }
        // Each row was claimed exactly once (one attempt) and reached Kafka exactly once.
        assertThat(db.outbox.findByTenant(tenant)).extracting(Entry::attempts).containsOnly(1);
        assertThat(allPublished()).extracting(OutboxPublisherIT::eventId).hasSize(ids.size()).doesNotHaveDuplicates();
    }

    @Test
    void anUnreachableBrokerLeavesEveryNotificationPendingAndRecoverable() throws IOException {
        List<UUID> ids = db.notifications(tenant, 2);
        String nowhere;
        try (ServerSocket s = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
            nowhere = "127.0.0.1:" + s.getLocalPort();                        // closed again: nothing listens there
        }
        PublisherSettings fast = settings(50, Duration.ofSeconds(5), Duration.ofMillis(500), Duration.ofSeconds(1));
        try (OutboxPublisher down = new OutboxPublisher("down", db.outbox, producer(fast, nowhere), fast)) {
            BatchReport report = down.publishBatch();
            assertThat(report.claimed()).isEqualTo(4);
            assertThat(report.retried()).isEqualTo(4);
            assertThat(report.published()).isZero();
        }
        for (UUID id : ids) {
            Entry row = db.row(id);
            assertThat(row.status()).isEqualTo(Status.PENDING);
            assertThat(row.leaseToken()).isNull();
            assertThat(row.attempts()).isOne();
            assertThat(row.lastError()).isNotBlank();
            assertThat(row.nextAttemptAt()).isAfter(row.createdAt());
        }
        assertThat(db.outbox.summary().retrying()).isEqualTo(4);
        assertThat(allPublished()).isEmpty();

        // Once the broker is reachable (a publisher with the right address) and the backoff has passed, all go out.
        db.awaitDatabaseTimePast(ids.stream().map(db::row).map(Entry::nextAttemptAt).max(java.util.Comparator.naturalOrder())
                .orElseThrow());
        try (OutboxPublisher up = publisher("up", db, healthy(50))) {
            assertThat(up.publishBatch().published()).isEqualTo(4);
        }
        assertThat(db.outbox.findByTenant(tenant)).allSatisfy(row -> {
            assertThat(row.status()).isEqualTo(Status.PUBLISHED);
            assertThat(row.attempts()).isEqualTo(2);
        });
        assertThat(allPublished()).hasSize(4);
    }

    @Test
    void aCrashAfterClaimingAndBeforePublishingIsPublishedOnceTheLeaseExpires() {
        List<UUID> ids = db.notifications(tenant, 2);
        try (OutboxPublisher crashing = publisher("crashing", db, shortLease(), crashAt(Point.CLAIMED))) {
            assertThatThrownBy(crashing::publishBatch).isInstanceOf(SimulatedCrash.class);
        }
        List<Entry> leased = ids.stream().map(db::row).toList();
        assertThat(leased).allSatisfy(row -> {
            assertThat(row.leaseToken()).isNotNull();
            assertThat(row.status()).isEqualTo(Status.PENDING);
        });
        assertThat(allPublished()).as("nothing was sent").isEmpty();
        try (OutboxPublisher survivor = publisher("survivor", db, healthy(50))) {
            assertThat(survivor.publishBatch()).as("the leases are still live").isEqualTo(BatchReport.EMPTY);
            db.awaitDatabaseTimePast(leased.stream().map(Entry::leaseExpiresAt).max(java.util.Comparator.naturalOrder())
                    .orElseThrow());
            assertThat(survivor.publishBatch().published()).isEqualTo(4);
        }
        assertThat(allPublished()).extracting(OutboxPublisherIT::eventId).hasSize(4).doesNotHaveDuplicates();
        assertThat(db.outbox.findByTenant(tenant)).extracting(Entry::attempts).containsOnly(2);
    }

    @Test
    void aCrashAfterTheAcknowledgmentRedeliversTheSameIdentityAndBytes() {
        UUID id = db.notifications(tenant, 1).getFirst();                   // the invoice.created row is first
        try (OutboxPublisher crashing = new OutboxPublisher("crashing", db.outbox,
                producer(shortLease(), KAFKA.getBootstrapServers()),
                new PublisherSettings(1, Duration.ofSeconds(3), Duration.ofSeconds(1), Duration.ofSeconds(1),
                        Duration.ofMillis(20), Duration.ofMillis(100), Duration.ofSeconds(1), Duration.ofSeconds(5)),
                crashAt(Point.ACKNOWLEDGED))) {
            assertThatThrownBy(crashing::publishBatch).isInstanceOf(SimulatedCrash.class);
        }
        Entry afterCrash = db.row(id);
        assertThat(afterCrash.status()).as("acknowledged by Kafka, never marked").isEqualTo(Status.PENDING);
        assertThat(published(EventType.INVOICE_CREATED, tenant)).hasSize(1);

        db.awaitDatabaseTimePast(afterCrash.leaseExpiresAt());
        try (OutboxPublisher survivor = publisher("survivor", db, healthy(1))) {
            BatchReport report = survivor.publishBatch();
            assertThat(report.published()).isOne();
            assertThat(report.claimed()).isOne();
        }
        List<ConsumerRecord<byte[], byte[]>> copies = published(EventType.INVOICE_CREATED, tenant);
        assertThat(copies).hasSize(2);
        assertThat(copies.get(0).value()).isEqualTo(copies.get(1).value()).isEqualTo(afterCrash.payload());
        assertThat(copies.get(0).key()).isEqualTo(copies.get(1).key());
        assertThat(copies.get(0).partition()).isEqualTo(copies.get(1).partition());
        assertThat(eventId(copies.get(0))).isEqualTo(eventId(copies.get(1))).isEqualTo(id.toString());
        Entry published = db.row(id);
        assertThat(published.status()).isEqualTo(Status.PUBLISHED);
        assertThat(published.attempts()).isEqualTo(2);
        assertThat(published.publishedOffset()).isEqualTo(copies.get(1).offset());
    }

    @Test
    void aStalePublisherCannotOverwriteTheNewHoldersPublication() throws Exception {
        UUID id = db.notifications(tenant, 1).getFirst();
        CountDownLatch staleAcked = new CountDownLatch(1);
        CountDownLatch takenOver = new CountDownLatch(1);
        AtomicReference<Claim> staleClaim = new AtomicReference<>();
        // The stale publisher stops right after Kafka acknowledged its send, until another publisher took over.
        PublisherFaults pause = (point, claim) -> {
            if (point == Point.ACKNOWLEDGED) {
                staleClaim.set(claim);
                staleAcked.countDown();
                try {
                    assertThat(takenOver.await(60, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
        };
        PublisherSettings oneRow = new PublisherSettings(1, Duration.ofSeconds(3), Duration.ofSeconds(1),
                Duration.ofSeconds(1), Duration.ofMillis(20), Duration.ofMillis(100), Duration.ofSeconds(1),
                Duration.ofSeconds(5));
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try (OutboxPublisher stale = publisher("stale", db, oneRow, pause);
             OutboxPublisher fresh = publisher("fresh", db, healthy(1))) {
            Future<BatchReport> staleRun = pool.submit(stale::publishBatch);
            assertThat(staleAcked.await(60, TimeUnit.SECONDS)).isTrue();
            db.awaitDatabaseTimePast(staleClaim.get().leaseExpiresAt());
            BatchReport freshReport = fresh.publishBatch();
            assertThat(freshReport.published()).isOne();
            Entry freshState = db.row(id);
            takenOver.countDown();

            BatchReport staleReport = staleRun.get(60, TimeUnit.SECONDS);
            assertThat(staleReport.lost()).isOne();
            assertThat(staleReport.published()).isZero();
            assertThat(db.row(id)).usingRecursiveComparison().isEqualTo(freshState);
            assertThat(freshState.status()).isEqualTo(Status.PUBLISHED);
        } finally {
            pool.shutdownNow();
        }
        // Both sends reached Kafka (at least once); both are the same message.
        List<ConsumerRecord<byte[], byte[]>> copies = published(EventType.INVOICE_CREATED, tenant);
        assertThat(copies).hasSize(2);
        assertThat(copies.get(0).value()).isEqualTo(copies.get(1).value());
        assertThat(db.row(id).publishedOffset()).as("the row records the holder's own send")
                .isIn(copies.get(0).offset(), copies.get(1).offset());
    }

    @Test
    void theBackgroundPublisherDrainsTheOutboxAndStopsPromptly() {
        List<UUID> ids = db.notifications(tenant, 15);
        OutboxPublisher p = publisher("background", db, healthy(4));
        p.start();
        try {
            awaitCondition("outbox drained", Duration.ofSeconds(60),
                    () -> db.outbox.findByTenant(tenant).stream().allMatch(e -> e.status() == Status.PUBLISHED));
            // New work arriving while the publisher idles is picked up too.
            UUID late = db.issuing.issue(new dev.ledgerflow.domain.invoice.InvoiceSubmission(tenant, "billing",
                    "inv-late", usd(5), T0, null)).invoice().id();
            UUID lateEvent = db.outbox.findByTenant(tenant).stream().filter(e -> e.recordId().equals(late))
                    .findFirst().orElseThrow().eventId();
            awaitCondition("late notification published", Duration.ofSeconds(60),
                    () -> db.row(lateEvent).status() == Status.PUBLISHED);
        } finally {
            long started = System.nanoTime();
            p.close();
            assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(5));
        }
        assertThat(p.stats().published()).isEqualTo(ids.size() + 1);
        assertThat(allPublished()).extracting(OutboxPublisherIT::eventId).hasSize(ids.size() + 1).doesNotHaveDuplicates();
        assertThatThrownBy(p::start).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void shutdownIsBoundedEvenWhileTheBrokerIsUnreachableAndNothingIsLost() throws IOException {
        List<UUID> ids = db.notifications(tenant, 3);
        String nowhere;
        try (ServerSocket s = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
            nowhere = "127.0.0.1:" + s.getLocalPort();
        }
        PublisherSettings slow = new PublisherSettings(50, Duration.ofSeconds(60), Duration.ofSeconds(20),
                Duration.ofSeconds(20), Duration.ofMillis(20), Duration.ofMillis(100), Duration.ofSeconds(1),
                Duration.ofSeconds(1));
        OutboxPublisher p = new OutboxPublisher("blocked", db.outbox, producer(slow, nowhere), slow);
        p.start();
        awaitCondition("rows claimed", Duration.ofSeconds(30),
                () -> db.outbox.findByTenant(tenant).stream().allMatch(e -> e.leaseToken() != null));
        long started = System.nanoTime();
        p.close();
        // join(1 s) + interrupt + join(1 s) + producer.close(1 s), plus the database calls that give rows back.
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(8));
        for (UUID id : ids) {
            Entry row = db.row(id);
            assertThat(row.status()).isEqualTo(Status.PENDING);   // given back or leased: either way recoverable
        }
        assertThat(db.outbox.summary().pending()).isEqualTo(ids.size());
    }

    @Test
    void theRelayStartsFromConfigurationPublishesAndStops() {
        List<UUID> ids = db.notifications(tenant, 2);
        OutboxRelay.Config config = OutboxRelay.Config.fromEnvironment(Map.of(
                "LEDGERFLOW_DB_URL", jdbcUrl(db.name),
                "LEDGERFLOW_DB_USER", "ledgerflow_runtime",
                "LEDGERFLOW_DB_PASSWORD", RUNTIME_PASSWORD,
                "LEDGERFLOW_KAFKA_BOOTSTRAP", KAFKA.getBootstrapServers(),
                "LEDGERFLOW_RELAY_NAME", "it",
                "LEDGERFLOW_OUTBOX_IDLE_MS", "20"));
        assertThat(config.toString()).doesNotContain(RUNTIME_PASSWORD);
        try (OutboxRelay relay = OutboxRelay.start(config)) {
            awaitCondition("relay published", Duration.ofSeconds(60), () -> relay.summary().pending() == 0);
            assertThat(relay.stats().published()).isEqualTo(ids.size());
        }
        assertThat(allPublished()).hasSize(ids.size());
    }

    @Test
    void theRelayRefusesADatabaseWithoutTheOutbox() {
        OutboxRelay.Config base = OutboxRelay.Config.fromEnvironment(Map.of(
                "LEDGERFLOW_DB_URL", jdbcUrl(db.name), "LEDGERFLOW_DB_PASSWORD", RUNTIME_PASSWORD,
                "LEDGERFLOW_KAFKA_BOOTSTRAP", KAFKA.getBootstrapServers()));
        // The bootstrap administrator's own database has no LedgerFlow schema.
        OutboxRelay.Config noSchema = new OutboxRelay.Config(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(),
                POSTGRES.getPassword(), base.kafkaBootstrap(), "no-schema", base.settings());
        assertThatThrownBy(() -> OutboxRelay.start(noSchema)).hasMessageContaining("apply migration V6");
        assertThat(base.dbUser()).isEqualTo("ledgerflow_runtime");
    }
}
