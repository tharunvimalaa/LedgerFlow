package dev.ledgerflow.worker.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.persistence.IngestionResult;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.OutboxRepository;
import dev.ledgerflow.testsupport.DisposableDatabases;
import dev.ledgerflow.worker.outbox.DatabaseSettings;
import dev.ledgerflow.worker.outbox.TcpProxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/**
 * Stage 2D.1 (ADR-0018) on disposable PostgreSQL and Kafka: the poll thread keeps polling while database work is slow
 * or blocked, one partition does not hold back another, nothing buffered or in flight is acknowledged, a completion
 * from an ownership that ended moves no offset (and its late financial commit is harmless), and a stop while a
 * transaction is blocked in the database is bounded and replay-safe. Blocking is a fault-hook barrier or a frozen TCP
 * proxy in front of PostgreSQL ({@link TcpProxy}); no container is paused. Every test ends with both ledger audits.
 */
class SchedulerIT extends ReconciliationTestSupport {

    private static final String TOPIC = EventType.PAYMENT_RECEIVED.topic();

    private static byte[] key(OutboxRepository.Entry e) {
        return e.partitionKey().getBytes(StandardCharsets.UTF_8);
    }

    private static long committedAt(String group, TopicPartition tp) {
        return committed(group).getOrDefault(tp, -1L);
    }

    private static boolean is(ConsumerRecord<byte[], byte[]> r, TopicPartition tp, long offset) {
        return r.topic().equals(tp.topic()) && r.partition() == tp.partition() && r.offset() == offset;
    }

    private static void await(CountDownLatch latch, String what) throws InterruptedException {
        assertThat(latch.await(60, TimeUnit.SECONDS)).as(what).isTrue();
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        try {
            if (!latch.await(120, TimeUnit.SECONDS)) {
                throw new IllegalStateException("test barrier never released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static List<IngestionResult> payments(Database db, TenantId t, int n) {
        List<IngestionResult> out = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            invoice(db, t, "inv-" + i, 100 + i);
            out.add(payment(db, t, "pay-" + i, InvoiceReference.qualified("billing", "inv-" + i), 100 + i));
        }
        return out;
    }

    private static RecordMetadata send(Database db, TenantId t, IngestionResult p, TopicPartition tp) {
        OutboxRepository.Entry e = entry(db, t, p.ingestId());
        return produceTo(tp, key(e), e.payload());
    }

    private static void allReconciledOnce(Database db, String group, TenantId t, List<IngestionResult> pays) {
        assertThat(pays).allSatisfy(p -> assertThat(state(db, t, p.paymentId())).isEqualTo("RECONCILED"));
        assertThat(markers(db, group, t)).hasSize(pays.size());
        assertThat(count(db, "SELECT count(*) FROM allocations")).as("one financial effect each").isEqualTo(pays.size());
        auditsClean(db);
    }

    @Test
    void aBlockedPartitionHoldsBackNeitherOtherPartitionsNorAcknowledgesWhatWaitsBehindIt() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = newGroup();
            List<IngestionResult> pays = payments(db, t, 5);
            TopicPartition blockedTp = new TopicPartition(TOPIC, 2);
            positionAtEnd(group);
            long blockedAt = endOffsets().get(blockedTp);
            CountDownLatch reached = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            ReconciliationConsumer.Faults faults = new ReconciliationConsumer.Faults() {
                @Override
                public void beforeRecord(String consumer, ConsumerRecord<byte[], byte[]> record) {
                }

                @Override
                public void duringRecord(String consumer, ConsumerRecord<byte[], byte[]> r) {
                    if (is(r, blockedTp, blockedAt)) {
                        reached.countDown();
                        awaitUninterruptibly(release);
                    }
                }
            };
            ConsumerSettings settings = settings(group, 1).withScheduling(4, 500, Duration.ofSeconds(2));
            try (ReconciliationWorker worker = ReconciliationWorker.start(config(db, settings), faults)) {
                // Two records on the blocked partition (the second waits behind the first), three elsewhere.
                RecordMetadata first = send(db, t, pays.get(0), blockedTp);
                RecordMetadata behind = send(db, t, pays.get(1), blockedTp);
                List<RecordMetadata> others = List.of(send(db, t, pays.get(2), new TopicPartition(TOPIC, 3)),
                        send(db, t, pays.get(3), new TopicPartition(TOPIC, 4)),
                        send(db, t, pays.get(4), new TopicPartition(TOPIC, 3)));
                assertThat(first.offset()).isEqualTo(blockedAt);
                await(reached, "the first record of the blocked partition is in flight");
                for (RecordMetadata m : others) {
                    TopicPartition tp = new TopicPartition(m.topic(), m.partition());
                    awaitCondition("other partitions acknowledged", Duration.ofSeconds(30),
                            () -> committedAt(group, tp) > m.offset());
                }
                assertThat(pays.subList(2, 5)).allSatisfy(p -> assertThat(state(db, t, p.paymentId())).isEqualTo("RECONCILED"));

                // A negative needs time: longer than the commit interval, with the loop demonstrably running.
                long polls = worker.stats().snapshot().polls();
                long since = System.nanoTime();
                awaitCondition("polling while blocked", Duration.ofSeconds(30), () -> worker.stats().snapshot().polls()
                        > polls + 20 && System.nanoTime() - since > 2 * ReconciliationConsumer.COMMIT_INTERVAL.toNanos());
                assertThat(committedAt(group, blockedTp)).as("neither the in-flight record nor the one buffered behind it "
                        + "is acknowledged").isEqualTo(blockedAt);
                assertThat(state(db, t, pays.get(1).paymentId())).isEqualTo("PENDING_EVALUATION");
                WorkerStats.Snapshot s = worker.stats().snapshot();
                assertThat(s.revoked() + s.lost()).isZero();
                assertThat(s.maxInFlight()).isLessThanOrEqualTo(4);

                release.countDown();
                awaitCondition("the blocked partition acknowledged", Duration.ofSeconds(30),
                        () -> committedAt(group, blockedTp) == behind.offset() + 1);
            }
            allReconciledOnce(db, group, t, pays);
        }
    }

    /**
     * {@code max.poll.interval.ms} is 3 s for this test; one database call hangs for more than twice that (the proxy in
     * front of PostgreSQL stops answering). In 2C/2D.0 the poll thread itself would have waited and the group would
     * have dropped the member; now it keeps polling and nothing is rebalanced.
     */
    @Test
    void aDatabaseCallLongerThanTheMaxPollIntervalCausesNoRebalance() throws Exception {
        try (Database db = new Database(); TcpProxy proxy = new TcpProxy(POSTGRES.getHost(), POSTGRES.getMappedPort(5432))) {
            TenantId t = db.tenant();
            String group = newGroup();
            List<IngestionResult> pays = payments(db, t, 1);
            Duration maxPollInterval = Duration.ofSeconds(3);
            AtomicBoolean froze = new AtomicBoolean();
            ReconciliationConsumer.Faults faults = new ReconciliationConsumer.Faults() {
                @Override
                public void beforeRecord(String consumer, ConsumerRecord<byte[], byte[]> record) {
                }

                @Override
                public void duringRecord(String consumer, ConsumerRecord<byte[], byte[]> r) {
                    if (froze.compareAndSet(false, true)) {
                        proxy.freeze();                       // the processor's next query gets no answer
                    }
                }
            };
            positionAtEnd(group);
            ReconciliationWorker.Config config = new ReconciliationWorker.Config(proxyUrl(proxy, db.name),
                    "ledgerflow_runtime", RUNTIME_PASSWORD, KAFKA.getBootstrapServers(), "it-" + hex(3),
                    settings(group, 1).withScheduling(2, 500, Duration.ofSeconds(1)), DatabaseSettings.defaults());
            Map<String, Object> overrides = Map.of(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, (int) maxPollInterval.toMillis(),
                    ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 500, ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10_000);
            try (ReconciliationWorker worker = ReconciliationWorker.start(config, faults, overrides)) {
                RecordMetadata m = publish(entry(db, t, pays.get(0).ingestId()));
                TopicPartition tp = new TopicPartition(m.topic(), m.partition());
                awaitCondition("a database call is waiting for its answer", Duration.ofSeconds(30),
                        () -> proxy.heldWhileFrozen() > 0);
                long polls = worker.stats().snapshot().polls();
                long since = System.nanoTime();
                awaitCondition("more than twice max.poll.interval.ms", Duration.ofSeconds(30),
                        () -> System.nanoTime() - since > maxPollInterval.multipliedBy(2).plusSeconds(1).toNanos());
                WorkerStats.Snapshot during = worker.stats().snapshot();
                assertThat(during.polls() - polls).as("the poll thread kept polling").isGreaterThan(20);
                assertThat(during.revoked() + during.lost()).as("no rebalance").isZero();
                assertThat(committedAt(group, tp)).as("not acknowledged while in flight").isEqualTo(m.offset());

                proxy.thaw();
                awaitCondition("acknowledged after the slow call", Duration.ofSeconds(30),
                        () -> committedAt(group, tp) == m.offset() + 1);
                WorkerStats.Snapshot s = worker.stats().snapshot();
                assertThat(s.completed()).isEqualTo(1);
                assertThat(s.alreadyComplete()).as("never redelivered").isZero();
                assertThat(s.revoked() + s.lost()).as("no rebalance").isZero();
                assertThat(s.commitFailures()).isZero();
            }
            allReconciledOnce(db, group, t, pays);
        }
    }

    /**
     * Worker A reconciles a payment (its transaction commits) but its completion is held back. Worker B joins: A's
     * partitions are revoked while the record is in flight; A waits its bounded time, commits only the handled prefix
     * and abandons the record. Whoever owns the partition next redelivers it and finds it complete. A's late completion
     * is then discarded: it never advances an offset.
     */
    @Test
    void aRevocationWhileARecordIsInFlightCommitsNoStaleOffsetAndTheLateFinancialCommitIsHarmless() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = newGroup();
            List<IngestionResult> pays = payments(db, t, 1);
            CountDownLatch held = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicReference<String> holder = new AtomicReference<>();
            AtomicReference<TopicPartition> watched = new AtomicReference<>();
            List<Long> commitsByA = new CopyOnWriteArrayList<>();
            ReconciliationConsumer.Faults late = new ReconciliationConsumer.Faults() {
                @Override
                public void beforeRecord(String consumer, ConsumerRecord<byte[], byte[]> record) {
                }

                @Override
                public void beforeCommit(String consumer, Map<TopicPartition, OffsetAndMetadata> offsets) {
                    TopicPartition tp = watched.get();
                    if (tp != null && offsets.containsKey(tp)) {
                        commitsByA.add(offsets.get(tp).offset());
                    }
                }

                @Override
                public void afterRecord(String consumer, ConsumerRecord<byte[], byte[]> r,
                                        NotificationProcessor.Result result) {
                    if (holder.compareAndSet(null, consumer)) {
                        held.countDown();
                        awaitUninterruptibly(release);       // the database work is committed; the completion waits
                    }
                }
            };
            positionAtEnd(group);
            ConsumerSettings settings = settings(group, 1).withScheduling(2, 500, Duration.ofSeconds(1));
            ReconciliationWorker a = ReconciliationWorker.start(config(db, settings), late);
            try {
                RecordMetadata m = publish(entry(db, t, pays.get(0).ingestId()));
                TopicPartition tp = new TopicPartition(m.topic(), m.partition());
                watched.set(tp);
                await(held, "A's database work committed, its completion held back");
                assertThat(markers(db, group, t)).as("the financial effect and its marker are committed").hasSize(1);
                assertThat(committedAt(group, tp)).isEqualTo(m.offset());

                try (ReconciliationWorker b = ReconciliationWorker.start(config(db, settings(group, 1)))) {
                    awaitCondition("A's ownership revoked with the record in flight", Duration.ofSeconds(60),
                            () -> a.stats().snapshot().revoked() > 0 && a.stats().snapshot().abandoned() == 1);
                    assertThat(commitsByA).as("A never committed past its handled prefix while the record was in flight")
                            .allSatisfy(o -> assertThat(o).isLessThanOrEqualTo(m.offset()));

                    release.countDown();                      // A's stale completion arrives now
                    awaitCondition("A discarded its stale completion", Duration.ofSeconds(30),
                            () -> a.stats().snapshot().staleCompletions() == 1);
                    awaitCondition("acknowledged by the partition's current owner", Duration.ofSeconds(60),
                            () -> committedAt(group, tp) == m.offset() + 1);
                    long completed = a.stats().snapshot().completed() + b.stats().snapshot().completed();
                    long found = a.stats().snapshot().alreadyComplete() + b.stats().snapshot().alreadyComplete();
                    assertThat(completed).as("one financial effect").isEqualTo(1);
                    assertThat(found).as("the redelivery found it complete").isGreaterThanOrEqualTo(1);
                }
            } finally {
                release.countDown();
                a.close();
            }
            allReconciledOnce(db, group, t, pays);
        }
    }

    /**
     * The second of three records is blocked in the database (the proxy stops answering) when the worker is closed.
     * The close is bounded: the consumer waits its shutdown timeout, commits only the handled prefix, closes, and the
     * worker aborts the blocked connection. No consumer or executor thread survives. A new worker (direct connection)
     * then reconciles everything exactly once.
     */
    @Test
    void closingWhileBlockedInTheDatabaseIsBoundedAndReplaySafe() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = newGroup();
            List<IngestionResult> pays = payments(db, t, 3);
            TopicPartition tp = new TopicPartition(TOPIC, 6);
            positionAtEnd(group);
            long firstAt = endOffsets().get(tp);
            ReconciliationWorker.Config config;
            try (TcpProxy proxy = new TcpProxy(POSTGRES.getHost(), POSTGRES.getMappedPort(5432))) {
                ReconciliationConsumer.Faults faults = new ReconciliationConsumer.Faults() {
                    @Override
                    public void beforeRecord(String consumer, ConsumerRecord<byte[], byte[]> record) {
                    }

                    @Override
                    public void duringRecord(String consumer, ConsumerRecord<byte[], byte[]> r) {
                        if (is(r, tp, firstAt + 1)) {
                            proxy.freeze();
                        }
                    }
                };
                // shutdown 2 s, requests 1 s: the worker waits 5 s per phase (ConsumerSettings.stopBound).
                ConsumerSettings settings = new ConsumerSettings(group, 1, 50, Duration.ofMillis(100),
                        Duration.ofMillis(50), Duration.ofMillis(500), Duration.ofSeconds(2),
                        new NotificationProcessor.Limits(3, 2, 10), 2, 500, Duration.ofSeconds(1));
                config = new ReconciliationWorker.Config(proxyUrl(proxy, db.name), "ledgerflow_runtime",
                        RUNTIME_PASSWORD, KAFKA.getBootstrapServers(), "it-" + hex(3), settings,
                        DatabaseSettings.defaults());
                ReconciliationWorker worker = ReconciliationWorker.start(config, faults);
                for (IngestionResult p : pays) {
                    send(db, t, p, tp);
                }
                awaitCondition("the first reconciled, the second blocked in the database", Duration.ofSeconds(30),
                        () -> markers(db, group, t).size() == 1 && proxy.heldWhileFrozen() > 0);
                awaitCondition("the first acknowledged", Duration.ofSeconds(30), () -> committedAt(group, tp) == firstAt + 1);

                long start = System.nanoTime();
                worker.close();
                Duration took = Duration.ofNanos(System.nanoTime() - start);
                assertThat(took).as("bounded by two stop phases").isLessThan(settings.stopBound().multipliedBy(2)
                        .plusSeconds(3));
                assertThat(worker.isTerminated()).as("no consumer or executor thread alive").isTrue();
                String prefix = "reconciler-" + config.name() + "-";
                assertThat(Thread.getAllStackTraces().keySet()).filteredOn(th -> th.getName().startsWith(prefix)
                        && th.isAlive()).isEmpty();
                assertThat(committedAt(group, tp)).as("only the handled prefix").isEqualTo(firstAt + 1);
                assertThat(worker.stats().snapshot().abandoned()).isEqualTo(1);
            }                                                 // the proxy closes: nothing held is ever delivered
            try (ReconciliationWorker restarted = ReconciliationWorker.start(config(db, settings(group, 1)))) {
                awaitCondition("replayed from the handled prefix", Duration.ofSeconds(60),
                        () -> committedAt(group, tp) == firstAt + 3);
                assertThat(restarted.stats().snapshot().completed() + restarted.stats().snapshot().alreadyComplete())
                        .as("the two unacknowledged records, nothing before them").isEqualTo(2);
            }
            allReconciledOnce(db, group, t, pays);
        }
    }

    /** A fault-injecting proxy's URL, registered with and checked by the isolation guard (it forwards to POSTGRES). */
    private static String proxyUrl(TcpProxy proxy, String database) {
        DisposableDatabases.registerForwarder(proxy.port(), POSTGRES.getMappedPort(5432));
        return DisposableDatabases.requireDisposable("worker via proxy",
                "jdbc:postgresql://127.0.0.1:" + proxy.port() + "/" + database);
    }
}
