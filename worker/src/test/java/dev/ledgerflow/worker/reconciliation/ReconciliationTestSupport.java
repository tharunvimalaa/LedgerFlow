package dev.ledgerflow.worker.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.events.EventCodec;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.InvoiceClaim;
import dev.ledgerflow.events.KafkaClientConfigs;
import dev.ledgerflow.events.LedgerTopics;
import dev.ledgerflow.events.PaymentReceived;
import dev.ledgerflow.events.SourceRef;
import dev.ledgerflow.persistence.BusinessPostingAudit;
import dev.ledgerflow.persistence.IngestionResult;
import dev.ledgerflow.persistence.InvoiceIssuanceService;
import dev.ledgerflow.persistence.LedgerAudit;
import dev.ledgerflow.persistence.NotificationMode;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.OutboxRepository;
import dev.ledgerflow.persistence.PaymentIngestionService;
import dev.ledgerflow.persistence.ProcessedEventRepository;
import dev.ledgerflow.persistence.QuarantineRepository;
import dev.ledgerflow.worker.outbox.DatabaseSettings;
import dev.ledgerflow.worker.outbox.OutboxPublisher;
import dev.ledgerflow.worker.outbox.PublisherSettings;
import dev.ledgerflow.worker.outbox.WorkerTestSupport;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * Shared harness of the reconciliation worker ITs (one producer and one admin client on the shared broker for the
 * whole test JVM, closed with it): databases, records, notifications, group offsets and audits.
 */
abstract class ReconciliationTestSupport extends WorkerTestSupport {

    static final Clock CLOCK = Clock.systemUTC();
    static final KafkaProducer<byte[], byte[]> PRODUCER = new KafkaProducer<>(
            KafkaClientConfigs.producer(KAFKA.getBootstrapServers(), "it-reconciliation-producer"));
    static final Admin KAFKA_ADMIN = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()));

    // ---- harness ----------------------------------------------------------------------------------------------

    static String newGroup() {
        return "it-reconciliation-" + hex(4);
    }

    static ConsumerSettings settings(String group, int concurrency) {
        return new ConsumerSettings(group, concurrency, 50, Duration.ofMillis(100), Duration.ofMillis(50),
                Duration.ofMillis(500), Duration.ofSeconds(5), new NotificationProcessor.Limits(3, 2, 10));
    }

    static ReconciliationWorker.Config config(Database db, ConsumerSettings settings) {
        return new ReconciliationWorker.Config(jdbcUrl(db.name), "ledgerflow_runtime", RUNTIME_PASSWORD,
                KAFKA.getBootstrapServers(), "it-" + hex(3), settings, DatabaseSettings.defaults());
    }

    /** Starts a worker for a new group that reads only what is produced from now on. */
    static ReconciliationWorker startWorker(Database db, String group, int concurrency) throws Exception {
        positionAtEnd(group);
        return ReconciliationWorker.start(config(db, settings(group, concurrency)));
    }

    static List<TopicPartition> partitions() {
        List<TopicPartition> out = new ArrayList<>();
        for (EventType type : EventType.values()) {
            for (int p = 0; p < LedgerTopics.PARTITIONS; p++) {
                out.add(new TopicPartition(type.topic(), p));
            }
        }
        return out;
    }

    static Map<TopicPartition, Long> endOffsets() throws Exception {
        Map<TopicPartition, OffsetSpec> spec = new HashMap<>();
        partitions().forEach(tp -> spec.put(tp, OffsetSpec.latest()));
        Map<TopicPartition, Long> out = new HashMap<>();
        KAFKA_ADMIN.listOffsets(spec).all().get(30, TimeUnit.SECONDS).forEach((tp, info) -> out.put(tp, info.offset()));
        return out;
    }

    /**
     * Commits the group's offsets at the current end of every partition (the group has no members yet), stamped with
     * the topic's current incarnation as a worker would have committed them: since ADR-0017 an unstamped offset is
     * not trusted and the worker would replay the topic from its beginning.
     */
    static void positionAtEnd(String group) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        Map<String, UUID> ids = new HashMap<>();
        for (Map.Entry<TopicPartition, Long> e : endOffsets().entrySet()) {
            UUID id = ids.computeIfAbsent(e.getKey().topic(), t -> {
                try {
                    return topicId(t);
                } catch (Exception x) {
                    throw new IllegalStateException(x);
                }
            });
            offsets.put(e.getKey(), new OffsetAndMetadata(e.getValue(), ReconciliationConsumer.metadata(id)));
        }
        KAFKA_ADMIN.alterConsumerGroupOffsets(group, offsets).all().get(30, TimeUnit.SECONDS);
    }

    static Map<TopicPartition, Long> committed(String group) {
        try {
            Map<TopicPartition, Long> out = new HashMap<>();
            KAFKA_ADMIN.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS)
                    .forEach((tp, om) -> out.put(tp, om == null ? -1 : om.offset()));
            return out;
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Waits until the group has acknowledged every record produced so far, on every partition. */
    static void awaitCaughtUp(String group, Duration max) throws Exception {
        Map<TopicPartition, Long> end = endOffsets();
        awaitCondition("group " + group + " caught up to " + end, max, () -> {
            Map<TopicPartition, Long> c = committed(group);
            return end.entrySet().stream().allMatch(e -> c.getOrDefault(e.getKey(), -1L) >= e.getValue());
        });
    }

    static RecordMetadata produce(String topic, byte[] key, byte[] value) {
        try {
            return PRODUCER.send(new ProducerRecord<>(topic, key, value)).get(30, TimeUnit.SECONDS);
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Sends the outbox row's exact key and bytes, as the relay would. */
    static RecordMetadata publish(OutboxRepository.Entry e) {
        return produce(e.topic(), e.partitionKey().getBytes(StandardCharsets.UTF_8), e.payload());
    }

    static OutboxRepository.Entry entry(Database db, TenantId t, UUID recordId) {
        return db.outbox.findByTenant(t).stream().filter(e -> e.recordId().equals(recordId)).findFirst().orElseThrow();
    }

    static PaymentIngestionService ingestOnly(Database db) {
        return new PaymentIngestionService(db.txm, db.jdbc, CLOCK, NotificationMode.OUTBOX);
    }

    static IngestionResult payment(Database db, TenantId t, String ref, InvoiceReference invoice, long amount) {
        return ingestOnly(db).ingest(PaymentSubmission.v1(t, "ledgersim", "evt-" + ref, ref, invoice, usd(amount), T0));
    }

    static InvoiceIssuanceService.Result invoice(Database db, TenantId t, String ref, long amount) {
        return db.issuing.issue(new InvoiceSubmission(t, "billing", ref, usd(amount), T0, null));
    }

    /** Superuser connection to the test's own database (to revoke and restore privileges). */
    static JdbcClient admin(Database db) {
        return JdbcClient.create(new DriverManagerDataSource(jdbcUrl(db.name), POSTGRES.getUsername(),
                POSTGRES.getPassword()));
    }

    static void restoreGrants(Database db) {
        admin(db).sql("SELECT ledgerflow_apply_runtime_grants()").query(Object.class).single();
    }

    static String state(Database db, TenantId t, UUID paymentId) {
        return db.jdbc.sql("SELECT reconciliation_state FROM payments WHERE tenant_id = :t AND id = :id")
                .param("t", t.value()).param("id", paymentId).query(String.class).single();
    }

    static long applied(Database db, TenantId t, UUID paymentId) {
        return db.jdbc.sql("SELECT amount_minor - unapplied_minor FROM payments WHERE tenant_id = :t AND id = :id")
                .param("t", t.value()).param("id", paymentId).query(Long.class).single();
    }

    static long allocated(Database db, TenantId t, String invoiceRef) {
        return db.jdbc.sql("SELECT allocated_minor FROM invoices WHERE tenant_id = :t AND external_ref = :r")
                .param("t", t.value()).param("r", invoiceRef).query(Long.class).single();
    }

    static long count(Database db, String sql) {
        return db.jdbc.sql(sql).query(Long.class).single();
    }

    static List<ProcessedEventRepository.Marker> markers(Database db, String group, TenantId t) {
        return new ProcessedEventRepository(db.jdbc).findByTenant(group, t);
    }

    static void auditsClean(Database db) {
        assertThat(new LedgerAudit(db.jdbc).run().nonZero()).as("ledger audit").isEmpty();
        assertThat(new BusinessPostingAudit(db.jdbc).run().nonZero()).as("business posting audit").isEmpty();
    }

    /** The topic's current Kafka topic id (its incarnation). */
    static UUID topicId(String topic) throws Exception {
        return TopicIdentity.toUuid(KAFKA_ADMIN.describeTopics(List.of(topic)).allTopicNames().get(30, TimeUnit.SECONDS)
                .get(topic).topicId());
    }

    static RecordMetadata produceTo(TopicPartition tp, byte[] key, byte[] value) {
        try {
            return PRODUCER.send(new ProducerRecord<>(tp.topic(), tp.partition(), key, value)).get(30, TimeUnit.SECONDS);
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            throw new IllegalStateException(e);
        }
    }

}
