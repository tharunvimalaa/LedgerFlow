package dev.ledgerflow.events;

import static dev.ledgerflow.events.EventCodecTest.AT;
import static dev.ledgerflow.events.EventCodecTest.HASH;
import static dev.ledgerflow.events.EventCodecTest.TENANT;
import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.events.EventContractException.Reason;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Publishing, receiving, routing, consumer groups, redelivery and contract rejection over a real broker. */
class EventTransportIT {

    private static String bootstrap;
    private static Admin admin;

    @BeforeAll
    static void connect() {
        bootstrap = KafkaHarness.shared().getBootstrapServers();
        admin = KafkaHarness.admin(bootstrap);
    }

    @AfterAll
    static void close() {
        admin.close();
    }

    private static UUID id(int n) {
        return UUID.fromString(String.format("0198a000-0000-7000-8000-%012d", n));
    }

    private static InvoiceCreated invoice(String tenant, int n) {
        return InvoiceCreated.of(TenantId.of(tenant), id(n), HASH, new SourceRef("ledgersim", "inv-" + n), AT);
    }

    private static PaymentReceived payment(int n, SourceRef invoiceOrNull) {
        return PaymentReceived.of(TENANT, id(10_000 + n), HASH, new SourceRef("ledgersim", "pay-" + n), "evt-" + n,
                invoiceOrNull == null ? null : InvoiceClaim.qualified(invoiceOrNull), AT);
    }

    private static LedgerEvent parse(EventType type, ConsumerRecord<byte[], byte[]> r) {
        return EventCodec.parse(type, r.key(), r.value());
    }

    @Test
    void versionedEventsArePublishedAndReceivedOnTheirTopics() throws Exception {
        String invoiceTopic = KafkaHarness.newTopic(admin, "invoice");
        String paymentTopic = KafkaHarness.newTopic(admin, "payment");
        InvoiceCreated inv = invoice("demo-tenant", 1);
        PaymentReceived pay = payment(1, new SourceRef("ledgersim", "inv-1"));
        PaymentReceived orphan = payment(2, null);
        try (var producer = KafkaHarness.producer(bootstrap)) {
            KafkaHarness.send(producer, invoiceTopic, inv);
            KafkaHarness.send(producer, paymentTopic, pay);
            KafkaHarness.send(producer, paymentTopic, orphan);
        }
        try (var c = KafkaHarness.consumer(bootstrap, "g-" + UUID.randomUUID())) {
            c.subscribe(List.of(invoiceTopic, paymentTopic));
            var got = KafkaHarness.drain(c, 3, Duration.ofSeconds(30));
            assertThat(got).hasSize(3);
            Map<String, LedgerEvent> byTopic = new HashMap<>();
            for (var r : got) {
                EventType type = r.topic().equals(invoiceTopic) ? EventType.INVOICE_CREATED : EventType.PAYMENT_RECEIVED;
                LedgerEvent e = parse(type, r);
                byTopic.put(r.topic() + "/" + e.eventId(), e);
            }
            assertThat(byTopic.values()).containsExactlyInAnyOrder(inv, pay, orphan);
        }
    }

    @Test
    void sameKeyAlwaysLandsOnTheSamePartitionInOrderAcrossIndependentProducers() throws Exception {
        String topic = KafkaHarness.newTopic(admin, "routing");
        int keys = 120;
        Map<String, List<UUID>> sent = new HashMap<>();
        try (var p1 = KafkaHarness.producer(bootstrap); var p2 = KafkaHarness.producer(bootstrap)) {
            int seq = 0;
            for (int round = 0; round < 3; round++) {
                for (int k = 0; k < keys; k++) {
                    // Payments that all claim invoice inv-k share one key; each delivery is a distinct record.
                    PaymentReceived e = payment(++seq, new SourceRef("ledgersim", "inv-" + k));
                    KafkaHarness.send(round % 2 == 0 ? p1 : p2, topic, e);   // alternate producers; sends are sequential
                    sent.computeIfAbsent(e.partitionKey(), x -> new ArrayList<>()).add(e.eventId());
                }
            }
        }
        Map<String, Set<Integer>> partitionsPerKey = new HashMap<>();
        Map<String, List<UUID>> received = new HashMap<>();
        try (var c = KafkaHarness.consumer(bootstrap, "g-" + UUID.randomUUID())) {
            c.subscribe(List.of(topic));
            for (var r : KafkaHarness.drain(c, keys * 3, Duration.ofSeconds(60))) {
                PaymentReceived e = (PaymentReceived) parse(EventType.PAYMENT_RECEIVED, r);
                String key = new String(r.key(), StandardCharsets.UTF_8);
                assertThat(r.partition()).as(key).isEqualTo(PartitionKeys.partitionFor(key, LedgerTopics.PARTITIONS));
                partitionsPerKey.computeIfAbsent(key, x -> new HashSet<>()).add(r.partition());
                received.computeIfAbsent(key, x -> new ArrayList<>()).add(e.eventId());
            }
        }
        assertThat(received).isEqualTo(sent);                       // everything arrived, per-key order preserved
        assertThat(partitionsPerKey.values()).allSatisfy(p -> assertThat(p).hasSize(1));
        assertThat(partitionsPerKey.values().stream().flatMap(Set::stream).distinct().count())
                .as("keys spread over the partitions").isEqualTo(LedgerTopics.PARTITIONS);
    }

    @Test
    void invoiceAndPaymentNotificationsForOneInvoiceShareAKeyButNoOrderingIsAssumed() {
        SourceRef ref = new SourceRef("ledgersim", "inv-7");
        assertThat(invoice("demo-tenant", 7).partitionKey()).isEqualTo(payment(7, ref).partitionKey());
        // Same partition NUMBER on two different topics is a convenience, not an ordering guarantee: they are
        // independent logs, and reconciliation must not depend on which arrives first (ADR-0013).
        assertThat(PartitionKeys.partitionFor(invoice("demo-tenant", 7).partitionKey(), LedgerTopics.PARTITIONS))
                .isEqualTo(PartitionKeys.partitionFor(payment(7, ref).partitionKey(), LedgerTopics.PARTITIONS));
    }

    @Test
    void aConsumerGroupSplitsPartitionsAndAnotherGroupReadsEverythingIndependently() throws Exception {
        String topic = KafkaHarness.newTopic(admin, "group");
        String group = "g-" + UUID.randomUUID();
        try (var a = KafkaHarness.consumer(bootstrap, group); var b = KafkaHarness.consumer(bootstrap, group)) {
            a.subscribe(List.of(topic));
            b.subscribe(List.of(topic));
            // Alternate polls on this thread until the rebalance settles: every partition owned by exactly one member.
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (System.nanoTime() < deadline
                    && !(a.assignment().size() + b.assignment().size() == LedgerTopics.PARTITIONS
                    && !a.assignment().isEmpty() && !b.assignment().isEmpty())) {
                a.poll(Duration.ofMillis(200));
                b.poll(Duration.ofMillis(200));
            }
            Set<TopicPartition> ownedA = a.assignment();
            Set<TopicPartition> ownedB = b.assignment();
            assertThat(ownedA).isNotEmpty().doesNotContainAnyElementsOf(ownedB);
            assertThat(ownedA.size() + ownedB.size()).isEqualTo(LedgerTopics.PARTITIONS);

            int total = 200;
            try (var producer = KafkaHarness.producer(bootstrap)) {
                for (int i = 0; i < total; i++) {
                    KafkaHarness.send(producer, topic, invoice("demo-tenant", i));
                }
            }
            Set<UUID> seenA = new HashSet<>();
            Set<UUID> seenB = new HashSet<>();
            Set<Integer> partitionsA = new HashSet<>();
            Set<Integer> partitionsB = new HashSet<>();
            int count = 0;
            long end = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (count < total && System.nanoTime() < end) {
                for (var r : a.poll(Duration.ofMillis(200))) {
                    seenA.add(parse(EventType.INVOICE_CREATED, r).eventId());
                    partitionsA.add(r.partition());
                    count++;
                }
                for (var r : b.poll(Duration.ofMillis(200))) {
                    seenB.add(parse(EventType.INVOICE_CREATED, r).eventId());
                    partitionsB.add(r.partition());
                    count++;
                }
            }
            assertThat(count).as("no duplicates inside one group").isEqualTo(total);
            assertThat(seenA).doesNotContainAnyElementsOf(seenB);
            assertThat(seenA.size() + seenB.size()).isEqualTo(total);
            assertThat(partitionsA).doesNotContainAnyElementsOf(partitionsB);
            assertThat(seenA).isNotEmpty();
            assertThat(seenB).isNotEmpty();
        }
        try (var other = KafkaHarness.consumer(bootstrap, "other-" + UUID.randomUUID())) {
            other.subscribe(List.of(topic));
            assertThat(KafkaHarness.drain(other, 200, Duration.ofSeconds(60))).as("a second group sees every message").hasSize(200);
        }
    }

    @Test
    void uncommittedMessagesAreRedeliveredAndCommittedOnesAreNot() throws Exception {
        String topic = KafkaHarness.newTopic(admin, "ack");
        String group = "g-" + UUID.randomUUID();
        List<PaymentReceived> events = new ArrayList<>();
        try (var producer = KafkaHarness.producer(bootstrap)) {
            for (int i = 1; i <= 10; i++) {
                PaymentReceived e = payment(i, new SourceRef("ledgersim", "inv-one-key"));   // one key => one partition => total order
                events.add(e);
                KafkaHarness.send(producer, topic, e);
            }
        }
        // 1. Process all ten, acknowledge only the first six, then "crash" (close without committing the rest).
        try (var c = KafkaHarness.consumer(bootstrap, group)) {
            c.subscribe(List.of(topic));
            var got = KafkaHarness.drain(c, 10, Duration.ofSeconds(30));
            assertThat(got).hasSize(10);
            ConsumerRecord<byte[], byte[]> sixth = got.get(5);
            c.commitSync(Map.of(new TopicPartition(sixth.topic(), sixth.partition()), new OffsetAndMetadata(sixth.offset() + 1)));
        }
        // 2. A replacement in the same group is redelivered 7..10: at-least-once, same event ids.
        List<UUID> redelivered = idsOf(topic, group, 4, false);
        assertThat(redelivered).containsExactlyElementsOf(events.subList(6, 10).stream().map(PaymentReceived::eventId).toList());
        // 3. Not acknowledged again, so they come back once more: a consumer must treat repeats as normal.
        assertThat(idsOf(topic, group, 4, true)).isEqualTo(redelivered);
        // 4. After the acknowledgment nothing is left.
        try (var c = KafkaHarness.consumer(bootstrap, group)) {
            c.subscribe(List.of(topic));
            assertThat(KafkaHarness.drainFor(c, Duration.ofSeconds(4))).isEmpty();
        }
    }

    /** Consumes {@code want} records in {@code group}; commits what it read only when {@code commit} is true. */
    private static List<UUID> idsOf(String topic, String group, int want, boolean commit) {
        try (var c = KafkaHarness.consumer(bootstrap, group)) {
            c.subscribe(List.of(topic));
            var got = KafkaHarness.drain(c, want, Duration.ofSeconds(30));
            List<UUID> ids = got.stream().map(r -> parse(EventType.PAYMENT_RECEIVED, r).eventId()).toList();
            if (commit) {
                c.commitSync();
            }
            return ids;
        }
    }

    @Test
    void invalidMessagesAreRejectedWithAReasonAndDoNotBlockValidOnesBehindThem() throws Exception {
        String topic = KafkaHarness.newTopic(admin, "poison");
        SourceRef invoiceRef = new SourceRef("ledgersim", "inv-1");
        // Two valid payments for one invoice share a key, hence a partition: the poison sits between them in order.
        PaymentReceived good1 = payment(1, invoiceRef);
        PaymentReceived good2 = payment(2, invoiceRef);
        byte[] key = EventCodec.keyBytes(good1);
        String valid = new String(EventCodec.serialize(good1), StandardCharsets.UTF_8);
        InvoiceCreated wrongType = invoice("demo-tenant", 1);   // same key (inv-1), but not a payment
        List<ProducerRecord<byte[], byte[]>> records = List.of(
                new ProducerRecord<>(topic, key, EventCodec.serialize(good1)),
                new ProducerRecord<>(topic, key, "{not json".getBytes(StandardCharsets.UTF_8)),
                new ProducerRecord<>(topic, key, valid.replace("pay-1\"", "pay-9\"").getBytes(StandardCharsets.UTF_8)),
                new ProducerRecord<>(topic, key, "{\"schema_version\":2}".getBytes(StandardCharsets.UTF_8)),
                new ProducerRecord<>(topic, key, EventCodec.serialize(wrongType)),
                new ProducerRecord<>(topic, key, valid.replace("\"tenant_id\":\"demo-tenant\"", "\"tenant_id\":\"Demo\"").getBytes(StandardCharsets.UTF_8)),
                new ProducerRecord<>(topic, key, null),
                new ProducerRecord<>(topic, key, EventCodec.serialize(good2)));
        try (KafkaProducer<byte[], byte[]> producer = KafkaHarness.producer(bootstrap)) {
            for (var r : records) {
                producer.send(r).get(30, TimeUnit.SECONDS);
            }
            // A correct payload under the wrong key is rejected too (it would otherwise break per-key ordering).
            producer.send(new ProducerRecord<>(topic, "demo-tenant/ledgersim/inv-other".getBytes(StandardCharsets.UTF_8),
                    EventCodec.serialize(good2))).get(30, TimeUnit.SECONDS);
        }
        int total = records.size() + 1;
        List<String> sameKeyOutcomes = new ArrayList<>();
        List<String> allOutcomes = new ArrayList<>();
        List<UUID> accepted = new ArrayList<>();
        String group = "g-" + UUID.randomUUID();
        try (var c = KafkaHarness.consumer(bootstrap, group)) {
            c.subscribe(List.of(topic));
            for (var r : KafkaHarness.drain(c, total, Duration.ofSeconds(30))) {
                String outcome;
                try {
                    accepted.add(parse(EventType.PAYMENT_RECEIVED, r).eventId());
                    outcome = "OK";
                } catch (EventContractException e) {
                    outcome = e.reason().name();
                }
                allOutcomes.add(outcome);
                if (r.partition() == PartitionKeys.partitionFor(new String(key, StandardCharsets.UTF_8), LedgerTopics.PARTITIONS)
                        && java.util.Arrays.equals(r.key(), key)) {
                    sameKeyOutcomes.add(outcome);
                }
            }
            c.commitSync();   // a rejected message is acknowledged too (recorded, then skipped), never retried in place
        }
        assertThat(sameKeyOutcomes).containsExactly("OK", "MALFORMED_JSON", "INTEGRITY_MISMATCH", "UNSUPPORTED_VERSION",
                "WRONG_TOPIC_TYPE", "INVALID_FIELD", "MALFORMED_JSON", "OK");   // in partition order; good2 not blocked
        assertThat(allOutcomes).hasSize(total).contains(Reason.KEY_MISMATCH.name());
        assertThat(accepted).containsExactly(good1.eventId(), good2.eventId());
        try (var c = KafkaHarness.consumer(bootstrap, group)) {
            c.subscribe(List.of(topic));
            assertThat(KafkaHarness.drainFor(c, Duration.ofSeconds(3))).as("nothing redelivered after acknowledgment").isEmpty();
        }
    }
}
