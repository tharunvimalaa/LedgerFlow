package dev.ledgerflow.worker.crash;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.events.EventCodec;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.KafkaClientConfigs;
import dev.ledgerflow.events.LedgerTopics;
import dev.ledgerflow.persistence.TenantRepository;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

/**
 * Stage 2G (ADR-0022): several independent reconciliation worker processes share one consumer group, and the group
 * survives a change of membership.
 *
 * <p>Every worker is a separate JVM ({@link ChildProcess}) running the production reconciliation worker through the
 * test-only passive entry point {@code CrashWorkerMain}, which appends each handled delivery to the replica's own
 * {@link DeliveryLog}. That log is the evidence of work done by that replica. It is cross-checked against the broker's
 * own description of the group (members, client ids, assignments), the worker's own {@code assigned} log lines, its
 * final counters, and the processed-event markers in PostgreSQL. The financial result is validated from raw rows.
 *
 * <p>Each configuration (1, 2, 3 and 4 replicas) gets a fresh disposable database and the <em>same</em> seeded,
 * multi-tenant workload: hot invoices (many payments on one invoice), payments that arrive before their invoice,
 * repeated business payments under new event ids, an orphan payment, and duplicate Kafka deliveries injected into
 * the topics. The replicas are started and the group is stable before any notification exists, so every replica owns its
 * partitions for the whole run and the work done by each can be attributed to it.
 *
 * <p>The membership-change experiment starts three replicas, parks one at a deterministic barrier (its first offset
 * commit, after its database work committed), keeps accepting work, kills it with SIGKILL, waits for the survivors
 * to own its partitions, and adds a replacement replica.
 *
 * <p>These are correctness experiments. They record observations, not performance, and no claim of throughput or
 * linear scaling follows from them (Stage 2H owns comparative measurement).
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class ReplicaScalingIT extends CrashTestSupport {

    private static final int[] INVOICES = {30, 24, 20, 16, 12, 10};
    private static final int[] HOT = {3, 2, 2, 1, 1, 1};
    private static final int PAYMENTS_PER_HOT = 14;
    private static final int DUPLICATE_EVERY = 7;

    /** What each configuration produced, to compare the order-independent results across configurations. */
    private static final Map<String, Summary> SUMMARIES = new LinkedHashMap<>();

    private record Summary(String fingerprint, long notifications, long duplicatesInjected) {
    }

    /**
     * Duplicate Kafka deliveries injected into the topics. {@code samePartition}: byte-identical copies placed after the
     * original in its own partition, so its owner completes the original first. {@code misrouted}: copies of hot-invoice
     * payment notifications placed in <em>another</em> partition of the payment topic (one owned by another replica when
     * there is one), so two replicas may handle the same notification at the same time or in either order.
     */
    private record Injected(Set<String> samePartition, Set<String> misrouted) {
        int total() {
            return samePartition.size() + misrouted.size();
        }
    }

    /** One worker process and its delivery log. */
    private record Replica(String name, ChildProcess process, Path deliveries) {
        String clientId() {
            return "reconciler-" + name + "-0";
        }

        List<DeliveryLog.Entry> log() {
            return DeliveryLog.read(deliveries);
        }
    }

    private static void scaling(String format, Object... args) {
        System.out.println("[2G evidence] " + String.format(format, args));
    }

    // ---- the four stable configurations ----------------------------------------------------------------------------

    @Test
    @Order(1)
    void oneReplica() throws Exception {
        stableRun(1);
    }

    @Test
    @Order(2)
    void twoReplicas() throws Exception {
        stableRun(2);
    }

    @Test
    @Order(3)
    void threeReplicas() throws Exception {
        stableRun(3);
    }

    @Test
    @Order(4)
    void fourReplicas() throws Exception {
        stableRun(4);
    }

    private void stableRun(int n) throws Exception {
        try (Database db = new Database()) {
            Map<TenantId, CrashWorkload> workloads = tenants(db);
            String group = "scale-it-" + n + "-" + hex(3);
            Map<TopicPartition, Long> start = positionAtEnd(group);
            ChildProcess relay = start("relay", ChildProcess.RELAY, List.of(), relayEnv(jdbcUrl(db.name), "relay", 50));
            List<Replica> replicas = new ArrayList<>();
            for (int i = 1; i <= n; i++) {
                replicas.add(replica("r" + i, db, group, List.of()));
            }
            long joinMs = 0;
            long t0 = System.nanoTime();
            Map<String, Set<TopicPartition>> assigned = awaitMembership(group, names(replicas), DRAIN);
            joinMs = (System.nanoTime() - t0) / 1_000_000;
            assertDisjointAndComplete(assigned);
            assertThat(assigned).as("every replica owns partitions").allSatisfy((name, ps) -> assertThat(ps).isNotEmpty());

            // The workload: first half, the relay publishing as it is accepted, then duplicate Kafka deliveries injected
            // into the middle of the stream, then the second half.
            accept(db, workloads, 0, 50);
            await("the first half published", DRAIN, () -> published(db) == outboxRows(db));
            Injected injected = injectDuplicates(workloads.keySet(), start);
            accept(db, workloads, 50, 100);
            Peak peak = new Peak();
            await("every notification reconciled and every delivery handled", DRAIN, () -> {
                peak.sample(db);
                return drained(db, group) && everyRecordDelivered(workloads.keySet(), start, replicas);
            });
            Resources resources = peak.finish(db, replicas);

            Map<String, Set<TopicPartition>> after = awaitMembership(group, names(replicas), Duration.ofSeconds(30));
            assertThat(after).as("membership did not change during the run").isEqualTo(assigned);
            Map<String, Set<TopicPartition>> logged = new LinkedHashMap<>();
            for (Replica r : replicas) {
                logged.put(r.name(), loggedAssignment(r));
            }
            assertThat(logged).as("what each worker logged as its assignment is what the broker reports")
                    .isEqualTo(assigned);

            Map<String, String> outputs = new LinkedHashMap<>();
            for (Replica r : replicas) {
                outputs.put(r.name(), stopCleanly(r.process()));
            }
            stopCleanly(relay);
            verifyWork(db, group, replicas, replicas, assigned, outputs, injected);
            for (TenantId t : workloads.keySet()) {
                offsetsSound(db, t, group, start);
                validateFinal(db, t, workloads.get(t));
            }
            globalFinancialChecks(db);
            nothingParkedOrQuarantined(db);
            assertThat(markers(db, group)).as("one marker per notification").isEqualTo(outboxRows(db));
            assertDuplicatesHadNoSecondEffect(replicas, injected);
            Map<String, Long> perPartition = new HashMap<>();
            keyedRecords(workloads.keySet(), start).forEach(k -> perPartition.merge(k.topic() + k.partition(), 1L, Long::sum));
            assertThat(perPartition).as("every one of the 16 partitions holds records of the workload").hasSize(16);

            long notifications = outboxRows(db);
            SUMMARIES.put("stable-" + n, new Summary(fingerprint(db, workloads.keySet()), notifications, injected.total()));
            report("stable", n, group, db, workloads, replicas, assigned, outputs, injected.total(), joinMs, resources,
                    distribution(workloads.keySet(), start, replicas));
        }
    }

    // ---- membership change -----------------------------------------------------------------------------------------

    @Test
    @Order(5)
    void replicaKilledAtBarrierIsTakenOverBySurvivorsAndReplacedByANewReplica() throws Exception {
        try (Database db = new Database()) {
            Map<TenantId, CrashWorkload> workloads = tenants(db);
            String group = "scale-it-kill-" + hex(3);
            Map<TopicPartition, Long> start = positionAtEnd(group);
            ChildProcess relay = start("relay", ChildProcess.RELAY, List.of(), relayEnv(jdbcUrl(db.name), "relay", 50));
            Path barrier = dir.resolve("victim.barrier");
            Replica r1 = replica("r1", db, group, List.of());
            Replica r2 = replica("r2", db, group, List.of());
            Replica victim = replica("r3", db, group, List.of("before-commit", barrier.toString()));
            List<Replica> initial = List.of(r1, r2, victim);
            Map<String, Set<TopicPartition>> before = awaitMembership(group, names(initial), DRAIN);
            assertDisjointAndComplete(before);
            Set<TopicPartition> victimPartitions = before.get("r3");
            assertThat(victimPartitions).as("the victim owns partitions").isNotEmpty();

            // Phase 1: work flows to all three; the victim parks at its first offset commit.
            accept(db, workloads, 0, 40);
            Map<String, String> ev = awaitBarrier(victim.process(), barrier, Duration.ofMinutes(2));
            assertThat(ev).containsEntry("point", "BEFORE_OFFSET_COMMIT");
            long survivorsAtBarrier = completed(r1) + completed(r2);

            // Phase 2: the victim is parked (alive, holding its partitions, unable to acknowledge). Work keeps arriving.
            // The survivors keep working on their own partitions.
            accept(db, workloads, 40, 70);
            Injected injected = injectDuplicates(workloads.keySet(), start);
            await("the survivors make progress while the victim is parked", DRAIN,
                    () -> completed(r1) + completed(r2) > survivorsAtBarrier);
            assertThat(group(group).groupState()).as("the group still has the parked victim as a member").isEqualTo(GroupState.STABLE);
            Map<TopicPartition, OffsetAndMetadata> committedBefore = committed(group);
            for (TopicPartition tp : victimPartitions) {
                OffsetAndMetadata om = committedBefore.get(tp);
                assertThat(om).as("committed offset of the victim's %s", tp).isNotNull();
                assertThat(om.offset()).as("the victim acknowledged nothing on %s", tp).isEqualTo(start.get(tp));
            }
            ChildProcess.Termination killed = victim.process().kill();
            long killedAt = System.nanoTime();
            List<DeliveryLog.Entry> victimLog = victim.log();
            List<DeliveryLog.Entry> victimCompleted = victimLog.stream().filter(e -> e.result().equals("Completed")).toList();
            assertThat(victimCompleted).as("the victim completed work before it died").isNotEmpty();
            assertThat(victimLog).as("the victim only ever handled its own partitions").allSatisfy(e ->
                    assertThat(victimPartitions).contains(new TopicPartition(e.topic(), e.partition())));
            Set<String> victimMarked = victimCompleted.stream().map(ReplicaScalingIT::coordinates).collect(Collectors.toSet());
            assertThat(markerCoordinates(db, group)).as("the victim's work is in PostgreSQL").containsAll(victimMarked);

            // Phase 3: the survivors take over the victim's partitions once its session expires.
            List<Replica> survivors = List.of(r1, r2);
            Map<String, Set<TopicPartition>> takeover = awaitMembership(group, names(survivors), DRAIN);
            long takeoverMs = (System.nanoTime() - killedAt) / 1_000_000;
            assertDisjointAndComplete(takeover);
            Set<TopicPartition> ownedBySurvivors = new HashSet<>(takeover.get("r1"));
            ownedBySurvivors.addAll(takeover.get("r2"));
            assertThat(ownedBySurvivors).containsAll(victimPartitions);
            await("every notification the victim completed is delivered again to a survivor", DRAIN,
                    () -> deliveredTo(survivors, victimMarked, "AlreadyComplete"));
            long redeliveredMs = (System.nanoTime() - killedAt) / 1_000_000;

            // Phase 4: a replacement joins; the partitions are reassigned again; the rest of the work flows.
            Replica replacement = replica("r4", db, group, List.of());
            List<Replica> now = List.of(r1, r2, replacement);
            long joinStart = System.nanoTime();
            Map<String, Set<TopicPartition>> finalAssignment = awaitMembership(group, names(now), DRAIN);
            long replacementMs = (System.nanoTime() - joinStart) / 1_000_000;
            assertDisjointAndComplete(finalAssignment);
            assertThat(finalAssignment.get("r4")).as("the replacement owns partitions").isNotEmpty();
            accept(db, workloads, 70, 100);

            List<Replica> all = List.of(r1, r2, victim, replacement);
            await("every notification reconciled and every record delivered to a live replica", DRAIN,
                    () -> drained(db, group) && everyRecordDelivered(workloads.keySet(), start, now));
            Map<String, Set<TopicPartition>> after = awaitMembership(group, names(now), Duration.ofSeconds(30));
            assertThat(after).as("membership stable at the end").isEqualTo(finalAssignment);
            Map<String, String> outputs = new LinkedHashMap<>();
            for (Replica r : now) {
                outputs.put(r.name(), stopCleanly(r.process()));
            }
            stopCleanly(relay);

            // Every record of the victim's partitions was handled by someone other than the victim after its death,
            // every record the victim had completed came back as AlreadyComplete, none a second Completed.
            Set<String> victimPartitionRecords = new HashSet<>();
            for (Rec rec : records(new ArrayList<>(workloads.keySet()), start)) {
                if (victimPartitions.contains(new TopicPartition(rec.topic(), rec.partition()))) {
                    victimPartitionRecords.add(rec.coordinates());
                }
            }
            assertThat(victimPartitionRecords).as("the victim's partitions hold records").isNotEmpty();
            Set<String> handledByOthers = new HashSet<>();
            for (Replica r : now) {
                r.log().forEach(e -> handledByOthers.add(coordinates(e)));
            }
            assertThat(handledByOthers).as("every record of the victim's partitions was handled after its death")
                    .containsAll(victimPartitionRecords);
            Set<String> redelivered = new HashSet<>();
            for (Replica r : now) {
                r.log().stream().filter(e -> e.result().equals("AlreadyComplete")).forEach(e -> redelivered.add(coordinates(e)));
            }
            assertThat(redelivered).as("the victim's completed work came back as AlreadyComplete").containsAll(victimMarked);

            verifyWork(db, group, all, now, null, outputs, injected);
            assertThat(completed(replacement)).as("the replacement did real work").isPositive();
            for (TenantId t : workloads.keySet()) {
                offsetsSound(db, t, group, start);
                validateFinal(db, t, workloads.get(t));
            }
            globalFinancialChecks(db);
            nothingParkedOrQuarantined(db);
            assertThat(markers(db, group)).isEqualTo(outboxRows(db));
            assertDuplicatesHadNoSecondEffect(all, injected);
            assertThat(outputs.values()).allSatisfy(o -> assertThat(o).doesNotContain(RUNTIME_PASSWORD));

            SUMMARIES.put("killed-replaced", new Summary(fingerprint(db, workloads.keySet()), outboxRows(db),
                    injected.total()));
            scaling("membership-change: %s; victim barrier %s; victim completed=%d (all unacknowledged: committed "
                            + "offsets of its %d partitions at start), survivors completed %d before the barrier; "
                            + "takeover (group of 2 owns all partitions) %d ms after the kill; every victim-completed "
                            + "notification redelivered as AlreadyComplete after %d ms; replacement assigned %d "
                            + "partitions %d ms after it started; assignments before=%s after kill=%s final=%s",
                    killed, ev, victimCompleted.size(), victimPartitions.size(), survivorsAtBarrier, takeoverMs,
                    redeliveredMs, finalAssignment.get("r4").size(), replacementMs, show(before), show(takeover),
                    show(finalAssignment));
            report("killed-and-replaced", all.size(), group, db, workloads, all, finalAssignment, outputs,
                    injected.total(), 0, null, distribution(workloads.keySet(), start, all));
        }
    }

    // ---- the comparison across configurations ----------------------------------------------------------------------

    @Test
    @Order(6)
    void everyConfigurationReachesTheSameOrderIndependentFinancialResult() {
        assumeThat(SUMMARIES.keySet()).as("run together with the experiments above").contains("stable-1", "stable-2",
                "stable-3", "stable-4", "killed-replaced");
        Summary one = SUMMARIES.get("stable-1");
        SUMMARIES.forEach((name, s) -> {
            assertThat(s.fingerprint()).as("order-independent result of %s equals that of one replica", name)
                    .isEqualTo(one.fingerprint());
            assertThat(s.notifications()).as("notifications accepted in %s", name).isEqualTo(one.notifications());
            if (name.startsWith("stable-")) {                    // the same injection point; the kill run injects later
                assertThat(s.duplicatesInjected()).as("duplicates injected in %s", name).isEqualTo(one.duplicatesInjected());
            }
        });
        scaling("comparison: %d configurations reached the identical order-independent fingerprint %s over %d "
                + "notifications (%d duplicate deliveries injected in each stable run)", SUMMARIES.size(),
                one.fingerprint().substring(0, 16), one.notifications(), one.duplicatesInjected());
    }

    // ---- the partition ceiling -------------------------------------------------------------------------------------

    @Test
    @Order(7)
    void nineConsumersOnTwoTopicsOfEightPartitionsLeaveOneIdle() throws Exception {
        String group = "ceiling-" + hex(4);
        List<String> topics = List.of(EventType.values()).stream().map(EventType::topic).toList();
        List<KafkaConsumer<byte[], byte[]>> consumers = new ArrayList<>();
        try {
            for (int i = 0; i < 9; i++) {
                Map<String, Object> config = KafkaClientConfigs.consumer(BROKER.getBootstrapServers(), group, "ceiling-" + i);
                config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
                KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(config);
                c.subscribe(topics);
                consumers.add(c);
            }
            Map<Integer, Set<TopicPartition>> seen = new TreeMap<>();
            String previous = "";
            int stableRounds = 0;
            long deadline = System.nanoTime() + Duration.ofMinutes(2).toNanos();
            while (stableRounds < 15) {
                assertThat(System.nanoTime() - deadline).as("the nine consumers settle").isNegative();
                for (int i = 0; i < consumers.size(); i++) {
                    consumers.get(i).poll(Duration.ofMillis(50));          // records are discarded and never committed
                    seen.put(i, new HashSet<>(consumers.get(i).assignment()));
                }
                int total = seen.values().stream().mapToInt(Set::size).sum();
                String snapshot = show(seen);
                stableRounds = total == 2 * 8 && snapshot.equals(previous) ? stableRounds + 1 : 0;
                previous = snapshot;
            }
            long busy = seen.values().stream().filter(s -> !s.isEmpty()).count();
            long idle = seen.values().stream().filter(Set::isEmpty).count();
            assertThat(busy).as("consumers with partitions").isEqualTo(8);
            assertThat(idle).as("idle consumers").isEqualTo(1);
            assertThat(seen.values()).filteredOn(s -> !s.isEmpty()).allSatisfy(s -> assertThat(s).hasSize(2));
            scaling("ceiling: 9 consumers, 2 topics x 8 partitions, the production consumer configuration: %d "
                    + "consumers own partitions (one of each topic), %d is idle; assignments %s", busy, idle, previous);
        } finally {
            consumers.forEach(KafkaConsumer::close);
        }
    }

    // ---- workload --------------------------------------------------------------------------------------------------

    private static Map<TenantId, CrashWorkload> tenants(Database db) {
        Map<TenantId, CrashWorkload> out = new LinkedHashMap<>();
        TenantRepository repository = new TenantRepository(db.jdbc);
        for (int i = 0; i < INVOICES.length; i++) {
            TenantId t = TenantId.of("scale-t" + i);
            repository.ensureExists(t);
            out.put(t, CrashWorkload.generate(2026_1220_70L + i, INVOICES[i], HOT[i], PAYMENTS_PER_HOT, ""));
        }
        return out;
    }

    /** Accepts steps {@code [from%, to%)} of every tenant's workload, in slices so that the tenants interleave. */
    private static void accept(Database db, Map<TenantId, CrashWorkload> workloads, int fromPct, int toPct) {
        for (int slice = fromPct; slice < toPct; slice += 5) {
            int a = slice;
            int b = Math.min(toPct, slice + 5);
            workloads.forEach((t, w) -> {
                int size = w.steps().size();
                w.apply(t, issuing(db), paying(db), size * a / 100, size * b / 100);
            });
        }
    }

    private Replica replica(String name, Database db, String group, List<String> extra) throws IOException {
        Path log = dir.resolve(name + ".deliveries");
        List<String> args = new ArrayList<>();
        args.add(log.toString());
        args.addAll(extra);
        ChildProcess p = start(name, ChildProcess.CRASH_WORKER, args, workerEnv(jdbcUrl(db.name), name, group));
        return new Replica(name, p, log);
    }

    private static Set<String> names(List<Replica> replicas) {
        return replicas.stream().map(Replica::name).collect(Collectors.toCollection(TreeSet::new));
    }

    /** A record of the experiment's tenants, with its key, as read from the broker. */
    private record Keyed(String topic, int partition, long offset, byte[] key, byte[] value, String eventId) {
        String coordinates() {
            return topic + ":" + partition + ":" + offset;
        }
    }

    private static List<Keyed> keyedRecords(Set<TenantId> tenants, Map<TopicPartition, Long> from) throws Exception {
        Map<String, Object> config = Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BROKER.getBootstrapServers(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                org.apache.kafka.common.serialization.ByteArrayDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                org.apache.kafka.common.serialization.ByteArrayDeserializer.class,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        Map<TopicPartition, Long> end = endOffsets();
        Set<String> prefixes = tenants.stream().map(t -> t.value() + "/").collect(Collectors.toSet());
        List<Keyed> out = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(config)) {
            List<TopicPartition> tps = partitions();
            c.assign(tps);
            tps.forEach(tp -> c.seek(tp, from.get(tp)));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (tps.stream().anyMatch(tp -> c.position(tp) < end.get(tp))) {
                assertThat(System.nanoTime() - deadline).as("reading to the end offsets").isNegative();
                for (ConsumerRecord<byte[], byte[]> r : c.poll(Duration.ofMillis(200))) {
                    if (r.key() == null) {
                        continue;   // a keyless record written by another IT on the shared broker belongs to no tenant
                    }
                    String key = new String(r.key(), StandardCharsets.UTF_8);
                    if (r.offset() < end.get(new TopicPartition(r.topic(), r.partition()))
                            && prefixes.stream().anyMatch(key::startsWith)) {
                        EventType type = List.of(EventType.values()).stream().filter(x -> x.topic().equals(r.topic()))
                                .findFirst().orElseThrow();
                        out.add(new Keyed(r.topic(), r.partition(), r.offset(), r.key(), r.value(),
                                EventCodec.parse(type, r.key(), r.value()).eventId().toString()));
                    }
                }
            }
        }
        return out;
    }

    private static List<Rec> records(List<TenantId> tenants, Map<TopicPartition, Long> from) throws Exception {
        List<Rec> out = new ArrayList<>();
        for (Keyed k : keyedRecords(new HashSet<>(tenants), from)) {
            out.add(new Rec(k.topic(), k.partition(), k.offset(), k.eventId(), k.value()));
        }
        return out;
    }

    /**
     * Duplicate deliveries: every {@value #DUPLICATE_EVERY}th published notification is produced again, byte for byte,
     * to the same partition (as the relay does after a crash between the broker's acknowledgment and its mark), and
     * every third hot-invoice payment notification is also produced to another partition of its topic.
     */
    private static Injected injectDuplicates(Set<TenantId> tenants, Map<TopicPartition, Long> start) throws Exception {
        Set<String> same = new TreeSet<>();
        Set<String> misrouted = new TreeSet<>();
        List<Keyed> published = keyedRecords(tenants, start);
        try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(KafkaClientConfigs.producer(
                BROKER.getBootstrapServers(), "scaling-duplicate-injector"))) {
            int hotPayments = 0;
            for (int i = 0; i < published.size(); i++) {
                Keyed k = published.get(i);
                boolean hotPayment = k.topic().equals(EventType.PAYMENT_RECEIVED.topic())
                        && new String(k.key(), StandardCharsets.UTF_8).contains("/billing/hot-");
                if (hotPayment && hotPayments++ % 3 == 0) {
                    int other = (k.partition() + LedgerTopics.PARTITIONS / 2) % LedgerTopics.PARTITIONS;
                    producer.send(new ProducerRecord<>(k.topic(), other, k.key(), k.value())).get(30, TimeUnit.SECONDS);
                    misrouted.add(k.eventId());
                } else if (i % DUPLICATE_EVERY == 0 && same.add(k.eventId())) {
                    producer.send(new ProducerRecord<>(k.topic(), k.partition(), k.key(), k.value()))
                            .get(30, TimeUnit.SECONDS);
                }
            }
        }
        same.removeAll(misrouted);
        return new Injected(same, misrouted);
    }

    // ---- group membership ------------------------------------------------------------------------------------------

    private static ConsumerGroupDescription group(String group) throws Exception {
        return BROKER_ADMIN.describeConsumerGroups(List.of(group)).describedGroups().get(group).get(30, TimeUnit.SECONDS);
    }

    private static final Pattern CLIENT = Pattern.compile("^reconciler-(.+)-\\d+$");

    /** The broker's view: replica name to the partitions it owns. Empty if the group is not stable. */
    private static Optional<Map<String, Set<TopicPartition>>> stableAssignments(String group) {
        try {
            ConsumerGroupDescription d = group(group);
            if (d.groupState() != GroupState.STABLE) {
                return Optional.empty();
            }
            Map<String, Set<TopicPartition>> out = new TreeMap<>();
            for (MemberDescription m : d.members()) {
                Matcher matcher = CLIENT.matcher(m.clientId());
                if (!matcher.matches()) {
                    return Optional.empty();
                }
                out.computeIfAbsent(matcher.group(1), k -> new HashSet<>()).addAll(m.assignment().topicPartitions());
            }
            return Optional.of(out);
        } catch (Exception e) {
            return Optional.empty();                       // the coordinator is moving; ask again
        }
    }

    /** Waits until exactly {@code names} are members, the group is stable and every partition is assigned. */
    private Map<String, Set<TopicPartition>> awaitMembership(String group, Set<String> names, Duration max)
            throws InterruptedException {
        Map<String, Set<TopicPartition>> result = new TreeMap<>();
        await("the group to be stable with members " + names, max, () -> {
            Optional<Map<String, Set<TopicPartition>>> now = stableAssignments(group);
            if (now.isPresent() && now.get().keySet().equals(names)
                    && now.get().values().stream().mapToInt(Set::size).sum() == partitions().size()) {
                result.clear();
                result.putAll(now.get());
                return true;
            }
            return false;
        });
        return result;
    }

    private static void assertDisjointAndComplete(Map<String, Set<TopicPartition>> assignment) {
        Set<TopicPartition> union = new HashSet<>();
        int total = 0;
        for (Set<TopicPartition> ps : assignment.values()) {
            union.addAll(ps);
            total += ps.size();
        }
        assertThat(total).as("no partition has two owners").isEqualTo(union.size());
        assertThat(union).as("every partition has an owner").containsExactlyInAnyOrderElementsOf(partitions());
    }

    private static final Pattern ASSIGNED = Pattern.compile("assigned \\[(.*?)\\]");

    /** The partitions the worker itself logged in its last {@code assigned} line. */
    private static Set<TopicPartition> loggedAssignment(Replica r) {
        Matcher m = ASSIGNED.matcher(r.process().output());
        String last = null;
        while (m.find()) {
            last = m.group(1);
        }
        assertThat(last).as("%s logged an assignment", r.name()).isNotNull();
        Set<TopicPartition> out = new HashSet<>();
        for (String part : last.split(",\\s*")) {
            if (!part.isBlank()) {
                int dash = part.lastIndexOf('-');
                out.add(new TopicPartition(part.substring(0, dash), Integer.parseInt(part.substring(dash + 1))));
            }
        }
        return out;
    }

    private static String show(Map<?, Set<TopicPartition>> assignment) {
        return assignment.entrySet().stream().map(e -> e.getKey() + "="
                + e.getValue().stream().map(tp -> (tp.topic().contains("invoice") ? "i" : "p") + tp.partition()).sorted()
                .collect(Collectors.joining(",", "[", "]"))).collect(Collectors.joining(" "));
    }

    // ---- deliveries ------------------------------------------------------------------------------------------------

    private static String coordinates(DeliveryLog.Entry e) {
        return e.topic() + ":" + e.partition() + ":" + e.offset();
    }

    private static long completed(Replica r) {
        return r.log().stream().filter(e -> e.result().equals("Completed")).count();
    }

    private static boolean deliveredTo(List<Replica> replicas, Set<String> coordinates, String result) {
        Set<String> found = new HashSet<>();
        for (Replica r : replicas) {
            r.log().stream().filter(e -> e.result().equals(result)).forEach(e -> found.add(coordinates(e)));
        }
        return found.containsAll(coordinates);
    }

    /** Every record of the tenants in the topics has been handled by some live replica (so none is left to deliver). */
    private static boolean everyRecordDelivered(Set<TenantId> tenants, Map<TopicPartition, Long> start,
                                                List<Replica> live) {
        try {
            Set<String> handled = new HashSet<>();
            live.forEach(r -> r.log().forEach(e -> handled.add(coordinates(e))));
            for (Keyed k : keyedRecords(tenants, start)) {
                if (!handled.contains(k.coordinates())) {
                    return false;
                }
            }
            return true;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * The work of the replicas, cross-checked: each notification Completed by exactly one replica, whose log
     * coordinates are the ones in the processed-event marker; each replica's counter equals its log; every replica
     * handled only partitions it owned (when {@code assigned} is known); nothing parked, quarantined, halted or crashed.
     */
    private void verifyWork(Database db, String group, List<Replica> all, List<Replica> live,
                            Map<String, Set<TopicPartition>> assigned, Map<String, String> outputs, Injected injected) {
        Map<String, Long> completedBy = new HashMap<>();
        Set<String> completedCoordinates = new HashSet<>();
        Map<String, String> owner = new HashMap<>();
        for (Replica r : all) {
            for (DeliveryLog.Entry e : r.log()) {
                if (e.result().equals("Completed")) {
                    String earlier = owner.put(e.eventId(), r.name());
                    if (!injected.misrouted().contains(e.eventId())) {
                        assertThat(earlier).as("notification %s completed once", e.eventId()).isNull();
                    }
                    completedCoordinates.add(coordinates(e));
                    completedBy.merge(r.name(), 1L, Long::sum);
                }
            }
        }
        assertThat(owner.keySet()).as("every marked notification was completed by a replica")
                .containsExactlyInAnyOrderElementsOf(markerEventIds(db, group));
        // The marker keeps the coordinates of the first completed delivery. Only a notification that two replicas could
        // handle at once (a misrouted copy) may be reported Completed twice, at two coordinates; the effect is still one.
        assertThat(completedCoordinates).as("every marker's coordinates are those of a completed delivery")
                .containsAll(markerCoordinates(db, group));
        if (injected.misrouted().isEmpty()) {
            assertThat(completedCoordinates).as("markers keep the coordinates of the first delivery")
                    .isEqualTo(markerCoordinates(db, group));
        }
        if (assigned != null && all.size() > 1) {
            for (Replica r : all) {
                assertThat(completedBy.getOrDefault(r.name(), 0L)).as("replica %s contributed", r.name()).isPositive();
                Set<TopicPartition> mine = assigned.get(r.name());
                assertThat(r.log()).as("%s handled only partitions it owned", r.name()).allSatisfy(e ->
                        assertThat(mine).contains(new TopicPartition(e.topic(), e.partition())));
            }
        }
        for (Replica r : live) {
            String out = outputs.get(r.name());
            assertThat(stat(out, "completed")).as("%s counter completed equals its delivery log", r.name())
                    .isEqualTo(completedBy.getOrDefault(r.name(), 0L));
            for (String zero : List.of("quarantined", "parked", "halted", "crashes", "identityChanges",
                    "unstampedOffsets", "commitFailures")) {
                assertThat(stat(out, zero)).as("%s counter %s", r.name(), zero).isZero();
            }
        }
    }

    /**
     * Same-partition duplicates: exactly one replica completed the notification, and it was delivered again as
     * AlreadyComplete. Misrouted copies: delivered at least twice in all, completed at least once; they may have been
     * handled by two replicas at the same time, so each may report Completed. The single financial effect and the single
     * marker are checked in PostgreSQL, not here.
     */
    private static void assertDuplicatesHadNoSecondEffect(List<Replica> all, Injected injected) {
        Map<String, Long> completedCount = new HashMap<>();
        Map<String, Long> alreadyCount = new HashMap<>();
        for (Replica r : all) {
            for (DeliveryLog.Entry e : r.log()) {
                (e.result().equals("Completed") ? completedCount : alreadyCount).merge(e.eventId(), 1L, Long::sum);
            }
        }
        for (String id : injected.samePartition()) {
            assertThat(completedCount.getOrDefault(id, 0L)).as("duplicate %s completed once", id).isEqualTo(1L);
            assertThat(alreadyCount.getOrDefault(id, 0L)).as("duplicate %s delivered again", id).isPositive();
        }
        for (String id : injected.misrouted()) {
            assertThat(completedCount.getOrDefault(id, 0L)).as("misrouted %s completed", id).isPositive();
            assertThat(completedCount.getOrDefault(id, 0L) + alreadyCount.getOrDefault(id, 0L))
                    .as("misrouted %s delivered at least twice", id).isGreaterThanOrEqualTo(2L);
        }
    }

    // ---- final checks across the whole database --------------------------------------------------------------------

    private static void globalFinancialChecks(Database db) {
        assertThat(count(db, """
                SELECT count(*) FROM allocations a
                  JOIN invoices i ON i.id = a.invoice_id JOIN payments p ON p.id = a.payment_id
                 WHERE i.tenant_id <> a.tenant_id OR p.tenant_id <> a.tenant_id""")).as("cross-tenant allocations").isZero();
        assertThat(count(db, """
                SELECT count(*) FROM (SELECT tenant_id, operation_key FROM journal_transactions
                                       GROUP BY 1, 2 HAVING count(*) > 1) d""")).as("duplicated operations").isZero();
        assertThat(count(db, """
                SELECT count(*) FROM (SELECT payment_id FROM allocations GROUP BY 1 HAVING count(*) > 1) d"""))
                .as("payments with more than one allocation").isZero();
        assertThat(count(db, "SELECT count(*) FROM invoices WHERE allocated_minor < 0 OR allocated_minor > amount_minor"))
                .as("over-allocated invoices").isZero();
        assertThat(count(db, "SELECT count(*) FROM tenants WHERE id LIKE 'scale-t%'")).isEqualTo(INVOICES.length);
    }

    /** Order-independent figures of every tenant, as one hash (and its source text for the failure message). */
    private static String fingerprint(Database db, Set<TenantId> tenants) throws Exception {
        StringBuilder s = new StringBuilder();
        for (TenantId t : tenants) {
            s.append(t.value()).append('\n');
            db.jdbc.sql("SELECT source || '/' || external_ref || ' ' || amount_minor || ' ' || allocated_minor FROM invoices "
                    + "WHERE tenant_id = :t ORDER BY 1").param("t", t.value()).query(String.class).list()
                    .forEach(x -> s.append(x).append('\n'));
            s.append(db.jdbc.sql("""
                    SELECT 'payments ' || count(*) || ' ' || sum(amount_minor) || ' unapplied ' || sum(unapplied_minor)
                      FROM payments WHERE tenant_id = :t""").param("t", t.value()).query(String.class).single()).append('\n');
            db.jdbc.sql("SELECT 'ingest ' || status || ' ' || count(*) FROM payment_ingest WHERE tenant_id = :t "
                    + "GROUP BY status ORDER BY 1").param("t", t.value()).query(String.class).list()
                    .forEach(x -> s.append(x).append('\n'));
            db.jdbc.sql("SELECT 'awaiting ' || count(*) FROM payments WHERE tenant_id = :t "
                    + "AND reconciliation_state = 'AWAITING_INVOICE'").param("t", t.value()).query(String.class).list()
                    .forEach(x -> s.append(x).append('\n'));
            db.jdbc.sql("""
                    SELECT account_code || ' D' || sum(debit_minor) || ' C' || sum(credit_minor) FROM journal_lines
                     WHERE tenant_id = :t GROUP BY account_code ORDER BY 1""").param("t", t.value()).query(String.class)
                    .list().forEach(x -> s.append(x).append('\n'));
        }
        byte[] hash = MessageDigest.getInstance("SHA-256").digest(s.toString().getBytes(StandardCharsets.UTF_8));
        return java.util.HexFormat.of().formatHex(hash);
    }

    // ---- observations of resources (never asserted as performance) ------------------------------------------------

    private record Resources(long peakConnections, Map<String, Long> atPeakByApplication, long maxConnections,
                             Map<String, Long> rssKb) {
    }

    /** Samples, while the workload drains, how many database connections the processes hold, by application. */
    private static final class Peak {
        long peak;
        Map<String, Long> byApplication = Map.of();

        void sample(Database db) {
            Map<String, Long> now = new TreeMap<>();
            db.jdbc.sql("SELECT application_name, count(*) FROM pg_stat_activity WHERE datname = current_database() "
                    + "AND usename = 'ledgerflow_runtime' AND pid <> pg_backend_pid() GROUP BY 1")
                    .query((rs, i) -> now.put(rs.getString(1), rs.getLong(2))).list();
            long total = now.values().stream().mapToLong(Long::longValue).sum();
            if (total > peak) {
                peak = total;
                byApplication = now;
            }
        }

        Resources finish(Database db, List<Replica> replicas) {
            Map<String, Long> rss = new LinkedHashMap<>();
            replicas.forEach(r -> rss.put(r.name(), rssKb(r.process().pid())));
            long max = db.jdbc.sql("SHOW max_connections").query(Long.class).single();
            return new Resources(peak, byApplication, max, rss);
        }
    }

    private static long rssKb(long pid) {
        try {
            Process p = new ProcessBuilder("ps", "-o", "rss=", "-p", Long.toString(pid)).redirectErrorStream(true).start();
            String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).strip();
            p.waitFor(10, TimeUnit.SECONDS);
            return out.isEmpty() ? -1 : Long.parseLong(out);
        } catch (IOException | InterruptedException | NumberFormatException e) {
            return -1;
        }
    }

    /** Records of the experiment's tenants per partition (the key distribution), and per hot-invoice key the replicas that completed it. */
    private static String distribution(Set<TenantId> tenants, Map<TopicPartition, Long> start, List<Replica> replicas)
            throws Exception {
        Map<String, Long> perPartition = new TreeMap<>();
        Map<String, Set<String>> hotKeyReplicas = new TreeMap<>();
        Map<String, String> completedBy = new HashMap<>();
        replicas.forEach(r -> r.log().stream().filter(e -> e.result().equals("Completed"))
                .forEach(e -> completedBy.putIfAbsent(e.eventId(), r.name())));
        for (Keyed k : keyedRecords(tenants, start)) {
            perPartition.merge((k.topic().contains("invoice") ? "i" : "p") + k.partition(), 1L, Long::sum);
            String key = new String(k.key(), StandardCharsets.UTF_8);
            if (key.contains("/billing/hot-") && completedBy.containsKey(k.eventId())) {
                hotKeyReplicas.computeIfAbsent(key, x -> new TreeSet<>()).add(completedBy.get(k.eventId()));
            }
        }
        long split = hotKeyReplicas.values().stream().filter(v -> v.size() > 1).count();
        Map<String, Long> completions = new HashMap<>();
        replicas.forEach(r -> r.log().stream().filter(e -> e.result().equals("Completed"))
                .forEach(e -> completions.merge(e.eventId(), 1L, Long::sum)));
        long twice = completions.values().stream().filter(c -> c > 1).count();
        return "records per partition (including injected copies) " + perPartition + "; hot invoices " + hotKeyReplicas.size()
                + ", completed by more than one replica: " + split + "; notifications reported Completed more than once "
                + "(simultaneous handling of a misrouted copy): " + twice;
    }

    private void report(String kind, int replicasCount, String group, Database db, Map<TenantId, CrashWorkload> workloads,
                        List<Replica> replicas, Map<String, Set<TopicPartition>> assigned, Map<String, String> outputs,
                        int duplicates, long joinMs, Resources resources, String distribution) {
        long steps = workloads.values().stream().mapToLong(w -> w.steps().size()).sum();
        StringBuilder per = new StringBuilder();
        for (Replica r : replicas) {
            List<DeliveryLog.Entry> log = r.log();
            long done = log.stream().filter(e -> e.result().equals("Completed")).count();
            long again = log.stream().filter(e -> e.result().equals("AlreadyComplete")).count();
            long partitionsWithWork = log.stream().map(e -> e.topic() + e.partition()).distinct().count();
            String out = outputs.get(r.name());
            per.append(String.format("%n    %s: assigned=%d partitions with deliveries=%d Completed=%d AlreadyComplete=%d%s",
                    r.name(), assigned.getOrDefault(r.name(), Set.of()).size(), partitionsWithWork, done, again,
                    out == null ? " (killed)" : " failures=" + stat(out, "failures") + " revoked=" + stat(out, "revoked")
                            + " lost=" + stat(out, "lost") + " commits=" + stat(out, "commits")));
        }
        scaling("%s run, %d replicas, group %s: %d tenants, %d workload steps -> %d notifications (outbox rows), "
                        + "%d duplicate Kafka deliveries injected, %d markers; membership+assignment %s%s%s%s%s",
                kind, replicasCount, group, workloads.size(), steps, outboxRows(db), duplicates, markers(db, group),
                assigned.isEmpty() ? "-" : show(assigned),
                joinMs > 0 ? "; group stable " + joinMs + " ms after the first start" : "", per,
                distribution == null ? "" : "\n    " + distribution,
                resources == null ? "" : String.format("%n    database connections: peak %d observed (excluding the sampler) "
                        + "%s, max_connections %d; worker RSS KiB %s", resources.peakConnections(),
                        resources.atPeakByApplication(), resources.maxConnections(), resources.rssKb()));
    }
}
