package dev.ledgerflow.worker.crash;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.persistence.InvoiceIssuanceService;
import dev.ledgerflow.persistence.PaymentIntake;
import dev.ledgerflow.testsupport.DisposableDatabases;
import dev.ledgerflow.worker.outbox.TcpProxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Stage 2F (ADR-0021): crash recovery with real, independent operating-system processes, deterministic crash barriers,
 * a disposable PostgreSQL database per experiment and a disposable Kafka broker.
 *
 * <p>Each experiment stops a production component exactly in one crash window through its existing test hook (a
 * test-only entry point, {@link CrashBarrier}), kills the process with SIGKILL, confirms that it is gone, records the
 * state left behind, starts a replacement (the production entry point unless delivery evidence is needed) and then
 * checks, with every process stopped: the outbox, offsets and their stamps, processed-event markers, recovery state,
 * exact financial totals ({@link LedgerValidation}, order-independent) and both ledger audits.
 *
 * <p>Delivery is at least once and is shown to be so (copies in Kafka, redeliveries in a {@link DeliveryLog}). What
 * is exactly once is the financial effect and the one processed-event marker per (group, event id).
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class CrashRecoveryIT extends CrashTestSupport {

    private static String group() {
        return "crash-it-" + hex(4);
    }

    private static String url(Database db) {
        return jdbcUrl(db.name);
    }

    // ---- 1. relay killed after claiming, before publishing ---------------------------------------------------------

    @Test
    @Order(1)
    void relayKilledAfterClaimingBeforePublishingLeavesLeasesThatExpireAndAreReclaimed() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = group();
            Map<TopicPartition, Long> start = positionAtEnd(group);
            CrashWorkload w = CrashWorkload.generate(2026_1220_01L, 12, "");
            InvoiceIssuanceService issuing = issuing(db);
            PaymentIntake paying = paying(db);
            int first = w.steps().size() * 6 / 10;
            w.apply(t, issuing, paying, 0, first);

            Path barrier = dir.resolve("relay-claimed.barrier");
            ChildProcess crash = start("crash-relay", ChildProcess.CRASH_RELAY, List.of("CLAIMED", barrier.toString()),
                    relayEnv(url(db), "crash-relay", 5));
            Map<String, String> ev = awaitBarrier(crash, barrier, Duration.ofMinutes(2));

            // Pre-crash evidence: one batch leased by the crashed relay, nothing published, nothing in Kafka.
            List<Map<String, Object>> leased = db.jdbc.sql("""
                    SELECT event_id::text AS id, attempts, lease_token::text AS token, lease_expires_at
                      FROM outbox WHERE status = 'PENDING' AND lease_token IS NOT NULL""").query().listOfRows();
            assertThat(leased).as("one claimed batch").hasSize(5);
            assertThat(leased).extracting(r -> r.get("id")).contains(ev.get("event_id"));
            assertThat(leased).allSatisfy(r -> assertThat(r.get("attempts")).isEqualTo(1));
            assertThat(published(db)).isZero();
            assertThat(records(t, start)).as("nothing reached Kafka").isEmpty();

            ChildProcess.Termination killed = crash.kill();
            Set<String> leasedIds = leased.stream().map(r -> (String) r.get("id")).collect(Collectors.toSet());
            assertThat(count(db, "SELECT count(*) FROM outbox WHERE lease_token IS NOT NULL AND lease_expires_at > now()"))
                    .as("the leases outlive the process").isEqualTo(5);

            long killedAt = System.nanoTime();
            ChildProcess worker = start("worker", ChildProcess.WORKER, List.of(), workerEnv(url(db), "worker", group));
            ChildProcess relay = start("relay", ChildProcess.RELAY, List.of(), relayEnv(url(db), "relay", 5));
            w.apply(t, issuing, paying, first, w.steps().size());          // more work while recovering
            await("the leased rows are published by the successor", DRAIN, () -> db.jdbc.sql(
                    "SELECT count(*) FROM outbox WHERE status = 'PUBLISHED' AND event_id::text IN (:ids)")
                    .param("ids", leasedIds).query(Long.class).single() == 5);
            long reclaimedMs = (System.nanoTime() - killedAt) / 1_000_000;
            await("drained", DRAIN, () -> drained(db, group));
            long drainedMs = (System.nanoTime() - killedAt) / 1_000_000;

            // Reclaimed only after expiry, once more each; every notification published.
            for (Map<String, Object> r : leased) {
                Map<String, Object> now = db.jdbc.sql("""
                        SELECT attempts, published_at >= :expiry AS after_expiry FROM outbox WHERE event_id = :id::uuid""")
                        .param("expiry", r.get("lease_expires_at")).param("id", r.get("id")).query().singleRow();
                assertThat(now.get("attempts")).as("claimed by the crashed relay, then once by the successor")
                        .isEqualTo(2);
                assertThat(now.get("after_expiry")).as("reclaimed only after the lease expired").isEqualTo(true);
            }
            assertThat(published(db)).isEqualTo(outboxRows(db));
            String relayOut = stopCleanly(relay);
            String workerOut = stopCleanly(worker);

            Map<String, Long> copies = copies(records(t, start));
            assertThat(copies.keySet()).as("every notification is in Kafka")
                    .containsExactlyInAnyOrderElementsOf(markerEventIds(db, group));
            assertThat(leasedIds).allSatisfy(id -> assertThat(copies.get(id)).as("never sent by the crashed relay")
                    .isEqualTo(1L));
            assertThat(markers(db, group)).isEqualTo(outboxRows(db));
            nothingParkedOrQuarantined(db);
            int moved = offsetsSound(db, t, group, start);
            validateFinal(db, t, w);
            assertThat(relayOut).doesNotContain(RUNTIME_PASSWORD);
            assertThat(workerOut).doesNotContain(RUNTIME_PASSWORD);
            evidence("S1 relay-after-claim: %s; leased=%d attempts_after=2; reclaimed_ms=%d drained_ms=%d outbox=%d "
                            + "markers=%d kafka_copies_max=%d partitions_committed=%d snapshot=%s", killed,
                    leased.size(), reclaimedMs, drainedMs, outboxRows(db), markers(db, group),
                    copies.values().stream().mapToLong(Long::longValue).max().orElse(0), moved,
                    new LedgerValidation(db.jdbc).snapshot(t));
        }
    }

    // ---- 2. relay killed after the Kafka acknowledgment, before the outbox mark ------------------------------------

    @Test
    @Order(2)
    void relayKilledAfterKafkaAcknowledgedBeforeMarkingPublishesADuplicateThatHasNoSecondEffect() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = group();
            Map<TopicPartition, Long> start = positionAtEnd(group);
            CrashWorkload w = CrashWorkload.generate(2026_1220_02L, 12, "");
            InvoiceIssuanceService issuing = issuing(db);
            PaymentIntake paying = paying(db);
            int first = w.steps().size() * 6 / 10;
            w.apply(t, issuing, paying, 0, first);

            Path deliveries = dir.resolve("worker.deliveries");
            ChildProcess worker = start("worker", ChildProcess.CRASH_WORKER, List.of(deliveries.toString()),
                    workerEnv(url(db), "worker", group));
            Path barrier = dir.resolve("relay-acked.barrier");
            ChildProcess crash = start("crash-relay", ChildProcess.CRASH_RELAY,
                    List.of("ACKNOWLEDGED", barrier.toString()), relayEnv(url(db), "crash-relay", 1));
            Map<String, String> ev = awaitBarrier(crash, barrier, Duration.ofMinutes(2));
            String x = ev.get("event_id");

            // Pre-crash evidence: Kafka holds X once; PostgreSQL still has X leased and unpublished.
            List<Rec> inKafka = records(t, start);
            assertThat(inKafka).as("only X was sent, and it was acknowledged").hasSize(1);
            Rec firstCopy = inKafka.getFirst();
            assertThat(firstCopy.eventId()).isEqualTo(x);
            Map<String, Object> row = db.jdbc.sql("""
                    SELECT status, attempts, lease_token::text AS token, published_offset FROM outbox
                     WHERE event_id = :id::uuid""").param("id", x).query().singleRow();
            assertThat(row.get("status")).isEqualTo("PENDING");
            assertThat(row.get("attempts")).isEqualTo(1);
            assertThat(row.get("token")).isEqualTo(ev.get("lease_token"));
            assertThat(row.get("published_offset")).isNull();
            assertThat(published(db)).isZero();

            ChildProcess.Termination killed = crash.kill();
            long killedAt = System.nanoTime();
            // The worker processes the first copy before the duplicate exists (deterministic order).
            long firstProcessedMs = await("the worker processed the acknowledged copy", Duration.ofMinutes(2),
                    () -> markerCoordinates(db, group).contains(firstCopy.coordinates()));
            String afterFirst = new LedgerValidation(db.jdbc).snapshot(t);

            ChildProcess relay = start("relay", ChildProcess.RELAY, List.of(), relayEnv(url(db), "relay", 5));
            w.apply(t, issuing, paying, first, w.steps().size());
            await("drained", DRAIN, () -> drained(db, group));
            long drainedMs = (System.nanoTime() - killedAt) / 1_000_000;

            Map<String, Object> after = db.jdbc.sql("""
                    SELECT status, attempts, published_partition, published_offset FROM outbox WHERE event_id = :id::uuid""")
                    .param("id", x).query().singleRow();
            assertThat(after.get("status")).isEqualTo("PUBLISHED");
            assertThat(after.get("attempts")).as("re-sent once after the lease expired").isEqualTo(2);
            await("the duplicate's delivery is logged", Duration.ofMinutes(1), () -> DeliveryLog.read(deliveries).stream()
                    .anyMatch(d -> d.eventId().equals(x) && d.result().equals("AlreadyComplete")));
            String relayOut = stopCleanly(relay);
            String workerOut = stopCleanly(worker);

            List<Rec> copiesOfX = records(t, start).stream().filter(r -> r.eventId().equals(x)).toList();
            assertThat(copiesOfX).as("X is in Kafka twice: at-least-once delivery").hasSize(2);
            assertThat(copiesOfX.get(1).value()).as("the same bytes, re-sent from the stored payload")
                    .isEqualTo(copiesOfX.get(0).value());
            assertThat(((Number) after.get("published_offset")).longValue()).as("the outbox records the second copy")
                    .isEqualTo(copiesOfX.get(1).offset());
            List<DeliveryLog.Entry> ofX = DeliveryLog.read(deliveries).stream().filter(d -> d.eventId().equals(x)).toList();
            assertThat(ofX).extracting(DeliveryLog.Entry::offset, DeliveryLog.Entry::result).containsExactly(
                    org.assertj.core.groups.Tuple.tuple(firstCopy.offset(), "Completed"),
                    org.assertj.core.groups.Tuple.tuple(copiesOfX.get(1).offset(), "AlreadyComplete"));
            assertThat(db.jdbc.sql("""
                    SELECT kafka_offset FROM consumer_processed_events WHERE consumer_group = :g AND event_id = :id::uuid""")
                    .param("g", group).param("id", x).query(Long.class).list())
                    .as("one marker for X, from its first delivery").containsExactly(firstCopy.offset());
            assertThat(markers(db, group)).isEqualTo(outboxRows(db));
            nothingParkedOrQuarantined(db);
            int moved = offsetsSound(db, t, group, start);
            validateFinal(db, t, w);
            assertThat(relayOut + workerOut).doesNotContain(RUNTIME_PASSWORD);
            evidence("S2 relay-after-ack: %s; X=%s first_copy=%s second_copy=%s; first_copy_processed_ms=%d "
                            + "drained_ms=%d deliveries_of_X=%s snapshot_after_first=%s snapshot_final=%s "
                            + "partitions_committed=%d", killed, x, firstCopy.coordinates(),
                    copiesOfX.get(1).coordinates(), firstProcessedMs, drainedMs,
                    ofX.stream().map(d -> d.offset() + "/" + d.result()).toList(), afterFirst,
                    new LedgerValidation(db.jdbc).snapshot(t), moved);
        }
    }

    // ---- 3. worker killed after its database commit, before the offset commit ---------------------------------------

    @Test
    @Order(3)
    void workerKilledAfterDatabaseCommitBeforeOffsetCommitIsRedeliveredWithoutASecondEffect() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = group();
            Map<TopicPartition, Long> start = positionAtEnd(group);
            CrashWorkload w = CrashWorkload.generate(2026_1220_03L, 12, "");
            w.apply(t, issuing(db), paying(db));
            ChildProcess relay = start("relay", ChildProcess.RELAY, List.of(), relayEnv(url(db), "relay", 50));
            await("everything published before the worker starts", DRAIN, () -> published(db) == outboxRows(db));
            stopCleanly(relay);

            Path log1 = dir.resolve("crash-worker.deliveries");
            Path barrier = dir.resolve("worker-commit.barrier");
            ChildProcess crash = start("crash-worker", ChildProcess.CRASH_WORKER,
                    List.of(log1.toString(), "before-commit", barrier.toString()), workerEnv(url(db), "crash-worker", group));
            Map<String, String> ev = awaitBarrier(crash, barrier, Duration.ofMinutes(2));
            Map<TopicPartition, Long> due = new HashMap<>();
            for (String part : ev.get("offsets").split(",")) {
                String[] f = part.split(":");
                due.put(new TopicPartition(f[0], Integer.parseInt(f[1])), Long.parseLong(f[2]));
            }
            assertThat(due).isNotEmpty();

            // Pre-crash evidence: the offsets about to be committed cover only records whose markers committed.
            Set<String> markedBefore = markerCoordinates(db, group);
            for (Map.Entry<TopicPartition, Long> d : due.entrySet()) {
                for (Rec r : records(t, start)) {
                    if (r.topic().equals(d.getKey().topic()) && r.partition() == d.getKey().partition()
                            && r.offset() < d.getValue()) {
                        assertThat(markedBefore).as("record %s is below the offset to commit", r.coordinates())
                                .contains(r.coordinates());
                    }
                }
            }
            ChildProcess.Termination killed = crash.kill();

            // The offsets were genuinely not committed: the broker still has the group's starting offsets.
            Map<TopicPartition, OffsetAndMetadata> afterKill = committed(group);
            for (TopicPartition tp : due.keySet()) {
                assertThat(afterKill.get(tp).offset()).as("%s not committed", tp).isEqualTo(start.get(tp))
                        .isLessThan(due.get(tp));
            }
            Set<String> committedWork = markerCoordinates(db, group);         // work done, offsets not acknowledged
            assertThat(committedWork).as("markers committed before the kill").isNotEmpty();
            assertThat(committedWork).allSatisfy(c -> {
                String[] f = c.split(":");
                assertThat(Long.parseLong(f[2])).as("%s is beyond the committed offset", c)
                        .isGreaterThanOrEqualTo(afterKill.get(new TopicPartition(f[0], Integer.parseInt(f[1]))).offset());
            });
            String beforeReplacement = new LedgerValidation(db.jdbc).snapshot(t);

            long killedAt = System.nanoTime();
            Path log2 = dir.resolve("replacement.deliveries");
            ChildProcess replacement = start("replacement", ChildProcess.CRASH_WORKER, List.of(log2.toString()),
                    workerEnv(url(db), "replacement", group));
            long redeliveredMs = await("the replacement receives the processed notifications again", DRAIN,
                    () -> DeliveryLog.read(log2).stream().map(d -> d.topic() + ":" + d.partition() + ":" + d.offset())
                            .collect(Collectors.toSet()).containsAll(committedWork));
            await("drained", DRAIN, () -> drained(db, group));
            long drainedMs = (System.nanoTime() - killedAt) / 1_000_000;
            String workerOut = stopCleanly(replacement);

            List<DeliveryLog.Entry> again = DeliveryLog.read(log2).stream()
                    .filter(d -> committedWork.contains(d.topic() + ":" + d.partition() + ":" + d.offset())).toList();
            assertThat(again).as("redelivered, found complete, nothing done twice")
                    .allSatisfy(d -> assertThat(d.result()).isEqualTo("AlreadyComplete"));
            assertThat(markerCoordinates(db, group)).as("markers keep their first delivery").containsAll(committedWork);
            assertThat(markers(db, group)).isEqualTo(outboxRows(db));
            assertThat(stat(workerOut, "alreadyComplete")).isGreaterThanOrEqualTo(committedWork.size());
            nothingParkedOrQuarantined(db);
            int moved = offsetsSound(db, t, group, start);
            validateFinal(db, t, w);
            evidence("S3 worker-after-db-commit: %s; offsets_at_barrier=%s committed_after_kill=start; "
                            + "marked_but_unacknowledged=%d redelivered_as_AlreadyComplete=%d; takeover_to_redelivery_ms=%d "
                            + "drained_ms=%d snapshot_before_replacement=%s snapshot_final=%s partitions_committed=%d",
                    killed, ev.get("offsets"), committedWork.size(), again.size(), redeliveredMs, drainedMs,
                    beforeReplacement, new LedgerValidation(db.jdbc).snapshot(t), moved);
        }
    }

    // ---- 4. recovery worker killed after a successful redrive, before RECOVERED is recorded ------------------------

    @Test
    @Order(4)
    void recoveryWorkerKilledAfterRedriveBeforeRecordingIsTakenOverAndCompletesFromTheMarker() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = group();
            Map<TopicPartition, Long> start = positionAtEnd(group);
            CrashWorkload w = CrashWorkload.generate(2026_1220_04L, 10, "");
            w.apply(t, issuing(db), paying(db));
            // inv-5 is issued before its single, exact payment, so that payment never waits for an invoice; the
            // workload's repeated delivery is of inv-0's payment, so nothing else notifies about this one.
            UUID poisoned = db.jdbc.sql("SELECT id FROM payments WHERE invoice_ref = 'inv-5'").query(UUID.class).single();
            JdbcClient owner = owner(db);
            owner.sql("""
                    CREATE FUNCTION it_refuse_payment() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        RAISE EXCEPTION 'injected business refusal' USING ERRCODE = 'check_violation';
                    END $$""").update();
            owner.sql("CREATE TRIGGER it_refuse_payment BEFORE UPDATE ON payments FOR EACH ROW WHEN (OLD.id = '"
                    + poisoned + "') EXECUTE FUNCTION it_refuse_payment()").update();

            Map<String, String> wEnv = workerEnv(url(db), "worker", group);
            wEnv.put("LEDGERFLOW_RECON_PROCESSING_ATTEMPTS", "2");
            ChildProcess relay = start("relay", ChildProcess.RELAY, List.of(), relayEnv(url(db), "relay", 50));
            ChildProcess worker = start("worker", ChildProcess.WORKER, List.of(), wEnv);
            await("pay-0 parked, everything else processed", DRAIN, () -> published(db) == outboxRows(db)
                    && count(db, "SELECT count(*) FROM consumer_parked_notifications") == 1
                    && markers(db, group) == outboxRows(db) - 1 && pending(db) == 1);
            stopCleanly(relay);
            stopCleanly(worker);
            owner.sql("DROP TRIGGER it_refuse_payment ON payments").update();
            assertThat(db.jdbc.sql("SELECT reconciliation_state FROM payments WHERE id = :id").param("id", poisoned)
                    .query(String.class).single()).isEqualTo("PENDING_EVALUATION");

            Path barrier = dir.resolve("recovery.barrier");
            ChildProcess crash = start("crash-recovery", ChildProcess.CRASH_RECOVERY, List.of(barrier.toString()),
                    recoveryEnv(url(db), "crash-recovery", group));
            Map<String, String> ev = awaitBarrier(crash, barrier, Duration.ofMinutes(2));
            UUID item = UUID.fromString(ev.get("failed_record_id"));
            assertThat(ev.get("result")).isEqualTo("Completed");

            // Pre-crash evidence: the redrive committed (marker, payment reconciled), the recovery is still LEASED.
            Map<String, Object> leased = state(db, item);
            assertThat(leased.get("status")).isEqualTo("LEASED");
            assertThat(leased.get("lease_token")).isEqualTo(ev.get("lease_token"));
            assertThat(leased.get("lease_owner")).isEqualTo("recovery:crash-recovery");
            assertThat(leased.get("completion")).isNull();
            assertThat(markers(db, group)).as("the redrive wrote the marker").isEqualTo(outboxRows(db));
            String redriven = new LedgerValidation(db.jdbc).snapshot(t);
            List<String> redrivenRows = new LedgerValidation(db.jdbc).financialRows(t);
            assertThat(db.jdbc.sql("SELECT reconciliation_state FROM payments WHERE id = :id").param("id", poisoned)
                    .query(String.class).single()).isEqualTo("RECONCILED");

            ChildProcess.Termination killed = crash.kill();
            assertThat(state(db, item).get("status")).as("nothing recorded by the killed worker").isEqualTo("LEASED");
            ChildProcess successor = start("recovery-b", ChildProcess.RECOVERY, List.of(),
                    recoveryEnv(url(db), "recovery-b", group));
            long recoveredMs = await("the successor takes the lease over and records RECOVERED", Duration.ofMinutes(2),
                    () -> "RECOVERED".equals(state(db, item).get("status")));
            String recoveryOut = stopCleanly(successor);

            Map<String, Object> done = state(db, item);
            assertThat(done.get("completion")).as("completed from the existing marker").isEqualTo("ALREADY_COMPLETE");
            assertThat(done.get("last_actor")).isEqualTo("recovery:recovery-b");
            assertThat(done.get("lease_token")).isNull();
            List<String> history = db.jdbc.sql("""
                    SELECT event || '/' || to_status || '/' || actor || '/' || COALESCE(lease_token::text, '-')
                           || '/' || COALESCE(completion, '-')
                      FROM consumer_recovery_events WHERE failed_record_id = :id ORDER BY seq""")
                    .param("id", item).query(String.class).list();
            assertThat(history).as("enrolled, leased by the killed worker, taken over after expiry, completed")
                    .anySatisfy(h -> assertThat(h).contains("/LEASED/recovery:crash-recovery/" + ev.get("lease_token")))
                    .anySatisfy(h -> assertThat(h).contains("/LEASED/recovery:recovery-b/"))
                    .anySatisfy(h -> assertThat(h).contains("/RECOVERED/recovery:recovery-b/-/ALREADY_COMPLETE"));
            assertThat(history.getLast()).contains("/RECOVERED/recovery:recovery-b/");
            assertThat(history.stream().filter(h -> h.contains("/RECOVERED/")).count()).isEqualTo(1);
            assertThat(new LedgerValidation(db.jdbc).snapshot(t)).as("financial records unchanged by the takeover")
                    .isEqualTo(redriven);
            assertThat(new LedgerValidation(db.jdbc).financialRows(t))
                    .as("every financial row and marker, every column, unchanged by the takeover")
                    .containsExactlyElementsOf(redrivenRows);
            assertThat(markers(db, group)).isEqualTo(outboxRows(db));
            assertThat(count(db, "SELECT count(*) FROM consumer_quarantine")).isZero();
            int moved = offsetsSound(db, t, group, start);
            validateFinal(db, t, w);
            assertThat(recoveryOut).doesNotContain(RUNTIME_PASSWORD);
            evidence("S4 recovery-after-redrive: %s; item=%s lease_token=%s; takeover_and_completion_ms=%d history=%s "
                    + "financial_rows_compared=%d rows_by_table=%s snapshot=%s partitions_committed=%d", killed, item,
                    ev.get("lease_token"), recoveredMs, history, redrivenRows.size(), rowsByTable(redrivenRows),
                    redriven, moved);
        }
    }

    private static Map<String, Long> rowsByTable(List<String> rows) {
        return rows.stream().collect(java.util.stream.Collectors.groupingBy(r -> r.substring(0, r.indexOf(' ')),
                java.util.TreeMap::new, java.util.stream.Collectors.counting()));
    }

    private static Map<String, Object> state(Database db, UUID item) {
        return db.jdbc.sql("""
                SELECT status, lease_token::text AS lease_token, lease_owner, completion, last_actor
                  FROM consumer_recovery_state WHERE failed_record_id = :id""").param("id", item).query().singleRow();
    }

    // ---- 5. broker restarted with its storage kept, while the pipeline runs -----------------------------------------

    @Test
    @Order(5)
    void brokerRestartWithPreservedStorageWhileThePipelineRunsLosesAndDuplicatesNoEffect() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = group();
            Map<TopicPartition, Long> start = positionAtEnd(group);
            Map<String, UUID> idsBefore = topicIds();
            CrashWorkload w = CrashWorkload.generate(2026_1220_05L, 15, "");
            InvoiceIssuanceService issuing = issuing(db);
            PaymentIntake paying = paying(db);
            int a = w.steps().size() / 3;
            int b = w.steps().size() * 2 / 3;
            // The first invoice issued in the second third: its notifications (invoice and payments share its key)
            // are held before processing, behind a releasable barrier, across the broker restart.
            String heldRef = w.steps().subList(a, b).stream().filter(s -> s instanceof CrashWorkload.Issue)
                    .map(s -> ((CrashWorkload.Issue) s).ref()).findFirst().orElseThrow();
            String heldSuffix = "/" + CrashWorkload.SOURCE + "/" + heldRef;
            Path hold = dir.resolve("hold.barrier");
            Path release = dir.resolve("hold.release");
            Path deliveries = dir.resolve("s5-deliveries.log");
            ChildProcess relay = start("relay", ChildProcess.RELAY, List.of(), relayEnv(url(db), "relay", 5));
            ChildProcess worker = start("worker", ChildProcess.CRASH_WORKER, List.of(deliveries.toString(), "hold",
                    heldSuffix, hold.toString(), release.toString()), workerEnv(url(db), "worker", group));
            w.apply(t, issuing, paying, 0, a);
            await("the first third drained", DRAIN, () -> drained(db, group));

            w.apply(t, issuing, paying, a, b);
            Map<String, String> held = awaitBarrier(worker, hold, Duration.ofMinutes(2));
            TopicPartition heldTp = new TopicPartition(held.get("topic"), Integer.parseInt(held.get("partition")));
            long heldOffset = Long.parseLong(held.get("offset"));
            String heldEvent = held.get("event_id");
            await("the second third published", DRAIN, () -> published(db) == outboxRows(db));

            // Pre-stop evidence: the held notification is in Kafka, unprocessed (no marker) and unacknowledged.
            assertThat(records(t, start)).as("the held notification is in Kafka")
                    .anySatisfy(r -> assertThat(r.coordinates()).isEqualTo(heldTp.topic() + ":" + heldTp.partition()
                            + ":" + heldOffset));
            assertThat(markerEventIds(db, group)).as("the held notification is unprocessed").doesNotContain(heldEvent);
            Map<TopicPartition, OffsetAndMetadata> beforeStop = committed(group);
            assertThat(beforeStop.get(heldTp).offset()).as("the held notification is unacknowledged")
                    .isLessThanOrEqualTo(heldOffset);
            long markersWhenStopped = markers(db, group);
            long publishedWhenStopped = published(db);
            long unfinishedWhenStopped = publishedWhenStopped - markersWhenStopped;

            var docker = BROKER.getDockerClient();
            String id = BROKER.getContainerId();
            String startedBefore = docker.inspectContainerCmd(id).exec().getState().getStartedAt();
            long stopAt = System.nanoTime();
            docker.stopContainerCmd(id).withTimeout(30).exec();
            assertThat(docker.inspectContainerCmd(id).exec().getState().getRunning()).isFalse();
            w.apply(t, issuing, paying, b, w.steps().size());               // accepted with no broker at all
            long rows = outboxRows(db);
            assertThat(published(db)).as("nothing more can be published while the broker is down")
                    .isEqualTo(publishedWhenStopped).isLessThan(rows);
            healthy(relay, worker);
            docker.startContainerCmd(id).exec();
            awaitBrokerReady();
            long downMs = (System.nanoTime() - stopAt) / 1_000_000;
            assertThat(docker.inspectContainerCmd(id).exec().getState().getStartedAt())
                    .as("the broker process really restarted").isNotEqualTo(startedBefore);
            assertThat(topicIds()).as("topic identity preserved with the storage").isEqualTo(idsBefore);
            Map<TopicPartition, OffsetAndMetadata> afterRestart = committed(group);
            assertThat(markerEventIds(db, group)).as("still held after the restart").doesNotContain(heldEvent);
            assertThat(afterRestart.get(heldTp).offset()).as("still unacknowledged after the restart")
                    .isLessThanOrEqualTo(heldOffset);

            long releasedAt = System.nanoTime();
            Files.writeString(release, "release\n");
            await("drained after the restart and the release", DRAIN, () -> drained(db, group));
            long drainedMs = (System.nanoTime() - releasedAt) / 1_000_000;
            healthy(relay, worker);
            String relayOut = stopCleanly(relay);
            String workerOut = stopCleanly(worker);
            Map<TopicPartition, OffsetAndMetadata> fin = committed(group);

            // Offsets compared at three snapshots (before the stop, after the restart, at the end); nothing is
            // claimed about the moments in between.
            for (TopicPartition tp : partitions()) {
                long s0 = beforeStop.get(tp).offset();
                long s1 = afterRestart.get(tp).offset();
                long s2 = fin.get(tp).offset();
                assertThat(s1).as("%s after the restart vs before the stop", tp).isGreaterThanOrEqualTo(s0);
                assertThat(s2).as("%s at the end vs after the restart", tp).isGreaterThanOrEqualTo(s1);
                assertThat(fin.get(tp).metadata()).isEqualTo(afterRestart.get(tp).metadata())
                        .isEqualTo(beforeStop.get(tp).metadata());
            }
            assertThat(fin.get(heldTp).offset()).as("the held notification acknowledged at the end")
                    .isGreaterThan(heldOffset);
            assertThat(markerEventIds(db, group)).contains(heldEvent);
            List<DeliveryLog.Entry> heldDeliveries = DeliveryLog.read(deliveries).stream()
                    .filter(e -> e.eventId().equals(heldEvent)).toList();
            assertThat(heldDeliveries).as("the held notification processed once, from its first copy")
                    .isNotEmpty().first().satisfies(e -> assertThat(e.result()).isEqualTo("Completed"));
            assertThat(stat(workerOut, "identityChanges")).as("no new incarnation seen").isZero();
            assertThat(stat(workerOut, "halted")).isZero();
            assertThat(stat(workerOut, "unstampedOffsets")).isZero();
            assertThat(stat(workerOut, "quarantined")).isZero();
            Map<String, Long> copies = copies(records(t, start));
            assertThat(copies.keySet()).containsExactlyInAnyOrderElementsOf(markerEventIds(db, group));
            assertThat(markers(db, group)).isEqualTo(rows);
            nothingParkedOrQuarantined(db);
            int moved = offsetsSound(db, t, group, start);
            validateFinal(db, t, w);
            assertThat(relayOut + workerOut).doesNotContain(RUNTIME_PASSWORD);
            evidence("S5 broker-restart: held=%s:%d:%d event=%s; committed_held_partition before_stop=%d "
                            + "after_restart=%d final=%d; down_ms=%d (stop, accept %d steps without a broker, start, ready) "
                            + "published_when_stopped=%d markers_when_stopped=%d unfinished_when_stopped=%d rows=%d "
                            + "drained_after_release_ms=%d held_deliveries=%s duplicated_notifications=%d "
                            + "commit_failures=%d identity_unavailable=%d partitions_committed=%d offsets_before_stop=%s "
                            + "offsets_after_restart=%s offsets_final=%s snapshot=%s",
                    heldTp.topic(), heldTp.partition(), heldOffset, heldEvent, beforeStop.get(heldTp).offset(),
                    afterRestart.get(heldTp).offset(), fin.get(heldTp).offset(), downMs, w.steps().size() - b,
                    publishedWhenStopped, markersWhenStopped, unfinishedWhenStopped, rows, drainedMs,
                    heldDeliveries.stream().map(e -> e.offset() + "/" + e.result()).toList(),
                    copies.values().stream().filter(c -> c > 1).count(), stat(workerOut, "commitFailures"),
                    stat(workerOut, "identityUnavailable"), moved, offsets(beforeStop), offsets(afterRestart),
                    offsets(fin), new LedgerValidation(db.jdbc).snapshot(t));
        }
    }

    private static String offsets(Map<TopicPartition, OffsetAndMetadata> m) {
        return m.entrySet().stream().sorted(Map.Entry.comparingByKey(java.util.Comparator.comparing(TopicPartition::toString)))
                .map(e -> e.getKey().topic().replace("ledger.", "").replace(".v1", "") + "-" + e.getKey().partition()
                        + "=" + e.getValue().offset()).collect(java.util.stream.Collectors.joining(","));
    }

    private void healthy(ChildProcess... ps) {
        for (ChildProcess p : ps) {
            assertThat(p.isAlive()).as("%s is running%n%s", p.name(), p.tail()).isTrue();
        }
    }

    private void awaitBrokerReady() throws InterruptedException {
        await("the broker to answer after its restart", Duration.ofMinutes(2), () -> {
            try {
                return BROKER_ADMIN.describeCluster().nodes().get(5, java.util.concurrent.TimeUnit.SECONDS).size() == 1
                        && topicIds().size() == dev.ledgerflow.events.EventType.values().length;
            } catch (Exception e) {
                return false;
            }
        });
    }

    // ---- 6. PostgreSQL unreachable for the worker while notifications arrive ----------------------------------------

    @Test
    @Order(6)
    void aTemporaryDatabaseOutageAcknowledgesNothingParksNothingAndRecovers() throws Exception {
        try (Database db = new Database(); TcpProxy proxy = new TcpProxy(POSTGRES.getHost(), POSTGRES.getMappedPort(5432))) {
            DisposableDatabases.registerForwarder(proxy.port(), POSTGRES.getMappedPort(5432));
            String viaProxy = DisposableDatabases.requireDisposable("worker via proxy",
                    "jdbc:postgresql://127.0.0.1:" + proxy.port() + "/" + db.name);
            TenantId t = db.tenant();
            String group = group();
            Map<TopicPartition, Long> start = positionAtEnd(group);
            CrashWorkload w = CrashWorkload.generate(2026_1220_06L, 12, "");

            // Small business budgets: if an outage counted against them, notifications would be parked quickly.
            Map<String, String> wEnv = workerEnv(viaProxy, "worker", group);
            wEnv.putAll(Map.of("LEDGERFLOW_RECON_PROCESSING_ATTEMPTS", "2", "LEDGERFLOW_RECON_WAKE_ATTEMPTS", "2",
                    "LEDGERFLOW_RECON_NOT_FOUND_ATTEMPTS", "2", "LEDGERFLOW_DB_CONNECT_TIMEOUT_MS", "2000",
                    "LEDGERFLOW_DB_SOCKET_TIMEOUT_MS", "10000", "LEDGERFLOW_DB_STATEMENT_TIMEOUT_MS", "5000",
                    "LEDGERFLOW_DB_POOL_TIMEOUT_MS", "2000"));
            ChildProcess worker = start("worker", ChildProcess.WORKER, List.of(), wEnv);
            await("the worker owns its partitions", Duration.ofMinutes(2),
                    () -> worker.output().contains(": assigned [") && worker.isAlive());

            int cut = proxy.outage();
            long outageAt = System.nanoTime();
            w.apply(t, issuing(db), paying(db));                             // the API's database is fine
            ChildProcess relay = start("relay", ChildProcess.RELAY, List.of(), relayEnv(url(db), "relay", 50));
            long rows = outboxRows(db);
            await("everything published during the outage", DRAIN, () -> published(db) == rows);
            // One and the same record must be attempted unsuccessfully more often than any business budget (2).
            int budget = 2;
            await("one record failed more often than its business budget during the outage", DRAIN,
                    () -> maxFailedAttempts(worker.output()).getValue() > budget + 1 && proxy.refused() > 0);
            Map.Entry<String, Long> mostFailed = maxFailedAttempts(worker.output());
            String[] coord = mostFailed.getKey().split("@");
            TopicPartition failedTp = new TopicPartition(coord[0].substring(0, coord[0].lastIndexOf('-')),
                    Integer.parseInt(coord[0].substring(coord[0].lastIndexOf('-') + 1)));
            long failedOffset = Long.parseLong(coord[1]);
            Rec failedRec = records(t, start).stream().filter(r -> r.topic().equals(failedTp.topic())
                    && r.partition() == failedTp.partition() && r.offset() == failedOffset).findFirst().orElseThrow();

            // During the outage: nothing acknowledged, nothing marked, parked, quarantined or recorded.
            Map<TopicPartition, OffsetAndMetadata> during = committed(group);
            for (TopicPartition tp : partitions()) {
                assertThat(during.get(tp).offset()).as("%s not acknowledged during the outage", tp).isEqualTo(start.get(tp));
            }
            assertThat(markers(db, group)).isZero();
            assertThat(count(db, "SELECT count(*) FROM consumer_failed_records")).isZero();
            nothingParkedOrQuarantined(db);
            assertThat(count(db, "SELECT count(*) FROM allocations")).isZero();
            assertThat(pending(db)).isEqualTo(w.payments());
            assertThat(during.get(failedTp).offset()).as("the repeatedly failed record is unacknowledged")
                    .isLessThanOrEqualTo(failedOffset);
            assertThat(markerEventIds(db, group)).doesNotContain(failedRec.eventId());
            healthy(worker);
            long mostFailedDuring = mostFailed.getValue();
            long failedDuring = worker.output().lines().filter(l -> l.contains("not acknowledged, retrying")).count();
            String snapshotDuring = new LedgerValidation(db.jdbc).snapshot(t);

            proxy.restore();
            long outageMs = (System.nanoTime() - outageAt) / 1_000_000;
            long restoredAt = System.nanoTime();
            await("drained after connectivity returned", DRAIN, () -> drained(db, group));
            long drainedMs = (System.nanoTime() - restoredAt) / 1_000_000;
            String relayOut = stopCleanly(relay);
            String workerOut = stopCleanly(worker);

            nothingParkedOrQuarantined(db);
            assertThat(markerEventIds(db, group)).as("the repeatedly failed record processed after the restore")
                    .contains(failedRec.eventId());
            assertThat(committed(group).get(failedTp).offset()).isGreaterThan(failedOffset);
            List<String> categories = db.jdbc.sql("SELECT DISTINCT category FROM consumer_retry_attempts")
                    .query(String.class).list();
            assertThat(categories).as("only infrastructure failures were recorded, if any").isSubsetOf("INFRASTRUCTURE");
            assertThat(stat(workerOut, "parked")).isZero();
            assertThat(stat(workerOut, "quarantined")).isZero();
            assertThat(markers(db, group)).isEqualTo(rows);
            int moved = offsetsSound(db, t, group, start);
            validateFinal(db, t, w);
            assertThat(relayOut + workerOut).doesNotContain(RUNTIME_PASSWORD);
            evidence("S6 database-outage: most_failed_record=%s event=%s failed_attempts_during_outage=%d "
                            + "business_budget=%d committed_on_its_partition_during=%d; sockets_cut=%d connections_refused=%d failed_deliveries_during_outage=%d "
                            + "outage_ms=%d drained_after_restore_ms=%d failure_rows_after=%d categories=%s worker_failures=%d "
                            + "partitions_committed=%d snapshot_during=%s snapshot_final=%s", mostFailed.getKey(), failedRec.eventId(),
                    mostFailedDuring, budget, during.get(failedTp).offset(), cut, proxy.refused(),
                    failedDuring, outageMs, drainedMs, count(db, "SELECT count(*) FROM consumer_failed_records"),
                    categories, stat(workerOut, "failures"), moved, snapshotDuring,
                    new LedgerValidation(db.jdbc).snapshot(t));
        }
    }

    private static final java.util.regex.Pattern FAILED = java.util.regex.Pattern.compile(
            ": (\\S+-\\d+@\\d+) not processed \\(attempt \\d+\\); not acknowledged, retrying");

    /** The coordinates the worker logged as failed most often, and how often: one record's repeated attempts. */
    private static Map.Entry<String, Long> maxFailedAttempts(String output) {
        Map<String, Long> byRecord = new java.util.HashMap<>();
        output.lines().map(FAILED::matcher).filter(java.util.regex.Matcher::find)
                .forEach(m -> byRecord.merge(m.group(1), 1L, Long::sum));
        return byRecord.entrySet().stream().max(Map.Entry.comparingByValue()).orElse(Map.entry("-@-", 0L));
    }
}
