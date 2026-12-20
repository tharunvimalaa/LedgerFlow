package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.persistence.OutboxRepository.Claim;
import dev.ledgerflow.persistence.OutboxRepository.Entry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Stage 2B, publisher leases in PostgreSQL alone (ADR-0014): claims are exclusive while live, recoverable once
 * expired, and only the current token can release or publish. Each test owns a scratch database, because a
 * claim sees every tenant's rows.
 */
class OutboxLeaseIT {

    static final Instant T0 = Instant.parse("2026-01-01T10:00:00.123456Z");
    static final Duration LONG = Duration.ofMinutes(10);

    ScratchDatabase db;
    OutboxRepository outbox;
    TenantId tenant;
    InvoiceIssuanceService issuing;

    @BeforeEach
    void setUp() {
        db = new ScratchDatabase("outbox_lease");
        outbox = new OutboxRepository(db.jdbc);
        tenant = TenantId.of("lease");
        new TenantRepository(db.jdbc).ensureExists(tenant);
        issuing = new InvoiceIssuanceService(db.txm, db.jdbc, Clock.systemUTC(), NotificationMode.OUTBOX);
    }

    @AfterEach
    void tearDown() {
        db.close();
    }

    List<UUID> notifications(int n) {
        for (int i = 0; i < n; i++) {
            issuing.issue(new InvoiceSubmission(tenant, "billing", "inv-" + i, Money.ofMinor(100 + i, CurrencyCode.USD),
                    T0, null));
        }
        return outbox.findByTenant(tenant).stream().map(Entry::eventId).toList();
    }

    Entry row(UUID id) {
        return outbox.find(id).orElseThrow();
    }

    /** Waits, bounded, until the database clock has passed {@code instant}. A condition, not a fixed sleep. */
    void awaitDatabaseTimePast(Instant instant) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!db.jdbc.sql("SELECT now() > :t").param("t", JdbcMapping.toDb(instant)).query(Boolean.class).single()) {
            assertThat(System.nanoTime()).as("database time never passed " + instant).isLessThan(deadline);
            Thread.sleep(5);
        }
    }

    @Test
    void aClaimLeasesDueRowsOldestFirstWithAFreshTokenPerRowInDatabaseTime() {
        List<UUID> ids = notifications(5);
        Instant before = db.jdbc.sql("SELECT now()").query((rs, n) -> JdbcMapping.instant(rs, "now")).single();
        List<Claim> claims = outbox.claim(3, LONG);
        assertThat(claims).hasSize(3);
        assertThat(claims).extracting(Claim::eventId).containsExactlyElementsOf(ids.subList(0, 3));
        assertThat(claims).extracting(Claim::leaseToken).doesNotHaveDuplicates().doesNotContainNull();
        assertThat(claims).extracting(Claim::attempts).containsOnly(1);
        for (Claim c : claims) {
            assertThat(c.leaseExpiresAt()).isAfter(before.plus(LONG).minusSeconds(5)).isBefore(before.plus(LONG).plusSeconds(60));
            Entry stored = row(c.eventId());
            assertThat(stored.leaseToken()).isEqualTo(c.leaseToken());
            assertThat(stored.payload()).isEqualTo(c.payload());
        }
        // The rest are still available; the claimed ones are not.
        assertThat(outbox.claim(10, LONG)).extracting(Claim::eventId).containsExactlyElementsOf(ids.subList(3, 5));
        assertThat(outbox.claim(10, LONG)).isEmpty();
        assertThat(outbox.summary().leased()).isEqualTo(5);
    }

    @Test
    void twoPublishersCannotHoldTheSameLiveLease() throws Exception {
        List<UUID> ids = notifications(3);
        CountDownLatch aClaimed = new CountDownLatch(1);
        CountDownLatch bDone = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            TransactionTemplate tx = new TransactionTemplate(db.txm);
            // A claims inside a transaction it keeps open: its row locks are held while B tries.
            Future<List<Claim>> a = pool.submit(() -> tx.execute(s -> {
                List<Claim> claimed = outbox.claim(10, LONG);
                aClaimed.countDown();
                await(bDone);
                return claimed;
            }));
            assertThat(aClaimed.await(30, TimeUnit.SECONDS)).isTrue();
            // B skips the locked rows instead of waiting for them.
            List<Claim> b = pool.submit(() -> outbox.claim(10, LONG)).get(30, TimeUnit.SECONDS);
            bDone.countDown();
            assertThat(b).isEmpty();
            assertThat(a.get(30, TimeUnit.SECONDS)).extracting(Claim::eventId).containsExactlyElementsOf(ids);
            // After A committed, its leases are live: still nothing for B.
            assertThat(outbox.claim(10, LONG)).isEmpty();
            // And the database refuses a claim of a live lease even when it is attempted directly.
            assertThatThrownBy(() -> db.owner.sql("""
                    UPDATE outbox SET lease_token = gen_random_uuid(), lease_expires_at = now() + interval '1 minute',
                                      attempts = attempts + 1 WHERE event_id = :id""").param("id", ids.getFirst()).update())
                    .hasMessageContaining("under a live lease");
        } finally {
            pool.shutdownNow();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch timed out");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    @Test
    void concurrentClaimersReceiveDisjointRowsAndTogetherAllOfThem() throws Exception {
        List<UUID> ids = notifications(120);
        int threads = 8;
        CyclicBarrier start = new CyclicBarrier(threads);
        ConcurrentLinkedQueue<UUID> claimed = new ConcurrentLinkedQueue<>();
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    for (List<Claim> batch = outbox.claim(7, LONG); !batch.isEmpty(); batch = outbox.claim(7, LONG)) {
                        batch.forEach(c -> claimed.add(c.eventId()));
                    }
                    return null;
                }));
            }
            for (Future<?> f : futures) {
                f.get(60, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
        assertThat(claimed).hasSize(ids.size()).doesNotHaveDuplicates().containsExactlyInAnyOrderElementsOf(ids);
        assertThat(outbox.findByTenant(tenant)).extracting(Entry::attempts).containsOnly(1);
    }

    @Test
    void anExpiredLeaseIsRecoveredByTheNextClaimWithANewToken() throws Exception {
        UUID id = notifications(1).getFirst();
        Claim first = outbox.claim(1, Duration.ofMillis(50)).getFirst();
        // The holder "crashed": it never releases. Once the lease has expired the row is available again.
        awaitDatabaseTimePast(first.leaseExpiresAt());
        Claim second = outbox.claim(1, LONG).getFirst();
        assertThat(second.eventId()).isEqualTo(id);
        assertThat(second.leaseToken()).isNotEqualTo(first.leaseToken());
        assertThat(second.attempts()).isEqualTo(2);
        assertThat(second.payload()).isEqualTo(first.payload());
    }

    @Test
    void aStaleTokenCanNeitherPublishNorReleaseNorDisturbTheNewHolder() throws Exception {
        UUID id = notifications(1).getFirst();
        Claim stale = outbox.claim(1, Duration.ofMillis(50)).getFirst();
        awaitDatabaseTimePast(stale.leaseExpiresAt());
        Claim current = outbox.claim(1, LONG).getFirst();
        Entry before = row(id);

        assertThat(outbox.markPublished(id, stale.leaseToken(), 3, 42)).isFalse();
        assertThat(outbox.release(id, stale.leaseToken(), Duration.ZERO, "stale failure")).isFalse();
        Entry after = row(id);
        assertThat(after.leaseToken()).isEqualTo(current.leaseToken());
        assertThat(after.leaseExpiresAt()).isEqualTo(before.leaseExpiresAt());
        assertThat(after.status()).isEqualTo(OutboxRepository.Status.PENDING);
        assertThat(after.lastError()).isNull();
        assertThat(after.attempts()).isEqualTo(2);

        assertThat(outbox.markPublished(id, current.leaseToken(), 5, 7)).isTrue();
        Entry published = row(id);
        assertThat(published.status()).isEqualTo(OutboxRepository.Status.PUBLISHED);
        assertThat(published.publishedPartition()).isEqualTo(5);
        assertThat(published.publishedOffset()).isEqualTo(7L);
        assertThat(published.leaseToken()).isNull();
        // Published is terminal: no token, old or new, changes it, and it is never claimed again.
        assertThat(outbox.markPublished(id, current.leaseToken(), 6, 8)).isFalse();
        assertThat(outbox.release(id, current.leaseToken(), Duration.ZERO, "late")).isFalse();
        assertThat(outbox.markPublished(id, stale.leaseToken(), 6, 8)).isFalse();
        assertThat(outbox.claim(10, LONG)).isEmpty();
        assertThat(row(id)).usingRecursiveComparison().isEqualTo(published);
        assertThatThrownBy(() -> db.owner.sql("UPDATE outbox SET last_error = 'x' WHERE event_id = :id")
                .param("id", id).update()).hasMessageContaining("published and immutable");
    }

    @Test
    void aReleasedRowWaitsForItsBackoffAndIsNeverDiscardedHoweverOftenItFails() {
        UUID id = notifications(1).getFirst();
        Claim c = outbox.claim(1, LONG).getFirst();
        assertThat(outbox.release(id, c.leaseToken(), Duration.ofMinutes(10), "broker unavailable")).isTrue();
        Entry waiting = row(id);
        assertThat(waiting.leaseToken()).isNull();
        assertThat(waiting.lastError()).isEqualTo("broker unavailable");
        assertThat(waiting.nextAttemptAt()).isAfter(waiting.createdAt().plus(Duration.ofMinutes(9)));
        assertThat(outbox.claim(10, LONG)).as("not due yet").isEmpty();
        assertThat(outbox.summary().retrying()).isOne();

        // Staged as the superuser with triggers off, to avoid waiting 10 minutes (the lifecycle trigger refuses a
        // claim before next_attempt_at). Then fail it many times: it is retried, never dropped.
        db.tamper("UPDATE outbox SET next_attempt_at = now() WHERE event_id = '" + id + "'");
        for (int attempt = 2; attempt <= 25; attempt++) {
            Claim again = outbox.claim(1, LONG).getFirst();
            assertThat(again.attempts()).isEqualTo(attempt);
            assertThat(outbox.release(id, again.leaseToken(), Duration.ZERO, "still failing " + attempt)).isTrue();
        }
        Entry stillThere = row(id);
        assertThat(stillThere.status()).isEqualTo(OutboxRepository.Status.PENDING);
        assertThat(stillThere.attempts()).isEqualTo(25);
        assertThat(stillThere.lastError()).isEqualTo("still failing 25");
        assertThat(outbox.summary().maxPendingAttempts()).isEqualTo(25);
        assertThat(OutboxRepository.boundedError("x".repeat(900))).hasSize(OutboxRepository.MAX_ERROR_LENGTH);
        assertThat(OutboxRepository.boundedError("  ")).isEqualTo("unknown failure");
    }

    @Test
    void theRuntimeRoleCannotDeleteOrRewriteNotifications() {
        UUID id = notifications(1).getFirst();
        for (String sql : List.of("DELETE FROM outbox", "TRUNCATE outbox",
                "UPDATE outbox SET payload = '\\x00'", "UPDATE outbox SET topic = 'x'",
                "UPDATE outbox SET tenant_id = 'other'", "UPDATE outbox SET created_at = now()")) {
            assertThatThrownBy(() -> db.jdbc.sql(sql).update()).as(sql).hasMessageContaining("permission denied");
        }
        Set<UUID> remaining = new HashSet<>(outbox.findByTenant(tenant).stream().map(Entry::eventId).toList());
        assertThat(remaining).containsExactly(id);
    }

    @Test
    void claimArgumentsAreBounded() {
        assertThatThrownBy(() -> outbox.claim(0, LONG)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> outbox.claim(1001, LONG)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> outbox.claim(1, Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> outbox.claim(1, Duration.ofHours(2))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> outbox.release(UUID.randomUUID(), UUID.randomUUID(), Duration.ofHours(2), "x"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ---- publication metadata, raw SQL -----------------------------------------------------------------------

    /** A PUBLISHED transition of the leased row, with the given metadata, as {@code as}. Bypasses the repository. */
    static int publishRaw(org.springframework.jdbc.core.simple.JdbcClient as, Claim c, String publishedAt,
                          Integer partition, Long offset, boolean keepLease) {
        return as.sql("UPDATE outbox SET status = 'PUBLISHED', published_at = " + publishedAt
                        + ", published_partition = :partition, published_offset = :offset"
                        + (keepLease ? "" : ", lease_token = NULL, lease_expires_at = NULL")
                        + " WHERE event_id = :id AND lease_token = :token")
                .param("partition", partition, java.sql.Types.INTEGER)
                .param("offset", offset, java.sql.Types.BIGINT)
                .param("id", c.eventId())
                .param("token", c.leaseToken())
                .update();
    }

    @Test
    void aPublishedRowMustCarryCompleteAndValidKafkaCoordinates() {
        notifications(1);
        Claim c = outbox.claim(1, LONG).getFirst();
        String check = PostgresTestSupport.CHECK_VIOLATION;
        for (var as : List.of(db.jdbc, db.owner)) {
            PostgresTestSupport.assertViolation(() -> publishRaw(as, c, "now()", null, 5L, false), check,
                    "outbox_publication_consistent");
            PostgresTestSupport.assertViolation(() -> publishRaw(as, c, "now()", 3, null, false), check,
                    "outbox_publication_consistent");
            PostgresTestSupport.assertViolation(() -> publishRaw(as, c, "now()", null, null, false), check,
                    "outbox_publication_consistent");
            PostgresTestSupport.assertViolation(() -> publishRaw(as, c, "now()", 3, 5L, true), check,
                    "outbox_publication_consistent");
            PostgresTestSupport.assertViolation(() -> publishRaw(as, c, "now()", 8, 5L, false), check,
                    "outbox_published_partition_range");
            PostgresTestSupport.assertViolation(() -> publishRaw(as, c, "now()", -1, 5L, false), check,
                    "outbox_published_partition_range");
            PostgresTestSupport.assertViolation(() -> publishRaw(as, c, "now()", 3, -1L, false), check,
                    "outbox_published_offset_valid");
            // published_at is the database's time of the transition: missing or chosen freely is refused.
            PostgresTestSupport.assertViolation(() -> publishRaw(as, c, "NULL", 3, 5L, false), "23000",
                    "outbox_lifecycle");
            PostgresTestSupport.assertViolation(() -> publishRaw(as, c, "now() - interval '1 day'", 3, 5L, false),
                    "23000", "outbox_lifecycle");
        }
        // A PENDING row cannot carry coordinates either (for example through a release).
        PostgresTestSupport.assertViolation(() -> db.jdbc.sql("""
                        UPDATE outbox SET lease_token = NULL, lease_expires_at = NULL, last_error = 'x',
                                          next_attempt_at = now(), published_partition = 3, published_offset = 5
                         WHERE event_id = :id""").param("id", c.eventId()).update(), check,
                "outbox_publication_consistent");
        // The repository refuses out-of-range coordinates before reaching the database.
        assertThatThrownBy(() -> outbox.markPublished(c.eventId(), c.leaseToken(), 8, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> outbox.markPublished(c.eventId(), c.leaseToken(), 0, -1))
                .isInstanceOf(IllegalArgumentException.class);
        Entry untouched = row(c.eventId());
        assertThat(untouched.status()).isEqualTo(OutboxRepository.Status.PENDING);
        assertThat(untouched.leaseToken()).isEqualTo(c.leaseToken());
        assertThat(untouched.publishedPartition()).isNull();

        // Complete metadata on the boundaries is accepted, and the row is then terminal.
        assertThat(outbox.markPublished(c.eventId(), c.leaseToken(), 7, 0)).isTrue();
        Entry published = row(c.eventId());
        assertThat(published.publishedPartition()).isEqualTo(7);
        assertThat(published.publishedOffset()).isZero();
        assertThat(published.publishedAt()).isNotNull();
        PostgresTestSupport.assertViolation(() -> db.owner.sql("UPDATE outbox SET published_offset = 1 WHERE event_id = :id")
                .param("id", c.eventId()).update(), "23000", "outbox_lifecycle");
        // Even with every trigger off, the CHECK constraints refuse incomplete metadata.
        assertThatThrownBy(() -> db.tamper("UPDATE outbox SET published_partition = NULL WHERE event_id = '"
                + c.eventId() + "'")).hasMessageContaining("outbox_publication_consistent");
    }
}
