package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.persistence.BusinessPostingAudit;
import dev.ledgerflow.persistence.LedgerAudit;
import dev.ledgerflow.persistence.TenantRepository;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.JsonNode;

/**
 * LedgerSim (Stage 1F) against the real API and a disposable PostgreSQL database.
 *
 * <p>The Python CLI generates a dataset with its independently computed ground truth, replays it
 * over HTTP into this test's API (never the live database: the container is created by this JVM),
 * and compares every response and every tenant's dashboard with that truth. The test then runs
 * both existing financial audits and compares raw table counts with the truth.
 *
 * <p>Skipped, with a visible reason, when {@code python3} is not available.
 */
class LedgerSimFixtureIT extends ApiTestSupport {

    @TempDir
    Path temp;

    private static final Path LEDGERSIM = Path.of(System.getProperty("user.dir")).resolve("../ledgersim").normalize();

    /** Upper bound for any single CLI invocation; a hung process is killed when it expires. */
    private static final Duration GENERATE_TIMEOUT = Duration.ofMinutes(5);
    private static final Duration REPLAY_TIMEOUT = Duration.ofMinutes(10);

    private String run(List<String> command, Duration timeout) throws IOException, InterruptedException {
        return run(command, timeout, true);
    }

    private String run(List<String> command, Duration timeout, boolean mustSucceed)
            throws IOException, InterruptedException {
        Path log = Files.createTempFile(temp, "ledgersim-", ".log");
        BoundedProcess.Result r = BoundedProcess.run(LEDGERSIM, command, timeout, log);
        assertThat(r.timedOut()).as("killed after %s: %s%n%s", timeout, command, r.output()).isFalse();
        if (mustSucceed) {
            assertThat(r.exitCode()).as("%s%n%s", command, r.output()).isZero();
        }
        return r.output();
    }

    private static List<String> ledgersim(String... args) {
        List<String> c = new ArrayList<>(List.of("python3", "-m", "ledgersim"));
        c.addAll(List.of(args));
        return c;
    }

    private boolean pythonAvailable() {
        try {
            BoundedProcess.Result r = BoundedProcess.run(temp, List.of("python3", "--version"), Duration.ofSeconds(30),
                    temp.resolve("python-version.txt"));
            return !r.timedOut() && r.exitCode() == 0 && Files.isDirectory(LEDGERSIM);
        } catch (IOException | InterruptedException e) {
            return false;
        }
    }

    private record Fixture(Path dir, JsonNode manifest, JsonNode truth, List<TenantId> tenants, JsonNode report) {
    }

    /** Generates, creates the tenants, replays with --verify, and returns what was produced. */
    private Fixture generateAndReplay(String events, int tenants, String distribution, String mode, int workers,
                                      String extraRate) throws Exception {
        assumeTrue(pythonAvailable(), "python3 or the ledgersim directory is not available");
        String prefix = "fx" + hex(3);
        Path dir = temp.resolve("dataset-" + events);
        run(ledgersim("generate", "--events", events, "--seed", "20261219", "--tenants",
                Integer.toString(tenants), "--tenant-prefix", prefix, "--distribution", distribution,
                "--large-amount-rate", extraRate, "--out", dir.toString()), GENERATE_TIMEOUT);
        run(ledgersim("check", dir.toString()), GENERATE_TIMEOUT);

        JsonNode manifest = JSON.readTree(Files.readString(dir.resolve("manifest.json")));
        List<TenantId> ids = new ArrayList<>();
        for (JsonNode t : manifest.get("tenants")) {
            TenantId id = TenantId.of(t.asString());
            new TenantRepository(RUNTIME).ensureExists(id);
            ids.add(id);
        }
        Path reportFile = temp.resolve("report-" + events + ".json");
        List<String> replay = new ArrayList<>(ledgersim("replay", dir.toString(), "--base-url",
                "http://127.0.0.1:" + port, "--execute", "--target-is-disposable-database", "--verify", "--mode",
                mode, "--workers", Integer.toString(workers), "--report", reportFile.toString()));
        run(replay, REPLAY_TIMEOUT);
        return new Fixture(dir, manifest, JSON.readTree(Files.readString(dir.resolve("truth.json"))), ids,
                JSON.readTree(Files.readString(reportFile)));
    }

    private void assertReplayMatchedTheTruth(Fixture f, int events) {
        JsonNode r = f.report();
        assertThat(r.get("sent").asInt()).isEqualTo(events);
        assertThat(r.get("complete").asBoolean()).as("every delivery processed").isTrue();
        assertThat(r.get("classes").get("mismatch").asInt()).as("responses that differ from the expectation").isZero();
        assertThat(r.get("classes").get("unexpected_failure").asInt()).as("unexpected failures").isZero();
        assertThat(r.get("classes").get("expected_conflict").asInt()).as("expected 409s").isGreaterThan(0);
        assertThat(r.get("aborted_after_too_many_problems").asBoolean()).isFalse();
        assertThat(r.get("verification").get("differences").asInt()).as("dashboard vs ground truth").isZero();
        assertThat(r.get("verification").get("tenants_checked").asInt()).isEqualTo(f.tenants().size());
    }

    private void assertAuditsAndRowCountsMatchTruth(Fixture f) {
        for (TenantId t : f.tenants()) {
            LedgerAudit.Report business = new BusinessPostingAudit(RUNTIME).run(t);
            assertThat(business.nonZero()).as("business audit of %s", t).isEmpty();
            JsonNode truth = f.truth().get("tenants").get(t.value());
            JsonNode d = truth.get("dashboard");
            assertThat(count("invoices", t)).as("invoices %s", t).isEqualTo(truth.get("unique_business").get("invoices").asLong());
            assertThat(count("payments", t)).as("payments %s", t).isEqualTo(truth.get("unique_business").get("payments").asLong());
            assertThat(count("allocations", t)).as("allocations %s", t).isEqualTo(d.get("allocations").get("count").asLong());
            assertThat(count("journal_transactions", t)).as("journals %s", t)
                    .isEqualTo(truth.get("financial_effects").get("journals_total").asLong());
            assertThat(count("payment_ingest", t)).as("stored deliveries %s", t)
                    .isEqualTo(d.get("payment_events").get("stored").asLong());
            assertThat(RUNTIME.sql("SELECT count(*) FROM reconciliation_exceptions WHERE tenant_id = :t AND status = 'OPEN'")
                    .param("t", t.value()).query(Long.class).single()).as("open review items %s", t)
                    .isEqualTo(d.get("review_items").get("open").asLong());
        }
        assertThat(new LedgerAudit(RUNTIME).run().nonZero()).as("structural ledger audit").isEmpty();
    }

    @Test
    void thousandEventFixtureReplaysInDeliveryOrderMatchesTheTruthAndIsIdempotent() throws Exception {
        Fixture f = generateAndReplay("1000", 3, "uniform", "sequential", 1, "0.01");
        assertReplayMatchedTheTruth(f, 1000);
        assertThat(f.report().get("mode").asString()).isEqualTo("sequential");
        assertAuditsAndRowCountsMatchTruth(f);

        // Submit the whole dataset a second time: every delivery is now a replay or a repeated rejection.
        // The first-pass expectations no longer apply, so the CLI exits 1 (mismatches); that is expected here.
        // What must hold is that nothing is written and nothing fails unexpectedly.
        List<Long> before = footprint(f.tenants());
        String again = run(ledgersim("replay", f.dir().toString(), "--base-url", "http://127.0.0.1:" + port,
                "--execute", "--target-is-disposable-database", "--allow-nonempty-tenants", "--max-problems", "100000",
                "--report", temp.resolve("second-pass.json").toString()), REPLAY_TIMEOUT, false);
        JsonNode second = JSON.readTree(Files.readString(temp.resolve("second-pass.json")));
        assertThat(second.get("classes").get("unexpected_failure").asInt()).as(again).isZero();
        assertThat(footprint(f.tenants())).as("rows after replaying the whole dataset again").isEqualTo(before);
        String verify = run(ledgersim("verify", f.dir().toString(), "--base-url", "http://127.0.0.1:" + port),
                GENERATE_TIMEOUT);
        assertThat(JSON.readTree(verify).get("differences").asInt()).isZero();
        assertAuditsAndRowCountsMatchTruth(f);
    }

    @Test
    void tenThousandEventSkewedFixtureReplaysConcurrentlyPerScenarioAndMatchesTheTruth() throws Exception {
        Fixture f = generateAndReplay("10000", 5, "skewed", "keyed", 8, "0.01");
        assertReplayMatchedTheTruth(f, 10_000);
        assertThat(f.report().get("workers").asInt()).isEqualTo(8);
        assertThat(f.manifest().get("counts").get("events").asInt()).isEqualTo(10_000);
        // Skew: the biggest tenant carries several times the smallest one's events.
        JsonNode byTenant = f.manifest().get("counts").get("events_by_tenant");
        assertThat(byTenant.get(f.tenants().getFirst().value()).asLong())
                .isGreaterThan(3 * byTenant.get(f.tenants().getLast().value()).asLong());
        assertAuditsAndRowCountsMatchTruth(f);
    }

    /** Row counts of every ledger table for the tenants. */
    private static List<Long> footprint(List<TenantId> tenants) {
        List<Long> counts = new ArrayList<>();
        for (String table : List.of("invoices", "payments", "payment_ingest", "payment_ingest_conflicts", "allocations",
                "journal_transactions", "journal_lines", "reconciliation_exceptions")) {
            long total = 0;
            for (TenantId t : tenants) {
                total += count(table, t);
            }
            counts.add(total);
        }
        return counts;
    }
}
