package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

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
import java.util.Map;
import java.util.stream.Stream;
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
 * <p>A missing {@code python3} (or ledgersim directory) is a test failure, never a skip: a silently skipped
 * independent verification would look like a pass. If {@code -Dledgerflow.python.expected=3.14} is given (CI
 * does), the interpreter's version must also start with it.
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

    /** Fails, with the reason, unless python3 runs (and has the expected version, when one is configured). */
    private void requirePython() throws IOException, InterruptedException {
        assertThat(Files.isDirectory(LEDGERSIM)).as("ledgersim directory %s", LEDGERSIM).isTrue();
        BoundedProcess.Result r;
        try {
            r = BoundedProcess.run(temp, List.of("python3", "--version"), Duration.ofSeconds(30),
                    temp.resolve("python-version.txt"));
        } catch (IOException e) {
            throw new AssertionError("python3 is required to run the LedgerSim fixture verification and was not "
                    + "found; this test never skips: " + e.getMessage(), e);
        }
        assertThat(r.timedOut()).as("python3 --version timed out").isFalse();
        assertThat(r.exitCode()).as("python3 --version: %s", r.output()).isZero();
        String expected = System.getProperty("ledgerflow.python.expected", "");
        assertThat(r.output().strip()).as("python version, expected prefix 'Python %s'", expected)
                .startsWith("Python " + expected);
    }

    private record Fixture(Path dir, JsonNode manifest, JsonNode truth, List<TenantId> tenants, JsonNode report) {
    }

    private record Dataset(Path dir, JsonNode manifest, List<TenantId> tenants) {
    }

    /** Generates and checks a dataset, and creates its tenants in the disposable database. */
    private Dataset generate(String events, int tenants, String distribution, String extraRate) throws Exception {
        requirePython();
        String prefix = "fx" + hex(3);
        Path dir = temp.resolve("dataset-" + events + "-" + hex(2));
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
        return new Dataset(dir, manifest, ids);
    }

    /** Replays with --verify through {@code targetPort}; returns the report. The CLI exit code is checked only if asked. */
    private JsonNode replay(Dataset d, int targetPort, String mode, int workers, boolean mustSucceed, String... more)
            throws Exception {
        Path reportFile = temp.resolve("report-" + hex(3) + ".json");
        List<String> replay = new ArrayList<>(ledgersim("replay", d.dir().toString(), "--base-url",
                "http://127.0.0.1:" + targetPort, "--execute", "--target-is-disposable-database", "--verify", "--mode",
                mode, "--workers", Integer.toString(workers), "--report", reportFile.toString()));
        replay.addAll(List.of(more));
        run(replay, REPLAY_TIMEOUT, mustSucceed);
        return JSON.readTree(Files.readString(reportFile));
    }

    private Fixture generateAndReplay(String events, int tenants, String distribution, String mode, int workers,
                                      String extraRate) throws Exception {
        Dataset d = generate(events, tenants, distribution, extraRate);
        JsonNode report = replay(d, port, mode, workers, true);
        return new Fixture(d.dir(), d.manifest(), JSON.readTree(Files.readString(d.dir().resolve("truth.json"))),
                d.tenants(), report);
    }

    private void assertReplayMatchedTheTruth(Fixture f, int events) {
        JsonNode r = f.report();
        assertThat(r.get("sent").asInt()).isEqualTo(events);
        assertThat(r.get("complete").asBoolean()).as("every delivery processed").isTrue();
        assertThat(r.get("classes").get("mismatch").asInt()).as("responses that differ from the expectation").isZero();
        assertThat(r.get("classes").get("unexpected_failure").asInt()).as("unexpected failures").isZero();
        assertThat(r.get("classes").get("expected_conflict").asInt()).as("expected 409s").isGreaterThan(0);
        assertThat(r.get("aborted_after_too_many_problems").asBoolean()).isFalse();
        assertAccountingPartitions(r);
        assertThat(r.get("accounting").get("first_attempt_success").asInt()).as("no fault was injected: no recoveries")
                .isEqualTo(r.get("classes").get("ok").asInt());
        assertThat(r.get("recovery").get("deliveries_with_retries").asInt()).isZero();
        assertThat(r.get("verification").get("differences").asInt()).as("dashboard vs ground truth").isZero();
        assertThat(r.get("verification").get("tenants_checked").asInt()).isEqualTo(f.tenants().size());
    }

    /** Every delivery is in exactly one accounting category, and the categories add up to what was sent. */
    private static void assertAccountingPartitions(JsonNode r) {
        long total = 0;
        for (String category : List.of("first_attempt_success", "recovered_by_idempotent_retry", "expected_conflict",
                "mismatch", "genuine_failure")) {
            total += r.get("accounting").get(category).asLong();
        }
        assertThat(total).as("accounting categories add up to the deliveries sent").isEqualTo(r.get("sent").asLong());
    }

    private void assertAuditsAndRowCountsMatchTruth(Fixture f) throws IOException {
        assertAuditsAndRowCountsMatchTruth(f.dir(), f.truth(), f.tenants());
    }

    /**
     * The three independent opinions on a drained workload: both audits, the dataset-derived validation, and the raw
     * table counts against the oracle. Must only run when nothing is writing: see FinancialValidation.
     */
    private void assertAuditsAndRowCountsMatchTruth(Path dir, JsonNode truthDoc, List<TenantId> tenants)
            throws IOException {
        Map<String, FinancialValidation.Expected> expected = FinancialValidation.fromDataset(dir, truthDoc, JSON);
        for (TenantId t : tenants) {
            List<String> problems = inSnapshot(jdbc -> new FinancialValidation(jdbc).validateFinal(t, expected.get(t.value())));
            assertThat(problems).as("financial validation of %s", t).isEmpty();
        }
        for (TenantId t : tenants) {
            LedgerAudit.Report business = new BusinessPostingAudit(RUNTIME).run(t);
            assertThat(business.nonZero()).as("business audit of %s", t).isEmpty();
            JsonNode truth = truthDoc.get("tenants").get(t.value());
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
        List<String> before = snapshot(f.tenants());
        String again = run(ledgersim("replay", f.dir().toString(), "--base-url", "http://127.0.0.1:" + port,
                "--execute", "--target-is-disposable-database", "--allow-nonempty-tenants", "--max-problems", "100000",
                "--report", temp.resolve("second-pass.json").toString()), REPLAY_TIMEOUT, false);
        JsonNode second = JSON.readTree(Files.readString(temp.resolve("second-pass.json")));
        assertThat(second.get("classes").get("unexpected_failure").asInt()).as(again).isZero();
        assertThat(snapshot(f.tenants())).as("row counts, account balances and counters after replaying the whole "
                + "dataset again").isEqualTo(before);
        String verify = run(ledgersim("verify", f.dir().toString(), "--base-url", "http://127.0.0.1:" + port),
                GENERATE_TIMEOUT);
        assertThat(JSON.readTree(verify).get("differences").asInt()).isZero();
        assertAuditsAndRowCountsMatchTruth(f);
    }

    /**
     * Lost responses after the API accepted a request, and 503s, against the real API through a proxy that injects
     * them. Replay resubmits the identical request. It must be reported as a recovery (never a first-attempt
     * success, never a new financial effect, never a failure), and the ledger must still equal the oracle's
     * truth: one effect per business operation, whatever the client saw.
     */
    @Test
    void lostResponsesAndTemporary503sAreRecoveredByIdenticalResubmissionWithoutDuplicateEffects() throws Exception {
        Dataset d = generate("1000", 3, "uniform", "0.01");
        try (FaultInjectingProxy proxy = new FaultInjectingProxy(port,
                n -> n % 13 == 0 ? FaultInjectingProxy.Fault.LOSE_RESPONSE
                        : n % 13 == 6 ? FaultInjectingProxy.Fault.UNAVAILABLE : FaultInjectingProxy.Fault.NONE)) {
            JsonNode r = replay(d, proxy.port(), "sequential", 1, true, "--retry-backoff", "0");
            assertThat(proxy.lostAfterAcceptance()).as("responses lost after acceptance").isGreaterThan(10);
            assertThat(proxy.unavailable()).as("503s").isGreaterThan(10);

            JsonNode rec = r.get("recovery");
            assertThat(rec.get("recovered_by_idempotent_retry").asInt()).as("every faulted delivery is a recovery")
                    .isEqualTo(proxy.lostAfterAcceptance() + proxy.lostAfterRejection() + proxy.unavailable());
            assertThat(rec.get("retry_exhausted").asInt()).isZero();
            assertThat(rec.get("unknown_outcome").asInt()).isZero();
            assertThat(rec.get("confirmed_replay").asInt())
                    .as("the retry of an accepted-then-lost request was answered as a replay")
                    .isBetween(1, proxy.lostAfterAcceptance());
            assertThat(rec.get("confirmed_replay").asInt() + rec.get("success_after_retry").asInt()
                    + rec.get("expected_rejection_after_retry").asInt())
                    .as("every recovery has exactly one label").isEqualTo(rec.get("recovered_by_idempotent_retry").asInt());
            assertThat(r.get("accounting").get("genuine_failure").asInt()).isZero();
            assertThat(r.get("accounting").get("mismatch").asInt()).isZero();
            assertThat(r.get("accounting").get("first_attempt_success").asInt() + r.get("accounting").get("expected_conflict").asInt()
                    + rec.get("recovered_by_idempotent_retry").asInt()).isEqualTo(1000);
            assertAccountingPartitions(r);
            assertThat(r.get("complete").asBoolean()).isTrue();
            assertThat(r.get("classes").get("unexpected_failure").asInt()).isZero();
            assertThat(r.get("verification").get("differences").asInt()).as("dashboard vs ground truth").isZero();
            assertThat(r.get("recovery").get("list_truncated").asBoolean()).isFalse();
            assertAuditsAndRowCountsMatchTruth(d.dir(), JSON.readTree(Files.readString(d.dir().resolve("truth.json"))), d.tenants());
        }
    }

    /**
     * Retry exhaustion where the commit really happened: the client cannot know, reports a genuine failure with an
     * unknown outcome (never a success), and the ledger nevertheless shows the effect exactly once. Resubmitting
     * the same request afterwards is a replay: nothing changes.
     */
    @Test
    void exhaustedRetriesAfterAnUncertainCommitAreReportedAsFailureWhileTheEffectExistsExactlyOnce() throws Exception {
        Dataset d = generate("300", 2, "uniform", "0.01");
        // The first new payment after delivery 40: its first attempt and its single retry both lose the response.
        int victim = -1;
        String victimBody = null;
        String victimTenant = null;
        try (Stream<String> events = Files.lines(d.dir().resolve("events.jsonl"));
             Stream<String> expected = Files.lines(d.dir().resolve("expected.jsonl"))) {
            List<String> ev = events.toList();
            List<String> ex = expected.toList();
            for (int i = 40; i < ev.size() && victim < 0; i++) {
                JsonNode x = JSON.readTree(ex.get(i));
                if (x.get("status").asInt() == 202 && !x.get("replayed").asBoolean()
                        && "RECEIPT_POSTED".equals(x.get("effect").asString())) {
                    victim = i + 1;
                    victimBody = JSON.readTree(ev.get(i)).get("body").toString();
                    victimTenant = JSON.readTree(ev.get(i)).get("tenant").asString();
                }
            }
        }
        assertThat(victim).isPositive();
        int lostFrom = victim;                         // sequential and no retries before it: the ordinal equals the seq
        try (FaultInjectingProxy proxy = new FaultInjectingProxy(port,
                n -> n == lostFrom || n == lostFrom + 1 ? FaultInjectingProxy.Fault.LOSE_RESPONSE
                        : FaultInjectingProxy.Fault.NONE)) {
            JsonNode r = replay(d, proxy.port(), "sequential", 1, false, "--retries", "1", "--retry-backoff", "0");
            assertThat(proxy.lostAfterAcceptance()).isEqualTo(2);       // the first attempt committed; the retry replayed

            assertThat(r.get("accounting").get("genuine_failure").asInt()).isEqualTo(1);
            assertThat(r.get("classes").get("unexpected_failure").asInt()).isEqualTo(1);
            assertThat(r.get("accounting").get("recovered_by_idempotent_retry").asInt()).isZero();
            assertThat(r.get("recovery").get("retry_exhausted").asInt()).isEqualTo(1);
            assertThat(r.get("recovery").get("unknown_outcome").asInt()).isEqualTo(1);
            JsonNode listed = r.get("recovery").get("deliveries").get(0);
            assertThat(listed.get("seq").asInt()).isEqualTo(victim);
            assertThat(listed.get("result").asString()).isEqualTo("unknown_outcome");
            assertThat(listed.get("attempts").asInt()).isEqualTo(2);
            assertAccountingPartitions(r);
            assertThat(r.get("complete").asBoolean()).isTrue();
            assertThat(r.get("classes").get("mismatch").asInt()).isZero();
            // The client was told nothing, yet the ledger equals the truth: the first attempt had committed.
            assertThat(r.get("verification").get("differences").asInt()).isZero();
            JsonNode truth = JSON.readTree(Files.readString(d.dir().resolve("truth.json")));
            assertAuditsAndRowCountsMatchTruth(d.dir(), truth, d.tenants());

            // An identical resubmission now is a replay: no second effect.
            List<String> before = snapshot(d.tenants());
            Response again = post("/v1/payment-events", TenantId.of(victimTenant), victimBody);
            assertThat(again.status()).isEqualTo(202);
            assertThat(again.json().get("ingestion").get("replayed").asBoolean()).isTrue();
            assertThat(again.json().get("ingestion").get("financial_effect").asString()).isEqualTo("NONE");
            assertThat(snapshot(d.tenants())).isEqualTo(before);
        }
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

    /** Row counts, per-account debit and credit totals and counters of the tenants, in one consistent snapshot. */
    private static List<String> snapshot(List<TenantId> tenants) {
        return inSnapshot(jdbc -> new FinancialValidation(jdbc).snapshot(tenants));
    }
}
