package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.persistence.BusinessPostingAudit;
import dev.ledgerflow.persistence.LedgerAudit;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The benchmark's final correctness check (Stage 1H.0). NOT part of {@code ./mvnw verify}: its name matches neither
 * surefire's nor failsafe's patterns, and without the system properties below it does nothing. The benchmark
 * harness runs it explicitly, after the workload has drained and the API has stopped:
 *
 * <pre>./mvnw -pl api -am verify -Dit.test=BenchmarkVerification -Dledgerflow.bench.jdbc.url=... (see benchmarks/)</pre>
 *
 * <p>It connects to the benchmark's own disposable database as the restricted runtime role and runs, per tenant of
 * the dataset, {@link FinancialValidation#validateFinal} (against LedgerSim's ground truth and per-delivery
 * expectations) and {@code BusinessPostingAudit}, then the whole-database {@code LedgerAudit}, and compares raw
 * row counts with the truth. It never fails on findings: it writes them to a JSON file, and the harness decides
 * (a benchmark with any finding is invalid). It fails only if it could not run.
 */
class BenchmarkVerification {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Test
    void verify() throws Exception {
        String url = System.getProperty("ledgerflow.bench.jdbc.url");
        assumeTrue(url != null, "benchmark verification runs only when the harness passes ledgerflow.bench.* properties");
        Path dataset = Path.of(System.getProperty("ledgerflow.bench.dataset"));
        Path out = Path.of(System.getProperty("ledgerflow.bench.out"));
        JdbcClient jdbc = JdbcClient.create(new DriverManagerDataSource(url, System.getProperty("ledgerflow.bench.user"),
                System.getProperty("ledgerflow.bench.password")));

        JsonNode manifest = JSON.readTree(Files.readString(dataset.resolve("manifest.json")));
        JsonNode truthDoc = JSON.readTree(Files.readString(dataset.resolve("truth.json")));
        Map<String, FinancialValidation.Expected> expected = FinancialValidation.fromDataset(dataset, truthDoc, JSON);

        Map<String, Object> result = new LinkedHashMap<>();
        Map<String, Object> tenants = new LinkedHashMap<>();
        List<String> all = new ArrayList<>();
        for (JsonNode node : manifest.get("tenants")) {
            TenantId t = TenantId.of(node.asString());
            Map<String, Object> r = new LinkedHashMap<>();
            List<String> validation = new FinancialValidation(jdbc).validateFinal(t, expected.get(t.value()));
            r.put("financial_validation_findings", validation);
            Map<String, Long> business = new BusinessPostingAudit(jdbc).run(t).nonZero();
            r.put("business_audit_violations", business);
            List<String> counts = new ArrayList<>();
            JsonNode truth = truthDoc.get("tenants").get(t.value());
            JsonNode d = truth.get("dashboard");
            compare(counts, "invoices", truth.get("unique_business").get("invoices").asLong(), count(jdbc, "invoices", t));
            compare(counts, "payments", truth.get("unique_business").get("payments").asLong(), count(jdbc, "payments", t));
            compare(counts, "allocations", d.get("allocations").get("count").asLong(), count(jdbc, "allocations", t));
            compare(counts, "journals", truth.get("financial_effects").get("journals_total").asLong(),
                    count(jdbc, "journal_transactions", t));
            compare(counts, "stored deliveries", d.get("payment_events").get("stored").asLong(), count(jdbc, "payment_ingest", t));
            compare(counts, "open review items", d.get("review_items").get("open").asLong(), jdbc
                    .sql("SELECT count(*) FROM reconciliation_exceptions WHERE tenant_id = :t AND status = 'OPEN'")
                    .param("t", t.value()).query(Long.class).single());
            r.put("row_count_differences", counts);
            tenants.put(t.value(), r);
            all.addAll(validation);
            all.addAll(business.entrySet().stream().map(e -> t + " " + e.getKey() + "=" + e.getValue()).toList());
            all.addAll(counts);
        }
        // Durability as the application's own kind of connection sees it (same JDBC driver, URL and role), after the run.
        Map<String, Object> session = new LinkedHashMap<>(jdbc.sql("""
                SELECT current_user AS current_user_name, current_setting('fsync') AS fsync,
                       current_setting('synchronous_commit') AS synchronous_commit,
                       current_setting('full_page_writes') AS full_page_writes,
                       current_setting('session_replication_role') AS session_replication_role,
                       current_setting('is_superuser') AS is_superuser
                """).query().singleRow());
        boolean sessionOk = "ledgerflow_runtime".equals(session.get("current_user_name"))
                && "on".equals(session.get("fsync")) && "on".equals(session.get("synchronous_commit"))
                && "on".equals(session.get("full_page_writes")) && "origin".equals(session.get("session_replication_role"))
                && "off".equals(session.get("is_superuser"));
        if (!sessionOk) {
            all.add("application session settings are weakened: " + session);
        }
        result.put("application_session_settings", session);
        result.put("application_session_settings_ok", sessionOk);
        Map<String, Long> structural = new LedgerAudit(jdbc).run().nonZero();
        all.addAll(structural.entrySet().stream().map(e -> "ledger audit " + e.getKey() + "=" + e.getValue()).toList());
        result.put("tenants_checked", tenants.size());
        result.put("tenants", tenants);
        result.put("ledger_audit_violations", structural);
        result.put("total_findings", all.size());
        result.put("findings", all.stream().limit(50).toList());
        Files.writeString(out, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
        assertThat(tenants).isNotEmpty();      // only "could not run" fails the test; findings are the harness's verdict
    }

    private static long count(JdbcClient jdbc, String table, TenantId t) {
        return jdbc.sql("SELECT count(*) FROM " + table + " WHERE tenant_id = :t").param("t", t.value())
                .query(Long.class).single();
    }

    private static void compare(List<String> found, String what, long expected, long actual) {
        if (expected != actual) {
            found.add(what + ": expected " + expected + ", actual " + actual);
        }
    }
}
