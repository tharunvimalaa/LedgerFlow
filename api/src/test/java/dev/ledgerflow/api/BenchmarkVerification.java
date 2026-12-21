package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.persistence.BusinessPostingAudit;
import dev.ledgerflow.persistence.LedgerAudit;
import java.math.BigInteger;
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
 *
 * <p>Stage 2H.0 (ADR-0023): with {@code -Dledgerflow.bench.processing=asynchronous} and
 * {@code -Dledgerflow.bench.group=<the trial's consumer group>} it checks a distributed trial instead. The final
 * validation is {@link FinancialValidation#validateFinalOrderIndependent} (exact wherever the result does not depend
 * on the order in which payments were reconciled, exact sums and sound bounds where it does, with each invoice's
 * allocation computed from the raw deliveries); row counts that legitimately depend on that order (allocations,
 * journals, open review items) are checked for consistency rather than against the sequential truth. It adds the
 * notification coverage of the trial: one outbox row per notification the dataset implies, every row published,
 * exactly one processed-event marker of the trial's group per outbox row and none without one, and the counts of
 * quarantine, failure-evidence, retry, parking and recovery rows, which the harness classifies.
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

        boolean async = "asynchronous".equals(System.getProperty("ledgerflow.bench.processing", "synchronous"));
        String group = System.getProperty("ledgerflow.bench.group");
        if (async && (group == null || group.isBlank())) {
            throw new IllegalArgumentException("asynchronous verification needs -Dledgerflow.bench.group");
        }
        JsonNode manifest = JSON.readTree(Files.readString(dataset.resolve("manifest.json")));
        JsonNode truthDoc = JSON.readTree(Files.readString(dataset.resolve("truth.json")));
        Map<String, FinancialValidation.Expected> expected = FinancialValidation.fromDataset(dataset, truthDoc, JSON);
        Map<String, Map<String, BigInteger>> perInvoice = async
                ? FinancialValidation.expectedAllocatedByInvoice(dataset, JSON) : Map.of();
        long expectedNotifications = 0;

        Map<String, Object> result = new LinkedHashMap<>();
        Map<String, Object> tenants = new LinkedHashMap<>();
        List<String> all = new ArrayList<>();
        for (JsonNode node : manifest.get("tenants")) {
            TenantId t = TenantId.of(node.asString());
            Map<String, Object> r = new LinkedHashMap<>();
            FinancialValidation.Expected e = expected.get(t.value());
            List<String> validation = async
                    ? new FinancialValidation(jdbc).validateFinalOrderIndependent(t, e,
                            perInvoice.getOrDefault(t.value(), Map.of()))
                    : new FinancialValidation(jdbc).validateFinal(t, e);
            // One notification per new invoice and per stored accepted or duplicate delivery (ADR-0014).
            expectedNotifications += e.invoices() + e.ingestProcessed() + e.ingestDuplicate();
            r.put("financial_validation_findings", validation);
            Map<String, Long> business = new BusinessPostingAudit(jdbc).run(t).nonZero();
            r.put("business_audit_violations", business);
            List<String> counts = new ArrayList<>();
            JsonNode truth = truthDoc.get("tenants").get(t.value());
            JsonNode d = truth.get("dashboard");
            compare(counts, "invoices", truth.get("unique_business").get("invoices").asLong(), count(jdbc, "invoices", t));
            compare(counts, "payments", truth.get("unique_business").get("payments").asLong(), count(jdbc, "payments", t));
            compare(counts, "stored deliveries", d.get("payment_events").get("stored").asLong(), count(jdbc, "payment_ingest", t));
            if (async) {
                // Order-dependent under asynchronous processing (which payment carries an over-paid invoice's residual):
                // validateFinalOrderIndependent bounds them; here only the ledger's own consistency is required.
                long allocations = count(jdbc, "allocations", t);
                compare(counts, "journals = invoices + payments + allocations",
                        count(jdbc, "invoices", t) + count(jdbc, "payments", t) + allocations,
                        count(jdbc, "journal_transactions", t));
            } else {
                compare(counts, "allocations", d.get("allocations").get("count").asLong(), count(jdbc, "allocations", t));
                compare(counts, "journals", truth.get("financial_effects").get("journals_total").asLong(),
                        count(jdbc, "journal_transactions", t));
                compare(counts, "open review items", d.get("review_items").get("open").asLong(), jdbc
                        .sql("SELECT count(*) FROM reconciliation_exceptions WHERE tenant_id = :t AND status = 'OPEN'")
                        .param("t", t.value()).query(Long.class).single());
            }
            r.put("row_count_differences", counts);
            tenants.put(t.value(), r);
            all.addAll(validation);
            all.addAll(business.entrySet().stream().map(v -> t + " " + v.getKey() + "=" + v.getValue()).toList());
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
        if (async) {
            Map<String, Object> distributed = distributed(jdbc, group, expectedNotifications);
            result.put("distributed", distributed);
            @SuppressWarnings("unchecked")
            List<String> coverage = (List<String>) distributed.get("coverage_findings");
            all.addAll(coverage);
        }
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

    /**
     * Notification coverage of a distributed trial, over the whole disposable database: findings for anything that
     * means a notification was not (or not exactly once) carried through Kafka to the worker, and plain counts for
     * the rows the harness classifies (quarantine, failure evidence, retries, parking, recovery).
     */
    private static Map<String, Object> distributed(JdbcClient jdbc, String group, long expectedNotifications) {
        Map<String, Object> d = new LinkedHashMap<>();
        Map<String, Object> row = new LinkedHashMap<>(jdbc.sql("""
                SELECT (SELECT count(*) FROM outbox) AS outbox_rows,
                       (SELECT count(*) FROM outbox WHERE status <> 'PUBLISHED') AS outbox_unpublished,
                       (SELECT count(*) FROM consumer_processed_events WHERE consumer_group = :g) AS markers,
                       (SELECT count(*) FROM consumer_processed_events WHERE consumer_group <> :g) AS markers_other_groups,
                       (SELECT count(*) FROM outbox o WHERE NOT EXISTS (SELECT 1 FROM consumer_processed_events m
                            WHERE m.consumer_group = :g AND m.event_id = o.event_id)) AS outbox_without_marker,
                       (SELECT count(*) FROM consumer_processed_events m WHERE m.consumer_group = :g
                            AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.event_id = m.event_id)) AS markers_without_outbox,
                       (SELECT count(*) FROM consumer_processed_events m JOIN outbox o ON o.event_id = m.event_id
                            WHERE m.consumer_group = :g AND (m.tenant_id <> o.tenant_id OR m.event_type <> o.event_type
                                OR m.invoice_id IS DISTINCT FROM o.invoice_id
                                OR m.payment_ingest_id IS DISTINCT FROM o.payment_ingest_id)) AS markers_not_matching_outbox,
                       (SELECT count(*) FROM payments WHERE reconciliation_state = 'PENDING_EVALUATION') AS pending_evaluation,
                       (SELECT count(*) FROM payments p WHERE p.reconciliation_state = 'AWAITING_INVOICE'
                            AND EXISTS (SELECT 1 FROM invoices i WHERE i.tenant_id = p.tenant_id
                                AND i.source = p.invoice_source AND i.external_ref = p.invoice_ref)) AS awaiting_existing_invoice,
                       (SELECT count(*) FROM consumer_quarantine) AS quarantined,
                       (SELECT count(*) FROM consumer_failed_records) AS failed_records,
                       (SELECT count(*) FROM consumer_retry_attempts) AS retry_attempts,
                       (SELECT count(*) FROM consumer_parked_notifications) AS parked,
                       (SELECT count(*) FROM consumer_recovery_state) AS recovery_items
                """).param("g", group).query().singleRow());
        d.put("consumer_group", group);
        d.put("expected_notifications", expectedNotifications);
        d.putAll(row);
        Map<String, Long> outcomes = new LinkedHashMap<>();
        jdbc.sql("SELECT outcome, count(*) AS n FROM consumer_processed_events WHERE consumer_group = :g GROUP BY outcome "
                        + "ORDER BY outcome").param("g", group)
                .query((rs, n) -> outcomes.put(rs.getString(1), rs.getLong(2))).list();
        d.put("markers_by_outcome", outcomes);
        Map<String, Long> retryCategories = new LinkedHashMap<>();
        jdbc.sql("SELECT category, count(*) AS n FROM consumer_retry_attempts GROUP BY category ORDER BY category")
                .query((rs, n) -> retryCategories.put(rs.getString(1), rs.getLong(2))).list();
        d.put("retry_attempts_by_category", retryCategories);
        List<String> findings = new ArrayList<>();
        long outbox = ((Number) row.get("outbox_rows")).longValue();
        compare(findings, "notifications (outbox rows)", expectedNotifications, outbox);
        compare(findings, "outbox rows not published", 0, ((Number) row.get("outbox_unpublished")).longValue());
        compare(findings, "processed-event markers of " + group, outbox, ((Number) row.get("markers")).longValue());
        compare(findings, "outbox rows with no marker", 0, ((Number) row.get("outbox_without_marker")).longValue());
        compare(findings, "markers with no outbox row", 0, ((Number) row.get("markers_without_outbox")).longValue());
        compare(findings, "markers that do not describe their outbox row", 0,
                ((Number) row.get("markers_not_matching_outbox")).longValue());
        compare(findings, "payments PENDING_EVALUATION", 0, ((Number) row.get("pending_evaluation")).longValue());
        compare(findings, "payments AWAITING_INVOICE whose invoice exists", 0,
                ((Number) row.get("awaiting_existing_invoice")).longValue());
        d.put("coverage_findings", findings);
        return d;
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
