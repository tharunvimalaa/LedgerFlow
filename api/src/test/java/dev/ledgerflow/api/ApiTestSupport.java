package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.api.web.TenantArgumentResolver;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.persistence.BusinessPostingAudit;
import dev.ledgerflow.persistence.LedgerAudit;
import dev.ledgerflow.persistence.TenantRepository;
import dev.ledgerflow.testsupport.DisposableDatabases;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Real-HTTP, real-PostgreSQL support for the 1E.1 API suites.
 *
 * <p>One container per test JVM, set up as production is (ADR-0008): the container superuser
 * runs the real bootstrap script, Flyway migrates as {@code ledgerflow_migrator}, and the API's
 * pool connects as {@code ledgerflow_runtime}. Requests go through a real socket to the embedded
 * server on 127.0.0.1. Every test uses fresh tenants; after each test the independent business
 * audit must be clean for every tenant it created, and the structural ledger audit for the whole
 * database. All suites share one Spring context (same configuration).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
public abstract class ApiTestSupport {

    static final String MIGRATOR_PASSWORD = "api-it-migrator-" + hex(6);
    static final String RUNTIME_PASSWORD = "api-it-runtime-" + hex(6);
    static final JsonMapper JSON = JsonMapper.builder().build();

    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(DockerImageName.parse(
            System.getProperty("ledgerflow.postgres.image", "postgres:18.7-trixie"))
            .asCompatibleSubstituteFor("postgres"))
            .withCopyFileToContainer(MountableFile.forClasspathResource("db/bootstrap/bootstrap.sql"),
                    "/ledgerflow/bootstrap.sql");

    /** The application's restricted role, for fixtures and audits. */
    static final JdbcClient RUNTIME;
    static final DataSource RUNTIME_DATA_SOURCE;
    /** The schema owner: only for tests that must change privileges, always restored. */
    static final JdbcClient MIGRATOR;

    static {
        POSTGRES.start();
        DisposableDatabases.register(POSTGRES, 5432);
        DisposableDatabases.requireDisposable("api test", POSTGRES.getJdbcUrl());
        try {
            ExecResult result = POSTGRES.execInContainer("psql", "-X", "-q", "-v", "ON_ERROR_STOP=1",
                    "-v", "migrator_password=" + MIGRATOR_PASSWORD, "-v", "runtime_password=" + RUNTIME_PASSWORD,
                    "-U", POSTGRES.getUsername(), "-d", POSTGRES.getDatabaseName(), "-f", "/ledgerflow/bootstrap.sql");
            if (result.getExitCode() != 0) {
                throw new IllegalStateException("bootstrap failed: " + result.getStderr());
            }
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
        RUNTIME_DATA_SOURCE = new DriverManagerDataSource(POSTGRES.getJdbcUrl(), "ledgerflow_runtime", RUNTIME_PASSWORD);
        RUNTIME = JdbcClient.create(RUNTIME_DATA_SOURCE);
        MIGRATOR = JdbcClient.create(new DriverManagerDataSource(POSTGRES.getJdbcUrl(), "ledgerflow_migrator",
                MIGRATOR_PASSWORD));
    }

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", () -> "ledgerflow_runtime");
        registry.add("spring.datasource.password", () -> RUNTIME_PASSWORD);
        registry.add("spring.flyway.url", POSTGRES::getJdbcUrl);
        registry.add("spring.flyway.user", () -> "ledgerflow_migrator");
        registry.add("spring.flyway.password", () -> MIGRATOR_PASSWORD);
    }

    @LocalServerPort
    int port;

    private final List<TenantId> audited = new ArrayList<>();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    static String hex(int bytes) {
        byte[] b = new byte[bytes];
        ThreadLocalRandom.current().nextBytes(b);
        return HexFormat.of().formatHex(b);
    }

    /** A new, existing tenant that the audits check after the test. */
    TenantId tenant() {
        TenantId t = TenantId.of("api-" + hex(6));
        new TenantRepository(RUNTIME).ensureExists(t);
        audited.add(t);
        return t;
    }

    @AfterEach
    void auditsAreClean() {
        for (TenantId t : audited) {
            LedgerAudit.Report business = new BusinessPostingAudit(RUNTIME).run(t);
            assertThat(business.nonZero()).as("business audit of %s", t).isEmpty();
        }
        assertThat(new LedgerAudit(RUNTIME).run().nonZero()).as("structural ledger audit").isEmpty();
    }

    /** One HTTP exchange; {@code json} is null when the body is empty. */
    record Response(int status, HttpResponse<String> raw, JsonNode json) {
        String header(String name) {
            return raw.headers().firstValue(name).orElse(null);
        }

        String contentType() {
            return header("Content-Type");
        }

        String body() {
            return raw.body();
        }
    }

    URI uri(String path) {
        return URI.create("http://127.0.0.1:" + port + path);
    }

    Response send(HttpRequest request) {
        try {
            HttpResponse<String> raw = http.send(request, HttpResponse.BodyHandlers.ofString());
            JsonNode json = raw.body() == null || raw.body().isEmpty() ? null : JSON.readTree(raw.body());
            return new Response(raw.statusCode(), raw, json);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    HttpRequest.Builder request(String path, TenantId tenant) {
        HttpRequest.Builder b = HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(60));
        if (tenant != null) {
            b.header(TenantArgumentResolver.HEADER, tenant.value());
        }
        return b;
    }

    Response get(String path, TenantId tenant) {
        return send(request(path, tenant).GET().build());
    }

    Response post(String path, TenantId tenant, String json) {
        return send(request(path, tenant).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json)).build());
    }

    // ---- request bodies -------------------------------------------------------------------------

    static final String T0 = "2026-01-01T10:00:00.123456Z";

    /** An invoice body; {@code amount} is inserted verbatim, so it may be a number or a quoted string. */
    static String invoice(String ref, String amount) {
        return """
                {"source":"billing","external_ref":"%s","amount_minor":%s,"currency":"USD",
                 "issued_at":"%s","due_at":"2026-02-01T00:00:00Z"}""".formatted(ref, amount, T0);
    }

    static String invoice(String ref, long amount) {
        return invoice(ref, Long.toString(amount));
    }

    /** A payment event naming invoice {@code billing/<invoiceRef>}, or none when null. */
    static String payment(String eventId, String paymentRef, String invoiceRef, String amount) {
        String ref = invoiceRef == null ? "" : "\"invoice_source\":\"billing\",\"invoice_ref\":\"" + invoiceRef + "\",";
        return """
                {"event_id":"%s","schema_version":1,"type":"payment.received","source":"ledgersim",
                 "payment_ref":"%s",%s"amount_minor":%s,"currency":"USD","occurred_at":"%s"}"""
                .formatted(eventId, paymentRef, ref, amount, T0);
    }

    static String payment(String eventId, String paymentRef, String invoiceRef, long amount) {
        return payment(eventId, paymentRef, invoiceRef, Long.toString(amount));
    }

    /** Runs {@code reads} in one read-only, repeatable-read transaction: every query sees the same snapshot. */
    static <T> T inSnapshot(Function<JdbcClient, T> reads) {
        TransactionTemplate tx = new TransactionTemplate(new DataSourceTransactionManager(RUNTIME_DATA_SOURCE));
        tx.setReadOnly(true);
        tx.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        return tx.execute(status -> reads.apply(JdbcClient.create(RUNTIME_DATA_SOURCE)));
    }

    static long count(String table, TenantId t) {
        return RUNTIME.sql("SELECT count(*) FROM " + table + " WHERE tenant_id = :t").param("t", t.value())
                .query(Long.class).single();
    }
}
