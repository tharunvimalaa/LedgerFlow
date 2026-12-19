package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.common.TenantId;
import java.util.HexFormat;
import java.util.concurrent.ThreadLocalRandom;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * One PostgreSQL container per test JVM, migrated once. Tests isolate themselves by using a fresh
 * tenant each, which also exercises tenant scoping. Ryuk removes the container when the JVM exits.
 */
public abstract class PostgresTestSupport {

    protected static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(DockerImageName.parse(
            System.getProperty("ledgerflow.postgres.image", "postgres:18.7-trixie"))
            .asCompatibleSubstituteFor("postgres"));

    protected static final DataSource DATA_SOURCE;
    protected static final JdbcClient JDBC;
    protected static final TransactionTemplate TX;

    static {
        POSTGRES.start();
        DATA_SOURCE = new DriverManagerDataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
        Flyway.configure().dataSource(DATA_SOURCE).load().migrate();
        JDBC = JdbcClient.create(DATA_SOURCE);
        TX = new TransactionTemplate(new DataSourceTransactionManager(DATA_SOURCE));
    }

    /** Creates and returns a new, unique tenant. */
    protected static TenantId newTenant() {
        byte[] b = new byte[6];
        ThreadLocalRandom.current().nextBytes(b);
        TenantId tenant = TenantId.of("t-" + HexFormat.of().formatHex(b));
        new TenantRepository(JDBC).ensureExists(tenant);
        return tenant;
    }

    protected static Flyway flyway() {
        return Flyway.configure().dataSource(DATA_SOURCE).load();
    }
}
