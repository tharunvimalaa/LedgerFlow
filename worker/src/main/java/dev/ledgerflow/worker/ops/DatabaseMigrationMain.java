package dev.ledgerflow.worker.ops;

import dev.ledgerflow.worker.outbox.LogSafety;
import java.util.Map;
import java.util.Objects;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.output.MigrateResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.bridge.SLF4JBridgeHandler;

/**
 * One-shot schema migration for the containerised deployment (Stage 3A, ADR-0024). It applies the same migrations
 * ({@code classpath:db/migration}, from the persistence module) with the same Flyway as the API does on its own start,
 * as the migration role, with checksum validation on, and exits. Compose starts the API and the workers only after
 * it exited 0, so none of them ever sees a partly migrated schema, and the API container does not need the
 * migration role's password.
 * <pre>
 * java -cp worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar \
 *      -Dloader.main=dev.ledgerflow.worker.ops.DatabaseMigrationMain \
 *      org.springframework.boot.loader.launch.PropertiesLauncher
 * </pre>
 * Exit status: 0 when the schema is current (also when nothing was pending); 1 on any failure, including a
 * checksum mismatch with an already applied migration (Flyway validates before it migrates). It never cleans,
 * repairs, baselines or runs out of order.
 */
public final class DatabaseMigrationMain {

    private static final Logger LOG = LoggerFactory.getLogger(DatabaseMigrationMain.class);

    static final String LOCATION = "classpath:db/migration";

    /** Connection settings; the defaults are the local-only demo values of {@code .env.example}. */
    public record Config(String jdbcUrl, String user, String password) {
        public Config {
            Objects.requireNonNull(jdbcUrl, "jdbcUrl");
            Objects.requireNonNull(user, "user");
            Objects.requireNonNull(password, "password");
            if (!jdbcUrl.startsWith("jdbc:postgresql://")) {
                throw new IllegalArgumentException("LEDGERFLOW_MIGRATION_URL must be a jdbc:postgresql:// URL");
            }
        }

        /**
         * {@code LEDGERFLOW_MIGRATION_URL} is required: unlike the long-running services, the migrator has no default
         * database and does not fall back to {@code LEDGERFLOW_DB_URL}, so a missing variable can never make it migrate
         * the development database (which deliberately stays at its own schema version). User and password default
         * to the local-only demo values, as everywhere else.
         */
        public static Config fromEnvironment(Map<String, String> env) {
            String url = env.get("LEDGERFLOW_MIGRATION_URL");
            if (url == null || url.isBlank()) {
                throw new IllegalArgumentException("LEDGERFLOW_MIGRATION_URL is required (no default database)");
            }
            return new Config(url.strip(), env.getOrDefault("LEDGERFLOW_MIGRATION_USER", "ledgerflow_migrator"),
                    env.getOrDefault("LEDGERFLOW_MIGRATION_PASSWORD", "ledgerflow-migrator-local-only"));
        }

        @Override
        public String toString() {
            return "Config[jdbcUrl=" + LogSafety.safe(jdbcUrl) + ", user=" + user + "]";
        }
    }

    private DatabaseMigrationMain() {
    }

    public static void main(String[] args) {
        SLF4JBridgeHandler.removeHandlersForRootLogger();
        SLF4JBridgeHandler.install();
        try {
            Config config = Config.fromEnvironment(System.getenv());
            LOG.info("migrating: {}", config);
            MigrateResult result = migrate(config);
            LOG.info("schema current: version {} ({} migration(s) applied now, checksums validated)",
                    result.targetSchemaVersion == null ? result.initialSchemaVersion : result.targetSchemaVersion,
                    result.migrationsExecuted);
        } catch (RuntimeException e) {               // one redacted line, not a stack trace with driver details
            LOG.error("migration failed: {}", LogSafety.describe(e));
            System.exit(1);
        }
    }

    /** Validates, then applies pending migrations. Throws on any failure; never cleans or repairs. */
    public static MigrateResult migrate(Config config) {
        Flyway flyway = Flyway.configure()
                .dataSource(config.jdbcUrl(), config.user(), config.password())
                .locations(LOCATION)
                .validateOnMigrate(true)
                .cleanDisabled(true)
                .baselineOnMigrate(false)
                .outOfOrder(false)
                .load();
        MigrateResult result = flyway.migrate();
        if (!result.success) {
            throw new IllegalStateException("Flyway reported an unsuccessful migration");
        }
        return result;
    }
}
