package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import org.flywaydb.core.api.MigrationInfo;
import org.flywaydb.core.api.MigrationState;
import org.flywaydb.core.api.output.MigrateResult;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;

/**
 * Version-independent migration checks: they stay meaningful as V3, V4, ... are added.
 */
class MigrationIT extends PostgresTestSupport {

    /**
     * SHA-256 of V1 as committed in 4984fcf. Applied migrations are append-only; if this fails,
     * an applied migration was edited. Revert it and add a new version instead.
     */
    private static final String V1_SHA256 = "72f4e38ebae55436fd895ce5396ec19edc11d7340f37ca46fce5efeab475f8ec";

    @Test
    void everyDiscoveredMigrationIsAppliedAndNoneIsPendingOrFailed() {
        MigrationInfo[] all = flyway().info().all();
        assertThat(all).isNotEmpty();
        assertThat(all).allSatisfy(m -> assertThat(m.getState()).isEqualTo(MigrationState.SUCCESS));
        assertThat(flyway().info().pending()).isEmpty();
    }

    @Test
    void currentVersionIsTheHighestMigrationOnTheClasspath() {
        MigrationInfo[] all = flyway().info().all();
        MigrationInfo highest = Arrays.stream(all)
                .max((a, b) -> a.getVersion().compareTo(b.getVersion()))
                .orElseThrow();
        assertThat(flyway().info().current().getVersion()).isEqualTo(highest.getVersion());
    }

    @Test
    void versionsAreContiguousFromOne() {
        MigrationInfo[] all = flyway().info().all();
        for (int i = 0; i < all.length; i++) {
            assertThat(all[i].getVersion().getVersion()).isEqualTo(String.valueOf(i + 1));
        }
    }

    @Test
    void reRunningMigrationsIsANoOp() {
        MigrateResult again = flyway().migrate();
        assertThat(again.success).isTrue();
        assertThat(again.migrationsExecuted).isZero();
    }

    @Test
    void validatePassesSoNoAppliedMigrationChanged() {
        assertThat(flyway().validateWithResult().validationSuccessful).isTrue();
    }

    @Test
    void v1BaselineIsByteForByteUnchanged() throws IOException, NoSuchAlgorithmException {
        try (InputStream in = getClass().getResourceAsStream("/db/migration/V1__baseline.sql")) {
            assertThat(in).isNotNull();
            String actual = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(in.readAllBytes()));
            assertThat(actual).as("V1__baseline.sql must never be edited").isEqualTo(V1_SHA256);
        }
    }

    @Test
    void runsOnPostgresMajorVersion18() {
        int versionNum = Integer.parseInt(JDBC.sql("SHOW server_version_num").query(String.class).single());
        assertThat(versionNum / 10000).isEqualTo(18);
    }

    @Test
    void tenantIdFormatIsEnforcedByTheDatabase() {
        assertThatThrownBy(() -> JDBC.sql("INSERT INTO tenants(id) VALUES ('Bad Tenant!')").update())
                .isInstanceOf(DataIntegrityViolationException.class)
                .hasMessageContaining("tenants_id_format");
    }
}
