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

    /** SHA-256 of V2 as committed in bcc76f6 (Stage 1A). */
    private static final String V2_SHA256 = "b68b6e430fde7a8933a26298f6c789da591dcec1099789248dcece413f77fb43";

    /** SHA-256 of V3 as reviewed and committed in Stage 1B. */
    private static final String V3_SHA256 = "c03fa2217a31106bbb258adaeec691afbcca6f5b9ded1ac29f837a721dcfdd1a";

    /** SHA-256 of V4 as reviewed and committed in Stage 1C. */
    private static final String V4_SHA256 = "0f3c1b6c2dc2516cc350f0c17e60d3079cb04bc621f3a5cadbf36afa72202c41";
    /**
     * SHA-256 of V5 as submitted for the Stage 1E.0 review. V5 is not yet committed: if the review
     * changes it, update this pin in the same change; once committed it must never change again.
     */
    private static final String V5_SHA256 = "def3a5a1a4952c41b1d112fb093f88615da630725d83f352d49455474817e87a";
    /**
     * SHA-256 of V6 as corrected at the Stage 2B review (it had only ever been applied to disposable databases) and
     * committed with Stage 2B. From now on it must never change again.
     */
    private static final String V6_SHA256 = "6da5457bd73779dd440cc09264fb769ba69a8026208403be90bfb0ba1828dcc9";
    /**
     * SHA-256 of V7 as committed with Stage 2C.0 (after the review corrections). From now on it must never change
     * again.
     */
    private static final String V7_SHA256 = "11e9bcce743800435f824e85486a47053674e7074ecdb682f612d94044cd2d19";
    /** SHA-256 of V8 as committed in Stage 2D.0. */
    private static final String V8_SHA256 = "0a867c3862fe28da53d6bdc58fd71d61baeca0bef28872b7d56bd3f6652c7538";
    /** SHA-256 of V9 as committed in Stage 2E.0 (after the review corrections). */
    private static final String V9_SHA256 = "c96ae6c31b2fa1448af55f470dea9728798e2802e8e8926dfcd68e54355bad3b";
    /**
     * SHA-256 of V10 as submitted for the Stage 2E.1 review. Not committed yet: if the review changes it, update this
     * pin in the same change; once committed it must never change again.
     */
    private static final String V10_SHA256 = "4c552fd81f8aae8d0384300f9e14d2fc4d360ecaf7032dd154fe2c6d225e238f";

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
    void committedMigrationsAreByteForByteUnchanged() throws IOException, NoSuchAlgorithmException {
        assertThat(sha256("/db/migration/V1__baseline.sql")).as("V1 must never be edited").isEqualTo(V1_SHA256);
        assertThat(sha256("/db/migration/V2__ledger_core_schema.sql")).as("V2 must never be edited").isEqualTo(V2_SHA256);
        assertThat(sha256("/db/migration/V3__journal_sealing.sql")).as("V3 must never be edited").isEqualTo(V3_SHA256);
        assertThat(sha256("/db/migration/V4__idempotent_payment_ingestion.sql")).as("V4 must never be edited")
                .isEqualTo(V4_SHA256);
        assertThat(sha256("/db/migration/V5__business_journal_enforcement_and_runtime_role.sql"))
                .as("V5 must never be edited once committed").isEqualTo(V5_SHA256);
        assertThat(sha256("/db/migration/V6__transactional_outbox.sql"))
                .as("V6 must never be edited once committed").isEqualTo(V6_SHA256);
        assertThat(sha256("/db/migration/V7__consumer_processing_state.sql"))
                .as("V7 must never be edited once committed").isEqualTo(V7_SHA256);
        assertThat(sha256("/db/migration/V8__quarantine_topic_identity.sql"))
                .as("V8 must never be edited once committed").isEqualTo(V8_SHA256);
        assertThat(sha256("/db/migration/V9__consumer_retry_and_parking.sql"))
                .as("V9 must never be edited once committed").isEqualTo(V9_SHA256);
        assertThat(sha256("/db/migration/V10__parked_notification_recovery.sql"))
                .as("V10 must never be edited once committed").isEqualTo(V10_SHA256);
    }

    private String sha256(String resource) throws IOException, NoSuchAlgorithmException {
        try (InputStream in = getClass().getResourceAsStream(resource)) {
            assertThat(in).as(resource).isNotNull();
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(in.readAllBytes()));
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
