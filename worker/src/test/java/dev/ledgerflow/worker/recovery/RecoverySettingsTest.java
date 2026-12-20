package dev.ledgerflow.worker.recovery;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.ParkedRecovery;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Stage 2E.1 (ADR-0020): recovery bounds, backoff, environment configuration and the operator command's guards. */
class RecoverySettingsTest {

    private static final Duration MS = Duration.ofMillis(100);

    @Test
    void defaultsAreValidAndBounded() {
        RecoverySettings d = RecoverySettings.defaults();
        assertThat(d.group()).isEqualTo("ledgerflow.reconciliation.v1");
        assertThat(d.recovery().lease()).isGreaterThan(d.shutdownTimeout());
        assertThat(d.recovery().businessAttempts()).isEqualTo(5);
        assertThat(d.recovery().claimBatch()).isEqualTo(10);
    }

    @Test
    void everyBoundIsChecked() {
        ParkedRecovery.Limits ok = ParkedRecovery.Limits.defaults();
        NotificationProcessor.Limits p = NotificationProcessor.Limits.defaults();
        assertThatThrownBy(() -> new RecoverySettings("Bad Group", MS, MS, MS, MS, MS, ok, p))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RecoverySettings("g", Duration.ofMillis(1), MS, MS, MS, MS, ok, p))
                .hasMessageContaining("interval");
        assertThatThrownBy(() -> new RecoverySettings("g", MS, Duration.ZERO, MS, MS, MS, ok, p))
                .as("never a busy loop").hasMessageContaining("backlogDelay");
        assertThatThrownBy(() -> new RecoverySettings("g", MS, MS, MS, Duration.ofMillis(50), MS, ok, p))
                .hasMessageContaining("backoffMax");
        // The lease must outlast the shutdown wait.
        ParkedRecovery.Limits shortLease = new ParkedRecovery.Limits(10, 10, Duration.ofSeconds(1), 3,
                Duration.ofMillis(10), Duration.ofMillis(10));
        assertThatThrownBy(() -> new RecoverySettings("g", MS, MS, MS, MS, Duration.ofSeconds(1), shortLease, p))
                .hasMessageContaining("lease must outlast");

        assertThatThrownBy(() -> new ParkedRecovery.Limits(0, 10, Duration.ofSeconds(5), 3, MS, MS))
                .hasMessageContaining("enrollBatch");
        assertThatThrownBy(() -> new ParkedRecovery.Limits(10, 101, Duration.ofSeconds(5), 3, MS, MS))
                .hasMessageContaining("claimBatch");
        assertThatThrownBy(() -> new ParkedRecovery.Limits(10, 10, Duration.ofMillis(999), 3, MS, MS))
                .hasMessageContaining("lease");
        assertThatThrownBy(() -> new ParkedRecovery.Limits(10, 10, Duration.ofHours(2), 3, MS, MS))
                .hasMessageContaining("lease");
        assertThatThrownBy(() -> new ParkedRecovery.Limits(10, 10, Duration.ofSeconds(5), 0, MS, MS))
                .hasMessageContaining("businessAttempts");
        assertThatThrownBy(() -> new ParkedRecovery.Limits(10, 10, Duration.ofSeconds(5), 101, MS, MS))
                .hasMessageContaining("businessAttempts");
        assertThatThrownBy(() -> new ParkedRecovery.Limits(10, 10, Duration.ofSeconds(5), 3, MS, Duration.ofMillis(50)))
                .hasMessageContaining("retryMax");
        assertThatThrownBy(() -> new ParkedRecovery.Limits(10, 10, Duration.ofSeconds(5), 3, MS, Duration.ofDays(2)))
                .hasMessageContaining("retryMax");
    }

    @Test
    void retryDelaysDoubleAndAreCapped() {
        ParkedRecovery.Limits l = new ParkedRecovery.Limits(10, 10, Duration.ofSeconds(5), 3, Duration.ofMillis(100),
                Duration.ofMillis(1000));
        assertThat(l.retryDelay(1)).isEqualTo(Duration.ofMillis(100));
        assertThat(l.retryDelay(2)).isEqualTo(Duration.ofMillis(200));
        assertThat(l.retryDelay(4)).isEqualTo(Duration.ofMillis(800));
        assertThat(l.retryDelay(5)).isEqualTo(Duration.ofMillis(1000));
        assertThat(l.retryDelay(1_000_000)).as("no overflow").isEqualTo(Duration.ofMillis(1000));
        RecoverySettings d = RecoverySettings.defaults();
        assertThat(d.backoff(1)).isEqualTo(Duration.ofSeconds(1));
        assertThat(d.backoff(100)).isEqualTo(Duration.ofSeconds(60));
    }

    @Test
    void configurationComesFromTheEnvironmentWithoutPrintingThePassword() {
        RecoveryWorker.Config c = RecoveryWorker.Config.fromEnvironment(Map.of(
                "LEDGERFLOW_DB_URL", "jdbc:postgresql://127.0.0.1:55432/ledgerflow?password=hunter2",
                "LEDGERFLOW_DB_PASSWORD", "hunter2",
                "LEDGERFLOW_RECOVERY_NAME", "r1",
                "LEDGERFLOW_RECOVERY_BUSINESS_ATTEMPTS", "7",
                "LEDGERFLOW_RECOVERY_LEASE_MS", "30000",
                "LEDGERFLOW_RECOVERY_CLAIM_BATCH", "4"));
        assertThat(c.settings().recovery().businessAttempts()).isEqualTo(7);
        assertThat(c.settings().recovery().lease()).isEqualTo(Duration.ofSeconds(30));
        assertThat(c.settings().recovery().claimBatch()).isEqualTo(4);
        assertThat(c.owner()).isEqualTo("recovery:r1");
        assertThat(c.toString()).doesNotContain("hunter2");
        assertThat(c.toString()).doesNotContainIgnoringCase("kafka");
        assertThatThrownBy(() -> RecoveryWorker.Config.fromEnvironment(Map.of("LEDGERFLOW_RECOVERY_CLAIM_BATCH", "x")))
                .hasMessageContaining("must be an integer");
        assertThatThrownBy(() -> RecoveryWorker.Config.fromEnvironment(Map.of("LEDGERFLOW_RECOVERY_NAME", "Bad Name")))
                .hasMessageContaining("name");
    }

    @Test
    void theOperatorCommandIsLocalOnly() {
        for (String ok : new String[] {"jdbc:postgresql://127.0.0.1:55432/ledgerflow",
                "jdbc:postgresql://localhost:5432/x?sslmode=disable", "jdbc:postgresql://[::1]:5432/x",
                "jdbc:postgresql://localhost/ledgerflow", "jdbc:postgresql://127.0.0.1:65535/relay_1-2",
                "jdbc:postgresql://localhost:5432/x?sslmode=require&gssEncMode=disable"}) {
            assertThat(RecoveryAdmin.requireLocal(ok)).isEqualTo(ok);
        }
        for (String bad : new String[] {
                // not loopback, or not one host
                "jdbc:postgresql://10.0.0.5:5432/x", "jdbc:postgresql://db.example.com/x",
                "jdbc:postgresql://127.0.0.1:5432,10.0.0.5:5432/x", "jdbc:postgresql://localhost,10.0.0.5/x",
                // alternative or encoded spellings of a loopback host
                "jdbc:postgresql://127.1:5432/x", "jdbc:postgresql://127.0.0.2/x", "jdbc:postgresql://LOCALHOST/x",
                "jdbc:postgresql://localhost./x", "jdbc:postgresql://[0:0:0:0:0:0:0:1]/x", "jdbc:postgresql://::1/x",
                "jdbc:postgresql://%31%32%37.0.0.1/x", "jdbc:postgresql://localhost%2e/x",
                "jdbc:postgresql://2130706433/x", "jdbc:postgresql://0x7f000001/x",
                // malformed authorities
                "jdbc:postgresql://user:pw@127.0.0.1:5432/x", "jdbc:postgresql://@localhost/x",
                "jdbc:postgresql://localhost:/x", "jdbc:postgresql://localhost:0/x", "jdbc:postgresql://localhost:05432/x",
                "jdbc:postgresql://localhost:65536/x", "jdbc:postgresql://localhost:99999/x",
                "jdbc:postgresql://localhost:5432", "jdbc:postgresql://localhost:5432/", "jdbc:postgresql:///x",
                "jdbc:postgresql:x", "jdbc:postgresql://[::1/x", "jdbc:postgresql://localhost:5432/x/y",
                "jdbc:postgresql://localhost:5432/x#frag", "jdbc:postgresql://localhost:5432/x y",
                "jdbc:postgresql://localhost:5432/x\n", "JDBC:POSTGRESQL://localhost/x", "jdbc:mysql://127.0.0.1/x",
                // routing options, overrides and credentials in the query
                "jdbc:postgresql://127.0.0.1:5432/x?PGHOST=10.0.0.5", "jdbc:postgresql://localhost/x?host=10.0.0.5",
                "jdbc:postgresql://localhost/x?PGPORT=1", "jdbc:postgresql://localhost/x?service=prod",
                "jdbc:postgresql://localhost/x?targetServerType=primary",
                "jdbc:postgresql://localhost/x?socketFactory=a.B", "jdbc:postgresql://localhost/x?password=p",
                "jdbc:postgresql://localhost/x?user=postgres", "jdbc:postgresql://localhost/x?options=-c%20x",
                "jdbc:postgresql://localhost/x?sslmode=bogus", "jdbc:postgresql://localhost/x?sslmode",
                "jdbc:postgresql://localhost/x?sslmode=disable&sslmode=require", "jdbc:postgresql://localhost/x?",
                "jdbc:postgresql://localhost/x?&sslmode=disable", "jdbc:postgresql://localhost/x?SSLMODE=disable",
                "", null}) {
            assertThatThrownBy(() -> RecoveryAdmin.requireLocal(bad)).as(String.valueOf(bad))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void theOperatorCommandValidatesItsArguments() {
        UUID id = UUID.randomUUID();
        assertThat(RecoveryAdmin.Command.parse(new String[] {"list", "--status", "manual_review", "--limit", "5"}))
                .satisfies(c -> {
                    assertThat(c.status()).isEqualTo(dev.ledgerflow.persistence.RecoveryRepository.Status.MANUAL_REVIEW);
                    assertThat(c.limit()).isEqualTo(5);
                });
        RecoveryAdmin.Command redrive = RecoveryAdmin.Command.parse(new String[] {"redrive", id.toString(), "--round",
                "2", "--operator", "alice", "--reason", "cause fixed"});
        assertThat(redrive.id()).isEqualTo(id);
        assertThat(redrive.round()).isEqualTo(2);
        for (String[] bad : new String[][] {{"list", "--limit", "0"}, {"list", "--limit", "501"}, {"list", "extra"},
                {"show"}, {"show", "not-a-uuid"}, {"redrive", id.toString()},
                {"redrive", id.toString(), "--operator", "alice", "--reason", "no round"},
                {"redrive", id.toString(), "--round", "0", "--operator", "alice", "--reason", "x"},
                {"redrive", id.toString(), "--round", "one", "--operator", "alice", "--reason", "x"},
                {"show", id.toString(), "--round", "1"}, {"list", "--round", "1"},
                {"redrive", id.toString(), "--round", "1", "--operator", "Alice!", "--reason", "x"},
                {"redrive", id.toString(), "--round", "1", "--operator", "alice", "--reason", "line\nbreak"},
                {"redrive", id.toString(), "--round", "1", "--operator", "alice", "--reason", " "},
                {"list", "--status", "DONE"}, {"purge", id.toString()}, {"list", "--group"}}) {
            assertThatThrownBy(() -> RecoveryAdmin.Command.parse(bad)).as(String.join(" ", bad))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }
}
