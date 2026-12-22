package dev.ledgerflow.worker.ops;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Readiness needs FRESH evidence from every dependency; liveness never looks at dependencies (ADR-0027). */
class OpsHealthTest {

    private static final Duration LIMIT = Duration.ofMillis(80);

    private static String detail(OpsHealth h, String name) {
        return h.ready().items().stream().filter(i -> i.name().equals("dependency:" + name)).findFirst().orElseThrow().detail();
    }

    @Test
    void notReadyAtStartupUntilTheFirstSuccessfulObservation() {
        OpsHealth h = new OpsHealth();
        OpsHealth.Dependency db = h.dependency("postgres", LIMIT);
        h.started();
        assertEquals(OpsHealth.State.UNKNOWN, db.effective());
        assertFalse(h.ready().ok(), "never observed: not ready");
        assertEquals("not observed yet", detail(h, "postgres"));
        assertTrue(h.live().ok(), "startup uncertainty never fails liveness");
        db.up();
        assertTrue(h.ready().ok());
    }

    @Test
    void aSuccessThatIsTooOldIsStaleAndNotReady() throws Exception {
        OpsHealth h = new OpsHealth();
        OpsHealth.Dependency kafka = h.dependency("kafka", LIMIT);
        h.started();
        kafka.up();
        assertTrue(h.ready().ok());
        Thread.sleep(LIMIT.toMillis() + 60);
        assertEquals(OpsHealth.State.STALE, kafka.effective());
        assertEquals(OpsHealth.State.UP, kafka.state(), "the recorded state is unchanged; only its freshness lapsed");
        assertFalse(h.ready().ok(), "a hung or stopped probe must not leave the process ready");
        assertTrue(detail(h, "kafka").startsWith("no successful observation for"), detail(h, "kafka"));
        assertTrue(h.live().ok(), "a stale dependency is never a liveness failure");
    }

    @Test
    void aFreshSuccessAfterStalenessOrAFailureRestoresReadiness() throws Exception {
        OpsHealth h = new OpsHealth();
        OpsHealth.Dependency db = h.dependency("postgres", LIMIT);
        h.started();
        db.up();
        Thread.sleep(LIMIT.toMillis() + 60);
        assertFalse(h.ready().ok());
        db.up();
        assertTrue(h.ready().ok(), "recovered from stale");
        db.down("timeout");
        assertFalse(h.ready().ok());
        assertTrue(h.live().ok());
        db.up();
        assertTrue(h.ready().ok(), "recovered from down");
    }

    @Test
    void oneStaleDependencyAmongSeveralMakesTheProcessUnready() {
        OpsHealth h = new OpsHealth();
        OpsHealth.Dependency db = h.dependency("postgres", Duration.ofMinutes(1));
        h.dependency("kafka", Duration.ofMinutes(1));         // never observed
        h.started();
        db.up();
        assertFalse(h.ready().ok());
        assertTrue(h.live().ok());
    }

    @Test
    void theFreshnessLimitMustBeBounded() {
        OpsHealth h = new OpsHealth();
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> h.dependency("x", Duration.ZERO));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> h.dependency("x", Duration.ofHours(2)));
    }

    @Test
    void livenessIgnoresEveryDependencyState() throws Exception {
        OpsHealth h = new OpsHealth();
        OpsHealth.Dependency a = h.dependency("a", LIMIT);
        OpsHealth.Dependency b = h.dependency("b", LIMIT);
        h.loop("main", Duration.ofMinutes(5));
        h.started();
        assertTrue(h.live().ok());                              // unknown
        a.up();
        b.down("refused");
        assertTrue(h.live().ok());                              // down
        Thread.sleep(LIMIT.toMillis() + 60);
        assertTrue(h.live().ok());                              // stale
    }
}
