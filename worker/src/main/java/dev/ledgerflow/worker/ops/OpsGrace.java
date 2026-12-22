package dev.ledgerflow.worker.ops;

import java.time.Duration;

/**
 * The slack added to a loop's longest legitimate sleep before its silence counts as a hang (Stage 3D.0). Generous on
 * purpose: a liveness failure means "restart me", so it must never fire for a slow but working round. Override with
 * {@code LEDGERFLOW_OPS_LOOP_GRACE_MS} (1000 to 3600000).
 */
public final class OpsGrace {

    private static final Duration DEFAULT = Duration.ofSeconds(120);

    private OpsGrace() {
    }

    public static Duration get() {
        String v = System.getenv("LEDGERFLOW_OPS_LOOP_GRACE_MS");
        if (v == null || v.isBlank()) {
            return DEFAULT;
        }
        try {
            long ms = Long.parseLong(v.strip());
            return ms >= 1000 && ms <= 3_600_000 ? Duration.ofMillis(ms) : DEFAULT;
        } catch (NumberFormatException e) {
            return DEFAULT;
        }
    }
}
