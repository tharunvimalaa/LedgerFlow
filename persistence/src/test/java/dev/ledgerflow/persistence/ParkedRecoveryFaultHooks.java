package dev.ledgerflow.persistence;

import dev.ledgerflow.persistence.NotificationProcessor.RedriveOutcome;
import java.util.Objects;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Test-only access, from other modules' tests, to the package-private crash hook of {@link ParkedRecovery} (shipped
 * in the persistence test-jar, never in the application). Stage 2F's crash experiments use it to stop a real recovery
 * worker process at {@link ParkedRecovery.Faults#afterProcessing}: the redrive's work has committed and its outcome is
 * not recorded yet.
 */
public final class ParkedRecoveryFaultHooks {

    /** Called after a redrive returned, before its outcome is written under the lease. */
    @FunctionalInterface
    public interface AfterProcessing {
        void at(UUID failedRecordId, UUID leaseToken, RedriveOutcome outcome);
    }

    private ParkedRecoveryFaultHooks() {
    }

    public static ParkedRecovery withAfterProcessing(NotificationProcessor processor, JdbcClient jdbc,
                                                     ParkedRecovery.Limits limits, AfterProcessing hook) {
        Objects.requireNonNull(hook, "hook");
        return new ParkedRecovery(processor, jdbc, limits, new ParkedRecovery.Faults() {
            @Override
            public void afterProcessing(RecoveryRepository.Claim claim, RedriveOutcome outcome) {
                hook.at(claim.id(), claim.token(), outcome);
            }
        });
    }
}
