package dev.ledgerflow.persistence;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.EnumMap;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class CommittedEffectsTest {

    @AfterEach
    void reset() {
        CommittedEffects.install(null);
    }

    @Test
    void reportsEachEffectToTheInstalledListener() {
        Map<CommittedEffects.Effect, Integer> seen = new EnumMap<>(CommittedEffects.Effect.class);
        CommittedEffects.install(e -> seen.merge(e, 1, Integer::sum));
        CommittedEffects.committed(CommittedEffects.Effect.ALLOCATION);
        CommittedEffects.committed(CommittedEffects.Effect.ALLOCATION);
        CommittedEffects.committed(CommittedEffects.Effect.PAYMENT_RECEIVED);
        assertEquals(2, seen.get(CommittedEffects.Effect.ALLOCATION));
        assertEquals(1, seen.get(CommittedEffects.Effect.PAYMENT_RECEIVED));
        assertEquals(null, seen.get(CommittedEffects.Effect.INVOICE_ISSUED));
    }

    @Test
    void aListenerThatThrowsNeverReachesTheCaller() {
        CommittedEffects.install(e -> {
            throw new IllegalStateException("boom");
        });
        CommittedEffects.committed(CommittedEffects.Effect.ALLOCATION);
    }

    @Test
    void withNoListenerNothingHappens() {
        CommittedEffects.install(null);
        CommittedEffects.committed(CommittedEffects.Effect.INVOICE_ISSUED);
    }
}
