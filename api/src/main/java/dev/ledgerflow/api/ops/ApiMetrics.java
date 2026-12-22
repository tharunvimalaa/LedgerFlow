package dev.ledgerflow.api.ops;

import dev.ledgerflow.persistence.CommittedEffects;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import org.springframework.stereotype.Component;

/**
 * The API's own meters (Stage 3D.0, ADR-0027). Two kinds, deliberately separate:
 *
 * <ul>
 *   <li><b>Acknowledgements</b> {@code ledgerflow_api_acknowledgements_total{kind,outcome}}: what the API told the
 *       caller, counted when the HTTP response is decided. {@code accepted} means "recorded and durable", it does NOT
 *       mean reconciled or notified: in asynchronous mode the allocation happens later, in a worker.</li>
 *   <li><b>Committed financial effects</b> {@code ledgerflow_financial_effects_committed_total{effect}}: counted by
 *       this process after its own database transaction committed. In synchronous mode the API commits allocations; in
 *       distributed mode the workers do (their own series). Sum over processes for a total.</li>
 * </ul>
 *
 * Every label value comes from a fixed enum: never a tenant, payment, invoice, reference or message. All series are
 * created up front, so a scrape shows zeros rather than gaps and the series count is constant.
 */
@Component
public class ApiMetrics {

    /** What kind of request was acknowledged. */
    public enum Kind {
        PAYMENT_EVENT("payment_event"), INVOICE("invoice");

        final String label;

        Kind(String label) {
            this.label = label;
        }
    }

    /** How the API answered a write. */
    public enum Outcome {
        /** A new record, durable (HTTP 201 invoice, 202 payment event). */
        CREATED("created"),
        /** The same content again: nothing new was recorded (invoice 200, payment event duplicate). */
        REPLAYED("replayed"),
        /** Refused with a conflict (409): evidence may have been recorded, no financial effect. */
        CONFLICT("conflict");

        final String label;

        Outcome(String label) {
            this.label = label;
        }
    }

    private final Map<Kind, Map<Outcome, Counter>> acknowledgements = new EnumMap<>(Kind.class);

    public ApiMetrics(MeterRegistry registry) {
        Objects.requireNonNull(registry, "registry");
        for (Kind kind : Kind.values()) {
            Map<Outcome, Counter> byOutcome = new EnumMap<>(Outcome.class);
            for (Outcome outcome : Outcome.values()) {
                byOutcome.put(outcome, Counter.builder("ledgerflow.api.acknowledgements")
                        .description("Write requests the API acknowledged, by kind and outcome. Not a count of financial effects")
                        .tag("kind", kind.label).tag("outcome", outcome.label).register(registry));
            }
            acknowledgements.put(kind, byOutcome);
        }
        Map<CommittedEffects.Effect, Counter> effects = new EnumMap<>(CommittedEffects.Effect.class);
        for (CommittedEffects.Effect effect : CommittedEffects.Effect.values()) {
            effects.put(effect, Counter.builder("ledgerflow.financial.effects.committed")
                    .description("Financial effects whose transaction committed in this process (sum over processes for a total)")
                    .tag("effect", effect.name().toLowerCase(java.util.Locale.ROOT)).register(registry));
        }
        CommittedEffects.install(effect -> effects.get(effect).increment());
    }

    /** Records one acknowledgement; never throws. */
    public void acknowledged(Kind kind, Outcome outcome) {
        try {
            acknowledgements.get(kind).get(outcome).increment();
        } catch (RuntimeException ignored) {
            // observing must not affect the response
        }
    }

    @PreDestroy
    void close() {
        CommittedEffects.install(null);
    }
}
