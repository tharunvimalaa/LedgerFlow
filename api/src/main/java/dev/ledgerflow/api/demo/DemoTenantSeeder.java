package dev.ledgerflow.api.demo;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.persistence.TenantRepository;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Explicit, non-destructive seeding of demonstration tenants (Stage 1E.1).
 *
 * <p>Runs only when {@code ledgerflow.demo.seed-tenants} is set, for example
 * {@code java -jar ledgerflow-api.jar --ledgerflow.demo.seed-tenants=demo-tenant,demo-other}.
 * It inserts the named tenant rows with {@code ON CONFLICT DO NOTHING}: existing tenants and all
 * existing data are left untouched, repeating it changes nothing, and it never creates invoices,
 * payments, journals or any other financial data. An invalid tenant id stops startup.
 */
@Component
@ConditionalOnProperty(name = "ledgerflow.demo.seed-tenants")
public class DemoTenantSeeder implements ApplicationRunner {

    private static final Logger LOG = LoggerFactory.getLogger(DemoTenantSeeder.class);

    private final TenantRepository tenants;
    private final List<String> requested;

    DemoTenantSeeder(TenantRepository tenants, @Value("${ledgerflow.demo.seed-tenants}") List<String> requested) {
        this.tenants = tenants;
        this.requested = List.copyOf(requested);
    }

    @Override
    public void run(ApplicationArguments args) {
        List<TenantId> ids = new ArrayList<>();
        for (String raw : requested) {
            String value = raw.strip();
            if (value.isEmpty()) {
                continue;
            }
            if (!TenantId.FORMAT.matcher(value).matches()) {
                throw new IllegalArgumentException("ledgerflow.demo.seed-tenants: '" + value
                        + "' is not a valid tenant id (" + TenantId.FORMAT.pattern() + ")");
            }
            ids.add(TenantId.of(value));
        }
        for (TenantId id : ids) {
            boolean created = tenants.ensureExists(id);
            LOG.info("demo tenant {}: {}", id.value(), created ? "created" : "already present, unchanged");
        }
    }
}
