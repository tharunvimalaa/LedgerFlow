package dev.ledgerflow.api;

import dev.ledgerflow.persistence.ProcessingMode;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;

/**
 * Stage 2C.1 (ADR-0016): rejects an incompatible or unknown processing configuration before the application context
 * is refreshed, so before any bean exists: no DataSource, no Flyway migration, no port. Registered in
 * {@code META-INF/spring.factories}, so it runs for {@code java -jar} and for every test context alike.
 * {@link ApiConfiguration} still parses the same properties for its beans.
 */
public final class ProcessingModeInitializer implements ApplicationContextInitializer<ConfigurableApplicationContext> {

    @Override
    public void initialize(ConfigurableApplicationContext context) {
        validate(context.getEnvironment());
    }

    static void validate(Environment env) {
        ProcessingMode.requireCompatible(
                ProcessingMode.parse(env.getProperty("ledgerflow.processing.mode", "synchronous")),
                ApiConfiguration.parseNotificationMode(env.getProperty("ledgerflow.notifications.mode", "none")));
    }
}
