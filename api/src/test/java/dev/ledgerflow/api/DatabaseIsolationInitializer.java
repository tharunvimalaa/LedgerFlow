package dev.ledgerflow.api;

import dev.ledgerflow.testsupport.DisposableDatabases;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;

/**
 * Applies the database isolation guard to <em>every</em> Spring application context started on the api test
 * classpath: {@code @SpringBootTest} contexts and {@code SpringApplicationBuilder} runs alike (registered in
 * {@code src/test/resources/META-INF/spring.factories}, so no test can forget it).
 *
 * <p>It validates the <em>effective</em> {@code spring.datasource.url}, {@code spring.flyway.url} and
 * {@code spring.flyway.enabled}, after every property source (application.yaml, environment variables, dynamic
 * properties, command-line arguments) has been applied, in a bean factory post-processor: that runs at the start of
 * refresh, before any bean exists, so before a DataSource or Flyway could open a connection. A refusal fails the
 * context.
 */
public final class DatabaseIsolationInitializer implements ApplicationContextInitializer<ConfigurableApplicationContext> {

    @Override
    public void initialize(ConfigurableApplicationContext context) {
        context.addBeanFactoryPostProcessor((BeanFactoryPostProcessor) beanFactory -> check(context.getEnvironment()));
    }

    static void check(Environment env) {
        DisposableDatabases.requireDisposableConfiguration(env.getProperty("spring.datasource.url"),
                env.getProperty("spring.flyway.url"), env.getProperty("spring.flyway.enabled", Boolean.class, true));
    }
}
