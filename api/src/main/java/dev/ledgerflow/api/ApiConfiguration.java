package dev.ledgerflow.api;

import dev.ledgerflow.api.web.LoopbackGuard;
import dev.ledgerflow.api.web.RequestSizeLimitFilter;
import dev.ledgerflow.api.web.TenantArgumentResolver;
import dev.ledgerflow.persistence.DashboardQuery;
import dev.ledgerflow.persistence.InvoiceIssuanceService;
import dev.ledgerflow.persistence.InvoiceRepository;
import dev.ledgerflow.persistence.InvoiceTimelineQuery;
import dev.ledgerflow.persistence.JournalDetailQuery;
import dev.ledgerflow.persistence.NotificationMode;
import dev.ledgerflow.persistence.OperationalState;
import dev.ledgerflow.persistence.PaymentEventQuery;
import dev.ledgerflow.persistence.PaymentIntake;
import dev.ledgerflow.persistence.PaymentRepository;
import dev.ledgerflow.persistence.PaymentTimelineQuery;
import dev.ledgerflow.persistence.ProcessingMode;
import dev.ledgerflow.persistence.ProcessingStatusQuery;
import dev.ledgerflow.persistence.ReconciliationIssueRepository;
import dev.ledgerflow.persistence.TenantRepository;
import java.time.Clock;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.jackson.autoconfigure.JsonMapperBuilderCustomizer;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.web.method.support.HandlerMethodArgumentResolver;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.cfg.CoercionAction;
import tools.jackson.databind.cfg.CoercionInputShape;
import tools.jackson.databind.type.LogicalType;

/**
 * Wires the existing persistence services into the HTTP layer (Stage 1E.1). Controllers call
 * these services and contain no financial logic of their own.
 */
@Configuration(proxyBeanMethods = false)
public class ApiConfiguration implements WebMvcConfigurer {

    private final TenantRepository tenants;
    private final NotificationMode notifications;
    private final ProcessingMode processing;

    ApiConfiguration(JdbcClient jdbc, @Value("${server.address:}") String serverAddress,
                     @Value("${ledgerflow.notifications.mode:none}") String notificationMode,
                     @Value("${ledgerflow.processing.mode:synchronous}") String processingMode) {
        // Refuse to start, before any port is bound, unless the API listens on loopback only.
        LoopbackGuard.requireLoopback(serverAddress);
        // Stage 2C.1 (ADR-0016): an unknown value, or asynchronous processing without the outbox, also refuses to
        // start here, before any port is bound and before a request could be accepted with nobody to process it.
        this.notifications = parseNotificationMode(notificationMode);
        this.processing = ProcessingMode.parse(processingMode);
        ProcessingMode.requireCompatible(processing, notifications);
        this.tenants = new TenantRepository(jdbc);
    }

    static NotificationMode parseNotificationMode(String mode) {
        return switch (mode.strip().toLowerCase(java.util.Locale.ROOT)) {
            case "none" -> NotificationMode.NONE;
            case "outbox" -> NotificationMode.OUTBOX;
            default -> throw new IllegalArgumentException(
                    "ledgerflow.notifications.mode must be none or outbox, was " + mode);
        };
    }

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    TenantRepository tenantRepository() {
        return tenants;
    }

    /**
     * Stage 2B (ADR-0014): {@code ledgerflow.notifications.mode=outbox} also writes each new invoice's and
     * delivery's Kafka notification to the outbox, in the same transaction. Default {@code none}: the Stage 1
     * path, unchanged. The API never talks to Kafka in any mode.
     */
    @Bean
    NotificationMode notificationMode() {
        return notifications;
    }

    /**
     * Stage 2C.1 (ADR-0016): {@code ledgerflow.processing.mode} is {@code synchronous} (default: the request
     * reconciles, in either notification mode) or {@code asynchronous} (the request only records and announces;
     * the reconciliation worker and the recovery sweeper reconcile). Asynchronous requires {@code outbox}.
     */
    @Bean
    ProcessingMode processingMode() {
        return processing;
    }

    @Bean
    InvoiceIssuanceService invoiceIssuanceService(PlatformTransactionManager tx, JdbcClient jdbc, Clock clock) {
        return new InvoiceIssuanceService(tx, jdbc, clock, notifications, processing);
    }

    @Bean
    PaymentIntake paymentIntake(PlatformTransactionManager tx, JdbcClient jdbc, Clock clock) {
        return new PaymentIntake(tx, jdbc, clock, notifications, processing);
    }

    @Bean
    InvoiceRepository invoiceRepository(JdbcClient jdbc) {
        return new InvoiceRepository(jdbc);
    }

    @Bean
    PaymentRepository paymentRepository(JdbcClient jdbc) {
        return new PaymentRepository(jdbc);
    }

    @Bean
    ReconciliationIssueRepository reconciliationIssueRepository(JdbcClient jdbc) {
        return new ReconciliationIssueRepository(jdbc);
    }

    @Bean
    PaymentEventQuery paymentEventQuery(PlatformTransactionManager tx, JdbcClient jdbc) {
        return new PaymentEventQuery(tx, jdbc);
    }

    @Bean
    DashboardQuery dashboardQuery(PlatformTransactionManager tx, JdbcClient jdbc) {
        return new DashboardQuery(tx, jdbc);
    }

    @Bean
    InvoiceTimelineQuery invoiceTimelineQuery(PlatformTransactionManager tx, JdbcClient jdbc) {
        return new InvoiceTimelineQuery(tx, jdbc);
    }

    @Bean
    PaymentTimelineQuery paymentTimelineQuery(PlatformTransactionManager tx, JdbcClient jdbc) {
        return new PaymentTimelineQuery(tx, jdbc);
    }

    @Bean
    JournalDetailQuery journalDetailQuery(PlatformTransactionManager tx, JdbcClient jdbc) {
        return new JournalDetailQuery(tx, jdbc);
    }

    @Bean
    OperationalState operationalState(PlatformTransactionManager tx, JdbcClient jdbc) {
        return new OperationalState(tx, jdbc, ProcessingStatusQuery.DEFAULT_CONSUMER_GROUP);
    }

    @Bean
    ProcessingStatusQuery processingStatusQuery(PlatformTransactionManager tx, JdbcClient jdbc) {
        return new ProcessingStatusQuery(tx, jdbc);
    }

    @Override
    public void addArgumentResolvers(List<HandlerMethodArgumentResolver> resolvers) {
        resolvers.add(new TenantArgumentResolver(tenants));
    }

    @Bean
    FilterRegistrationBean<RequestSizeLimitFilter> requestSizeLimitFilter() {
        FilterRegistrationBean<RequestSizeLimitFilter> registration =
                new FilterRegistrationBean<>(new RequestSizeLimitFilter());
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE);
        registration.addUrlPatterns("/v1/*");
        return registration;
    }

    /**
     * Strict JSON (ADR-0009): snake_case names; unknown fields, duplicate keys, trailing content and
     * scalar coercions (a number for a string, a string or a fraction for an integer) are refused
     * rather than guessed. Amounts have their own exact rules ({@code MinorUnits}).
     */
    @Bean
    JsonMapperBuilderCustomizer strictJson() {
        return builder -> builder
                .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
                .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
                .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
                .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
                // A JSON number or boolean is never turned into a text field ("source": 42).
                .withCoercionConfig(LogicalType.Textual, config -> config
                        .setCoercion(CoercionInputShape.Integer, CoercionAction.Fail)
                        .setCoercion(CoercionInputShape.Float, CoercionAction.Fail)
                        .setCoercion(CoercionInputShape.Boolean, CoercionAction.Fail));
    }
}
