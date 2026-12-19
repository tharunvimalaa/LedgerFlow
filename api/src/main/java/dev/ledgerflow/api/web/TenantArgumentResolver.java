package dev.ledgerflow.api.web;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.persistence.TenantRepository;
import java.util.Objects;
import org.springframework.core.MethodParameter;
import org.springframework.web.bind.support.WebDataBinderFactory;
import org.springframework.web.context.request.NativeWebRequest;
import org.springframework.web.method.support.HandlerMethodArgumentResolver;
import org.springframework.web.method.support.ModelAndViewContainer;

/**
 * Resolves the {@link TenantId} parameter of every {@code /v1} handler from the
 * {@value #HEADER} header (ADR-0009).
 *
 * <p><b>This is local demo tenant selection, not authentication.</b> Anyone who can reach the
 * loopback port can name any tenant. It exists so that every operation and query is scoped to
 * exactly one tenant, and so that request bodies never carry a tenant: a later authentication
 * layer replaces this resolver, and no payload field has to be distrusted.
 *
 * <p>The tenant must be well-formed and already exist (seeded explicitly, see
 * {@code DemoTenantSeeder}). Requests are never allowed to create tenants implicitly.
 */
public final class TenantArgumentResolver implements HandlerMethodArgumentResolver {

    public static final String HEADER = "X-LedgerFlow-Tenant";

    private final TenantRepository tenants;

    public TenantArgumentResolver(TenantRepository tenants) {
        this.tenants = Objects.requireNonNull(tenants);
    }

    @Override
    public boolean supportsParameter(MethodParameter parameter) {
        return parameter.getParameterType() == TenantId.class;
    }

    @Override
    public TenantId resolveArgument(MethodParameter parameter, ModelAndViewContainer mavContainer,
                                    NativeWebRequest request, WebDataBinderFactory binderFactory) {
        String[] values = request.getHeaderValues(HEADER);
        if (values == null || values.length == 0 || values[0].isEmpty()) {
            throw new ApiException(ErrorCode.TENANT_REQUIRED, "send the tenant id in the " + HEADER + " header");
        }
        if (values.length > 1) {
            throw new ApiException(ErrorCode.INVALID_TENANT, "send exactly one " + HEADER + " header");
        }
        String value = values[0];
        if (!TenantId.FORMAT.matcher(value).matches()) {
            throw new ApiException(ErrorCode.INVALID_TENANT, HEADER + " must match " + ApiPatterns.TENANT);
        }
        TenantId tenant = TenantId.of(value);
        if (!tenants.exists(tenant)) {
            throw new ApiException(ErrorCode.UNKNOWN_TENANT,
                    "tenant '" + value + "' does not exist; seed it first (see docs/api/README.md)");
        }
        return tenant;
    }
}
