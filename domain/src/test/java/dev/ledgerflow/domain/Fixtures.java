package dev.ledgerflow.domain;

import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import java.time.Instant;

/** Shared synthetic test values. */
public final class Fixtures {

    public static final TenantId TENANT = TenantId.of("demo-tenant");
    public static final Instant T0 = Instant.parse("2026-01-01T10:00:00Z");
    public static final PayloadHash HASH = PayloadHash.sha256("fixture");

    private Fixtures() {
    }

    public static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }
}
