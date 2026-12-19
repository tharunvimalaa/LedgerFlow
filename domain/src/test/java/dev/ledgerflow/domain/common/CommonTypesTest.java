package dev.ledgerflow.domain.common;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CommonTypesTest {

    @ParameterizedTest
    @ValueSource(strings = {"demo-tenant", "t1", "a"})
    void acceptsValidTenantIds(String id) {
        assertThat(TenantId.of(id).value()).isEqualTo(id);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "Demo", "-lead", "has space", "x_y"})
    void rejectsInvalidTenantIds(String id) {
        assertThatThrownBy(() -> TenantId.of(id)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void tenantIdLengthLimitMatchesDatabase() {
        assertThat(TenantId.of("a".repeat(63)).value()).hasSize(63);
        assertThatThrownBy(() -> TenantId.of("a".repeat(64))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void referenceValidation() {
        assertThat(Identifiers.requireReference("ref", "inv-000001")).isEqualTo("inv-000001");
        assertThat(Identifiers.requireReference("ref", "A:b.c_d-1")).isEqualTo("A:b.c_d-1");
        assertThat(Identifiers.optionalReference("ref", null)).isNull();
        assertThatThrownBy(() -> Identifiers.requireReference("ref", "")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Identifiers.requireReference("ref", "inv 1")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Identifiers.requireReference("ref", "x".repeat(129))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Identifiers.requireReference("ref", null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void sourceIsLowercase() {
        assertThat(Identifiers.requireSource("ledgersim")).isEqualTo("ledgersim");
        assertThatThrownBy(() -> Identifiers.requireSource("LedgerSim")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void operationKeyAllowsSlashes() {
        assertThat(Identifiers.requireOperationKey("payment/ledgersim/pay-1")).isEqualTo("payment/ledgersim/pay-1");
        assertThatThrownBy(() -> Identifiers.requireOperationKey("/leading")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void uuidV7HasVersionVariantAndTimestamp() {
        Instant now = Instant.parse("2026-12-18T12:00:00.123Z");
        UUID id = Ids.newId(Clock.fixed(now, ZoneOffset.UTC));
        assertThat(id.version()).isEqualTo(7);
        assertThat(id.variant()).isEqualTo(2);
        assertThat(id.getMostSignificantBits() >>> 16).isEqualTo(now.toEpochMilli());
    }

    @Test
    void uuidV7IsUniqueAcrossManyCalls() {
        Set<UUID> seen = new HashSet<>();
        for (int i = 0; i < 100_000; i++) {
            assertThat(seen.add(Ids.newId())).isTrue();
        }
    }

    @Test
    void payloadHashEqualityIsByValueAndDefensivelyCopied() {
        PayloadHash a = PayloadHash.sha256("x");
        PayloadHash b = PayloadHash.of(a.bytes());
        assertThat(a).isEqualTo(b).hasSameHashCodeAs(b);
        assertThat(a).isNotEqualTo(PayloadHash.sha256("y"));
        byte[] leaked = a.bytes();
        leaked[0] ^= 1;
        assertThat(a).isEqualTo(b);
        assertThat(a.hex()).hasSize(64);
    }

    @Test
    void payloadHashRejectsWrongLength() {
        assertThatThrownBy(() -> PayloadHash.of(new byte[31])).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void timestampsMustBeMicrosecondPrecision() {
        assertThat(Timestamps.requireMicros("t", Instant.parse("2026-01-01T00:00:00.123456Z"))).isNotNull();
        assertThatThrownBy(() -> Timestamps.requireMicros("t", Instant.parse("2026-01-01T00:00:00.123456789Z")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(Timestamps.optionalMicros("t", null)).isNull();
    }
}
