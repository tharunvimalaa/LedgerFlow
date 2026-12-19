package dev.ledgerflow.api.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.Identifiers;
import dev.ledgerflow.domain.common.TenantId;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.exc.MismatchedInputException;
import tools.jackson.databind.json.JsonMapper;

/** Unit tests of the JSON contract pieces (ADR-0009): amounts, cursors, limits, patterns, loopback. */
class JsonContractTest {

    record Holder(MinorUnits amount) {
    }

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private static long read(String json) {
        return JSON.readValue("{\"amount\":" + json + "}", Holder.class).amount().value();
    }

    @Test
    void amountsAreReadExactlyFromIntegersAndDecimalStrings() {
        assertThat(read("125000")).isEqualTo(125_000L);
        assertThat(read("\"125000\"")).isEqualTo(125_000L);
        assertThat(read("9223372036854775807")).isEqualTo(Long.MAX_VALUE);
        assertThat(read("\"9223372036854775807\"")).isEqualTo(Long.MAX_VALUE);
        assertThat(read("9007199254740993")).isEqualTo(9_007_199_254_740_993L);
        assertThat(read("\"-5\"")).as("sign kept, so validation says 'must be positive'").isEqualTo(-5L);
        assertThat(read("0")).isZero();
    }

    @ParameterizedTest
    @ValueSource(strings = {"1.5", "100.0", "1e3", "1E2", "\"1.50\"", "\"0100\"", "\"+1\"", "\" 1\"", "\"1 \"",
            "\"\"", "\"abc\"", "true", "{}", "[]", "9223372036854775808", "\"9223372036854775808\"",
            "-9223372036854775809", "18446744073709551616", "\"0x10\""})
    void anythingElseIsRejectedNeverRounded(String json) {
        assertThatThrownBy(() -> read(json)).isInstanceOf(MismatchedInputException.class)
                .hasMessageContaining("minor units");
    }

    @Test
    void moneyIsWrittenAsDecimalStrings() {
        assertThat(JsonValues.money(Long.MAX_VALUE)).isEqualTo("9223372036854775807");
        assertThat(JsonValues.money(Long.MIN_VALUE)).isEqualTo("-9223372036854775808");
        assertThat(JsonValues.money((Long) null)).isNull();
        assertThat(JsonValues.money(new java.math.BigInteger("27670116110564327421"))).isEqualTo("27670116110564327421");
    }

    @Test
    void timestampsNeedAnOffset() {
        assertThat(JsonValues.parseTimestamp("2026-01-01T12:00:00+02:00").toString()).isEqualTo("2026-01-01T10:00:00Z");
        assertThatThrownBy(() -> JsonValues.parseTimestamp("2026-01-01T12:00:00")).isInstanceOf(IllegalArgumentException.class);
        RequestFields fields = new RequestFields();
        assertThat(fields.timestamp("t", "2026-01-01T00:00:00.0000001Z")).isNull();
        assertThat(fields.hasErrors()).as("sub-microsecond is rejected, not truncated").isTrue();
    }

    @Test
    void cursorsRoundTripAndAreBoundToTheirScope() {
        String c = Paging.encode("invoices/t-1/status=", "0190a1b2-0000-7000-8000-000000000001");
        assertThat(c).doesNotContain("=").doesNotContain("+").doesNotContain("/");
        assertThat(Paging.decode("invoices/t-1/status=", c, 1)).containsExactly("0190a1b2-0000-7000-8000-000000000001");
        assertThat(Paging.decode("invoices/t-1/status=", null, 1)).isNull();
        for (String scope : List.of("invoices/t-2/status=", "invoices/t-1/status=PAID", "exceptions/t-1")) {
            assertThatThrownBy(() -> Paging.decode(scope, c, 1)).isInstanceOf(ApiException.class)
                    .extracting(e -> ((ApiException) e).code()).isEqualTo(ErrorCode.INVALID_CURSOR);
        }
        assertThatThrownBy(() -> Paging.decode("invoices/t-1/status=", c, 2)).isInstanceOf(ApiException.class);
        assertThatThrownBy(() -> Paging.decode("x", "%%%", 1)).isInstanceOf(ApiException.class);
        assertThatThrownBy(() -> Paging.decode("x", "", 1)).isInstanceOf(ApiException.class);
    }

    @Test
    void limitsAreBoundedNotClamped() {
        Paging.Limits limits = new Paging.Limits(50, 200);
        assertThat(limits.parse(null)).isEqualTo(50);
        assertThat(limits.parse("1")).isEqualTo(1);
        assertThat(limits.parse("200")).isEqualTo(200);
        for (String bad : List.of("0", "201", "-1", "01", "1.0", "", " 5", "99999999999")) {
            assertThatThrownBy(() -> limits.parse(bad)).as(bad).isInstanceOf(ApiException.class);
        }
    }

    @Test
    void validationPatternsEqualTheDomainAndDatabasePatterns() {
        assertThat(ApiPatterns.SOURCE).isEqualTo(Identifiers.SOURCE.pattern());
        assertThat(ApiPatterns.REFERENCE).isEqualTo(Identifiers.REFERENCE.pattern());
        assertThat(ApiPatterns.TENANT).isEqualTo(TenantId.FORMAT.pattern());
    }

    @Test
    void onlyLoopbackAddressesAreAccepted() {
        LoopbackGuard.requireLoopback("127.0.0.1");
        LoopbackGuard.requireLoopback("::1");
        LoopbackGuard.requireLoopback("localhost");
        for (String bad : List.of("0.0.0.0", "::", "192.168.1.10", "10.0.0.1", "")) {
            assertThatThrownBy(() -> LoopbackGuard.requireLoopback(bad)).as(bad).isInstanceOf(IllegalStateException.class);
        }
        assertThatThrownBy(() -> LoopbackGuard.requireLoopback(null)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void javaFieldNamesMapToTheirJsonNames() {
        assertThat(ApiErrorHandler.snakeCase("externalRef")).isEqualTo("external_ref");
        assertThat(ApiErrorHandler.snakeCase("amountMinor")).isEqualTo("amount_minor");
        assertThat(ApiErrorHandler.snakeCase("source")).isEqualTo("source");
    }
}
