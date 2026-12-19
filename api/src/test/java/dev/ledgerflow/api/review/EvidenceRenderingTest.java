package dev.ledgerflow.api.review;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class EvidenceRenderingTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Test
    void amountMembersBecomeExactDecimalStringsAndNothingElseChanges() {
        JsonNode evidence = ReviewQueueController.amountsAsStrings(JSON.readTree("""
                {"payment_ref":"pay-1","amount_minor":9223372036854775807,"residual_minor":9007199254740993,
                 "hash_version":1,"invoice_id":null,"big_minor":27670116110564327421}"""));
        assertThat(evidence.get("amount_minor").isString()).isTrue();
        assertThat(evidence.get("amount_minor").asString()).isEqualTo("9223372036854775807");
        assertThat(evidence.get("residual_minor").asString()).isEqualTo("9007199254740993");
        assertThat(evidence.get("big_minor").asString()).isEqualTo("27670116110564327421");
        assertThat(evidence.get("hash_version").isNumber()).isTrue();
        assertThat(evidence.get("payment_ref").asString()).isEqualTo("pay-1");
        assertThat(evidence.get("invoice_id").isNull()).isTrue();
    }
}
