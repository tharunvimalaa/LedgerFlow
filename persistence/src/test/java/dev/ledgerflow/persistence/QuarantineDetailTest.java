package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** The quarantine detail safety net: printable ASCII, bounded, never empty (V7 {@code detail_printable}). */
class QuarantineDetailTest {

    @Test
    void everyNonPrintableCodePointBecomesAQuestionMark() {
        assertThat(QuarantineRepository.safeDetail("a\u0000b\u0001c\u001b[31md\r\ne\tf\u007fg"))
                .isEqualTo("a?b?c?[31md??e?f?g");
        assertThat(QuarantineRepository.safeDetail("caf\u00e9 \u20ac \uD83D\uDE00 \u200b"))
                .as("non-ASCII, one ? per code point, surrogate pairs included").isEqualTo("caf? ? ? ?");
        assertThat(QuarantineRepository.safeDetail("plain ASCII ~ (ok) = 1/2, x:y-z_w."))
                .isEqualTo("plain ASCII ~ (ok) = 1/2, x:y-z_w.");
    }

    @Test
    void boundedStrippedAndNeverEmpty() {
        assertThat(QuarantineRepository.safeDetail("d".repeat(5000))).hasSize(QuarantineRepository.MAX_DETAIL_LENGTH);
        assertThat(QuarantineRepository.safeDetail("\uD83D\uDE00".repeat(800)))
                .hasSize(QuarantineRepository.MAX_DETAIL_LENGTH).matches("\\?+");
        assertThat(QuarantineRepository.safeDetail("  x  ")).isEqualTo("x");
        assertThat(QuarantineRepository.safeDetail(null)).isEqualTo("(no detail)");
        assertThat(QuarantineRepository.safeDetail("")).isEqualTo("(no detail)");
        assertThat(QuarantineRepository.safeDetail("   ")).isEqualTo("(no detail)");
        for (String s : new String[] {"\u0000", "a\u0000", "\u001b\u0007"}) {
            assertThat(QuarantineRepository.safeDetail(s)).matches("[ -~]{1,500}");
        }
    }
}
