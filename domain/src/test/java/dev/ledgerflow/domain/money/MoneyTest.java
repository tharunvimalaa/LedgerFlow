package dev.ledgerflow.domain.money;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class MoneyTest {

    private static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }

    @Nested
    class Construction {

        @Test
        void holdsExactMinorUnits() {
            Money m = usd(125_000);
            assertThat(m.amountMinor()).isEqualTo(125_000L);
            assertThat(m.currency()).isEqualTo(CurrencyCode.USD);
        }

        @Test
        void rejectsNullCurrency() {
            assertThatThrownBy(() -> Money.ofMinor(1, null))
                    .isInstanceOf(NullPointerException.class);
        }

        @Test
        void zeroIsZero() {
            assertThat(Money.zero(CurrencyCode.USD).isZero()).isTrue();
        }

        @Test
        void positiveFactoryRejectsZeroAndNegative() {
            assertThat(Money.positive(1, CurrencyCode.USD).amountMinor()).isEqualTo(1L);
            assertThatThrownBy(() -> Money.positive(0, CurrencyCode.USD))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> Money.positive(-5, CurrencyCode.USD))
                    .isInstanceOf(IllegalArgumentException.class);
        }

        @Test
        void valueEqualityByAmountAndCurrency() {
            assertThat(usd(10)).isEqualTo(usd(10)).hasSameHashCodeAs(usd(10));
            assertThat(usd(10)).isNotEqualTo(usd(11));
        }
    }

    @Nested
    class Arithmetic {

        @Test
        void addsAndSubtractsExactly() {
            assertThat(usd(100).plus(usd(25))).isEqualTo(usd(125));
            assertThat(usd(100).minus(usd(125))).isEqualTo(usd(-25));
        }

        @Test
        void additionOverflowFailsInsteadOfWrapping() {
            assertThatThrownBy(() -> usd(Long.MAX_VALUE).plus(usd(1)))
                    .isInstanceOf(ArithmeticException.class);
        }

        @Test
        void subtractionUnderflowFailsInsteadOfWrapping() {
            assertThatThrownBy(() -> usd(Long.MIN_VALUE).minus(usd(1)))
                    .isInstanceOf(ArithmeticException.class);
        }

        @Test
        void negateOfMinValueFails() {
            assertThatThrownBy(() -> usd(Long.MIN_VALUE).negate())
                    .isInstanceOf(ArithmeticException.class);
        }

        @Test
        void minPicksSmallerAmount() {
            assertThat(Money.min(usd(300), usd(200))).isEqualTo(usd(200));
            assertThat(Money.min(usd(200), usd(300))).isEqualTo(usd(200));
        }

        @Test
        void signPredicates() {
            assertThat(usd(1).isPositive()).isTrue();
            assertThat(usd(-1).isNegative()).isTrue();
            assertThat(usd(0).isPositive()).isFalse();
            assertThat(usd(0).isNegative()).isFalse();
        }

        @Test
        void comparesWithinCurrency() {
            assertThat(usd(5).compareTo(usd(7))).isNegative();
            assertThat(usd(7).compareTo(usd(7))).isZero();
        }
    }

    @Nested
    class CurrencySafety {

        // Only USD exists in the MVP, so a real mismatch cannot be constructed yet.
        // A mismatch test must be added when a second CurrencyCode is introduced.
        @Test
        void nullCurrencyIsRejectedByCurrencyCheck() {
            assertThatThrownBy(() -> Money.requireSameCurrency(CurrencyCode.USD, null))
                    .isInstanceOf(NullPointerException.class);
        }

        @Test
        void sameCurrencyPasses() {
            Money.requireSameCurrency(CurrencyCode.USD, CurrencyCode.USD);
        }
    }
}
