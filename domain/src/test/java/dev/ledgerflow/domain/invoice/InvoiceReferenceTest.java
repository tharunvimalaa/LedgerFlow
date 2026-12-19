package dev.ledgerflow.domain.invoice;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class InvoiceReferenceTest {

    @Test
    void qualifiedAndUnqualified() {
        assertThat(InvoiceReference.qualified("billing", "inv-1").isQualified()).isTrue();
        assertThat(InvoiceReference.unqualified("inv-1").isQualified()).isFalse();
    }

    @Test
    void sameRefInDifferentSourcesIsDifferent() {
        assertThat(InvoiceReference.qualified("billing", "inv-1"))
                .isNotEqualTo(InvoiceReference.qualified("legacy", "inv-1"))
                .isNotEqualTo(InvoiceReference.unqualified("inv-1"));
    }

    @Test
    void ofNullableMapsStorageColumns() {
        assertThat(InvoiceReference.ofNullable(null, null)).isNull();
        assertThat(InvoiceReference.ofNullable(null, "inv-1")).isEqualTo(InvoiceReference.unqualified("inv-1"));
        assertThat(InvoiceReference.ofNullable("billing", "inv-1")).isEqualTo(InvoiceReference.qualified("billing", "inv-1"));
        assertThatThrownBy(() -> InvoiceReference.ofNullable("billing", null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void formatsAreValidated() {
        assertThatThrownBy(() -> InvoiceReference.qualified("Billing", "inv-1")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> InvoiceReference.qualified("billing", "inv 1")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> InvoiceReference.qualified(null, "inv-1")).isInstanceOf(NullPointerException.class);
    }
}
