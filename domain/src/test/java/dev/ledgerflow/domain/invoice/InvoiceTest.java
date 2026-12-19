package dev.ledgerflow.domain.invoice;

import static dev.ledgerflow.domain.Fixtures.HASH;
import static dev.ledgerflow.domain.Fixtures.T0;
import static dev.ledgerflow.domain.Fixtures.TENANT;
import static dev.ledgerflow.domain.Fixtures.usd;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.Ids;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class InvoiceTest {

    private static final UUID ID = Ids.newId();

    private static Invoice invoice(long amount) {
        return Invoice.issue(ID, TENANT, "billing", "inv-000001", usd(amount), T0, T0.plusSeconds(86_400), HASH);
    }

    @Test
    void newInvoiceIsOpenWithNothingAllocated() {
        Invoice inv = invoice(10_000);
        assertThat(inv.status()).isEqualTo(InvoiceStatus.OPEN);
        assertThat(inv.allocated()).isEqualTo(usd(0));
        assertThat(inv.outstanding()).isEqualTo(usd(10_000));
        assertThat(inv.version()).isZero();
    }

    @Test
    void partialThenFullAllocationDerivesStatus() {
        Invoice partial = invoice(10_000).withAllocation(usd(4_000));
        assertThat(partial.status()).isEqualTo(InvoiceStatus.PARTIALLY_PAID);
        assertThat(partial.outstanding()).isEqualTo(usd(6_000));
        assertThat(partial.version()).isEqualTo(1);

        Invoice paid = partial.withAllocation(usd(6_000));
        assertThat(paid.status()).isEqualTo(InvoiceStatus.PAID);
        assertThat(paid.outstanding()).isEqualTo(usd(0));
        assertThat(paid.version()).isEqualTo(2);
    }

    @Test
    void cannotAllocateMoreThanOutstanding() {
        Invoice partial = invoice(10_000).withAllocation(usd(9_000));
        assertThatThrownBy(() -> partial.withAllocation(usd(1_001)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exceeds outstanding");
    }

    @Test
    void cannotAllocateZeroOrNegative() {
        assertThatThrownBy(() -> invoice(100).withAllocation(usd(0))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> invoice(100).withAllocation(usd(-1))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void amountMustBePositive() {
        assertThatThrownBy(() -> invoice(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> invoice(-100)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void statusMustMatchAllocation() {
        assertThatThrownBy(() -> new Invoice(ID, TENANT, "billing", "inv-1", usd(100), T0, null, usd(50),
                InvoiceStatus.PAID, 0, HASH))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("inconsistent");
    }

    @Test
    void allocatedCannotExceedAmount() {
        assertThatThrownBy(() -> new Invoice(ID, TENANT, "billing", "inv-1", usd(100), T0, null, usd(101),
                InvoiceStatus.PAID, 0, HASH))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void dueDateCannotPrecedeIssueDate() {
        assertThatThrownBy(() -> Invoice.issue(ID, TENANT, "billing", "inv-1", usd(100), T0, T0.minusSeconds(1), HASH))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void dueDateIsOptional() {
        Invoice inv = Invoice.issue(ID, TENANT, "billing", "inv-1", usd(100), T0, null, HASH);
        assertThat(inv.dueAtOptional()).isEmpty();
    }

    @Test
    void identifiersAreValidated() {
        assertThatThrownBy(() -> Invoice.issue(ID, TENANT, "Billing", "inv-1", usd(100), T0, null, HASH))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Invoice.issue(ID, TENANT, "billing", "inv 1", usd(100), T0, null, HASH))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
