package dev.ledgerflow.domain.reconciliation;

import static dev.ledgerflow.domain.Fixtures.T0;
import static dev.ledgerflow.domain.Fixtures.TENANT;
import static dev.ledgerflow.domain.Fixtures.usd;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceStatus;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class ReconciliationTypesTest {

    private static final UUID PAYMENT = Ids.newId();

    @Test
    void outcomeCodesAreStable() {
        assertThat(new ReconciliationOutcome.Matched(PAYMENT, Ids.newId(), usd(100), usd(0), InvoiceStatus.PAID).code())
                .isEqualTo("MATCHED");
        assertThat(new ReconciliationOutcome.Matched(PAYMENT, Ids.newId(), usd(100), usd(5), InvoiceStatus.PAID).code())
                .isEqualTo("MATCHED_WITH_RESIDUAL");
        assertThat(new ReconciliationOutcome.AwaitingInvoice(PAYMENT, InvoiceReference.qualified("billing", "inv-1")).code()).isEqualTo("AWAITING_INVOICE");
        assertThat(new ReconciliationOutcome.NeedsReview(PAYMENT, ExceptionReason.MISSING_REFERENCE).code())
                .isEqualTo("NEEDS_REVIEW_MISSING_REFERENCE");
        assertThat(new ReconciliationOutcome.Duplicate(PAYMENT).code()).isEqualTo("DUPLICATE");
    }

    @Test
    void onlyQualifiedReferencesCanAwaitAnInvoice() {
        assertThatThrownBy(() -> new ReconciliationOutcome.AwaitingInvoice(PAYMENT, InvoiceReference.unqualified("inv-1")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void matchedRejectsNonPositiveAppliedOrNegativeResidual() {
        assertThatThrownBy(() -> new ReconciliationOutcome.Matched(PAYMENT, Ids.newId(), usd(0), usd(0), InvoiceStatus.OPEN))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ReconciliationOutcome.Matched(PAYMENT, Ids.newId(), usd(1), usd(-1), InvoiceStatus.PAID))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void outcomeSwitchIsExhaustive() {
        ReconciliationOutcome outcome = new ReconciliationOutcome.Duplicate(PAYMENT);
        // Compiles only while every permitted subtype is handled: adding a case breaks this on purpose.
        String label = switch (outcome) {
            case ReconciliationOutcome.Matched m -> "matched";
            case ReconciliationOutcome.AwaitingInvoice a -> "awaiting";
            case ReconciliationOutcome.NeedsReview n -> "review";
            case ReconciliationOutcome.Duplicate d -> "duplicate";
            case ReconciliationOutcome.Unchanged u -> "unchanged";
        };
        assertThat(label).isEqualTo("duplicate");
    }

    @Test
    void issueOpensWithoutResolution() {
        ReconciliationIssue issue = ReconciliationIssue.open(Ids.newId(), TENANT, PAYMENT, null,
                ExceptionReason.MISSING_REFERENCE, "{\"amount_minor\":100}", "issue/pay-1/MISSING_REFERENCE", T0);
        assertThat(issue.status()).isEqualTo(IssueStatus.OPEN);
        assertThat(issue.resolvedAt()).isNull();
    }

    @Test
    void issueResolutionTimestampMustMatchStatus() {
        assertThatThrownBy(() -> new ReconciliationIssue(Ids.newId(), TENANT, PAYMENT, null,
                ExceptionReason.OVERPAYMENT, "{}", IssueStatus.RESOLVED, "op-1", T0, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ReconciliationIssue(Ids.newId(), TENANT, PAYMENT, null,
                ExceptionReason.OVERPAYMENT, "{}", IssueStatus.OPEN, "op-1", T0, T0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void issueEvidenceMustBeJsonObject() {
        assertThatThrownBy(() -> ReconciliationIssue.open(Ids.newId(), TENANT, PAYMENT, null,
                ExceptionReason.OVERPAYMENT, "[1,2]", "op-1", T0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
