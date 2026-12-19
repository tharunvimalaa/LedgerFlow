package dev.ledgerflow.domain.payment;

import static dev.ledgerflow.domain.Fixtures.TENANT;
import static dev.ledgerflow.domain.Fixtures.usd;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

class PaymentCanonicalFormTest {

    private static final Instant OCCURRED = Instant.parse("2026-01-01T10:00:00Z");

    private static PaymentSubmission golden() {
        return PaymentSubmission.v1(TENANT, "ledgersim", "evt-000001", "pay-000001",
                InvoiceReference.qualified("billing", "inv-000001"), usd(125_000), OCCURRED);
    }

    private static PayloadHash business(PaymentSubmission s) {
        return PaymentCanonicalForm.businessHash(PaymentCanonicalForm.V1, s);
    }

    private static PayloadHash event(PaymentSubmission s) {
        return PaymentCanonicalForm.eventHash(PaymentCanonicalForm.V1, s);
    }

    private static PaymentSubmission with(PaymentSubmission s, String paymentRef, InvoiceReference ref, long amount,
                                          Instant occurredAt) {
        return new PaymentSubmission(s.tenantId(), s.source(), s.eventId(), s.schemaVersion(), paymentRef, ref,
                usd(amount), occurredAt);
    }

    // ---- golden vectors: SHA-256 computed independently with `printf ... | shasum -a 256` -----

    @Test
    void businessCanonicalFormV1IsPinned() {
        assertThat(PaymentCanonicalForm.businessCanonical(1, golden())).isEqualTo("""
                ledgerflow.payment
                v=1
                tenant_id=11:demo-tenant
                source=9:ledgersim
                payment_ref=10:pay-000001
                invoice_source=7:billing
                invoice_ref=10:inv-000001
                amount_minor=6:125000
                currency=3:USD
                occurred_at=27:2026-01-01T10:00:00.000000Z
                """);
        assertThat(business(golden()).hex())
                .isEqualTo("dd0e07940333060fc5e30db7813beae4176a3aa9731e6035acfdcb169c552955");
    }

    @Test
    void eventCanonicalFormV1IsPinned() {
        assertThat(PaymentCanonicalForm.eventCanonical(1, golden())).isEqualTo("""
                ledgerflow.payment-event
                v=1
                type=16:payment.received
                schema_version=1:1
                tenant_id=11:demo-tenant
                source=9:ledgersim
                event_id=10:evt-000001
                payment_ref=10:pay-000001
                invoice_source=7:billing
                invoice_ref=10:inv-000001
                amount_minor=6:125000
                currency=3:USD
                occurred_at=27:2026-01-01T10:00:00.000000Z
                """);
        assertThat(event(golden()).hex())
                .isEqualTo("ddc64aee8ac1e79f49497f2ea98a2c0f8e8034b345031d959f23eb4a177c923f");
    }

    @Test
    void nullInvoiceReferenceIsEncodedExplicitly() {
        PaymentSubmission s = PaymentSubmission.v1(TENANT, "ledgersim", "evt-2", "pay-000002", null, usd(1),
                Instant.parse("2026-01-01T10:00:00.000001Z"));
        assertThat(PaymentCanonicalForm.businessCanonical(1, s))
                .contains("invoice_source=~\ninvoice_ref=~\n")
                .contains("occurred_at=27:2026-01-01T10:00:00.000001Z\n");
        assertThat(business(s).hex()).isEqualTo("24ad17e318a749511de09fa25fbce6ed3c7b93dfc827082752c9b505d7ba5e93");
    }

    // ---- what is and is not part of each hash ------------------------------------------------

    @Test
    void businessHashExcludesTransportIdentityAndEnvelope() {
        assertThat(business(golden().withEventId("evt-other"))).isEqualTo(business(golden()));
        assertThat(event(golden().withEventId("evt-other"))).isNotEqualTo(event(golden()));
    }

    @Test
    void receiptTimeIsInNeitherHash() {
        PaymentEvent early = PaymentEvent.received(Ids.newId(), golden(), Instant.parse("2026-01-01T10:00:01Z"));
        PaymentEvent late = PaymentEvent.received(Ids.newId(), golden(), Instant.parse("2027-06-30T23:59:59.999999Z"));
        assertThat(late.eventHash()).isEqualTo(early.eventHash());
        assertThat(late.businessHash()).isEqualTo(early.businessHash());
    }

    @Test
    void everyImmutableBusinessFieldChangesBothHashes() {
        PaymentSubmission g = golden();
        List<UnaryOperator<PaymentSubmission>> changes = List.of(
                s -> new PaymentSubmission(TenantId.of("other-tenant"), s.source(), s.eventId(), 1, s.paymentRef(),
                        s.invoiceRef(), s.amount(), s.occurredAt()),
                s -> new PaymentSubmission(s.tenantId(), "othersource", s.eventId(), 1, s.paymentRef(), s.invoiceRef(),
                        s.amount(), s.occurredAt()),
                s -> with(s, "pay-000009", s.invoiceRef(), 125_000, OCCURRED),
                s -> with(s, s.paymentRef(), InvoiceReference.qualified("legacy", "inv-000001"), 125_000, OCCURRED),
                s -> with(s, s.paymentRef(), InvoiceReference.qualified("billing", "inv-000002"), 125_000, OCCURRED),
                s -> with(s, s.paymentRef(), InvoiceReference.unqualified("inv-000001"), 125_000, OCCURRED),
                s -> with(s, s.paymentRef(), null, 125_000, OCCURRED),
                s -> with(s, s.paymentRef(), s.invoiceRef(), 125_001, OCCURRED),
                s -> with(s, s.paymentRef(), s.invoiceRef(), 125_000, OCCURRED.plusNanos(1_000)));
        for (UnaryOperator<PaymentSubmission> change : changes) {
            PaymentSubmission changed = change.apply(g);
            assertThat(business(changed)).as("business hash of %s", changed).isNotEqualTo(business(g));
            assertThat(event(changed)).as("event hash of %s", changed).isNotEqualTo(event(g));
        }
    }

    @Test
    void nullAndAbsentReferencesAreDistinguishedFromEachOther() {
        PaymentSubmission none = with(golden(), "pay-1", null, 1, OCCURRED);
        PaymentSubmission unqualified = with(golden(), "pay-1", InvoiceReference.unqualified("inv-1"), 1, OCCURRED);
        PaymentSubmission qualified = with(golden(), "pay-1", InvoiceReference.qualified("billing", "inv-1"), 1, OCCURRED);
        assertThat(List.of(business(none), business(unqualified), business(qualified))).doesNotHaveDuplicates();
        assertThat(PaymentCanonicalForm.businessCanonical(1, unqualified))
                .contains("invoice_source=~\ninvoice_ref=5:inv-1\n");
    }

    @Test
    void lengthPrefixesMakeFieldBoundariesUnambiguous() {
        // Without length prefixes these could concatenate to the same bytes.
        PaymentSubmission a = with(golden(), "pay-1", InvoiceReference.qualified("ab", "c"), 1, OCCURRED);
        PaymentSubmission b = with(golden(), "pay-1", InvoiceReference.qualified("a", "bc"), 1, OCCURRED);
        assertThat(business(a)).isNotEqualTo(business(b));
    }

    @Test
    void hashingIsDeterministic() {
        assertThat(business(golden())).isEqualTo(business(golden()));
        assertThat(event(golden())).isEqualTo(event(golden()));
    }

    // ---- timestamp precision ----------------------------------------------------------------

    @Test
    void equalInstantsHashEquallyWhateverTheirTextualForm() {
        Instant utc = Instant.parse("2026-01-01T10:00:00Z");
        Instant zeroFraction = Instant.parse("2026-01-01T10:00:00.000000Z");
        Instant offset = OffsetDateTime.parse("2026-01-01T12:00:00+02:00").toInstant();
        assertThat(business(with(golden(), "p", null, 1, zeroFraction))).isEqualTo(business(with(golden(), "p", null, 1, utc)));
        assertThat(business(with(golden(), "p", null, 1, offset))).isEqualTo(business(with(golden(), "p", null, 1, utc)));
    }

    @Test
    void oneMicrosecondChangesTheHash() {
        assertThat(business(with(golden(), "p", null, 1, OCCURRED.plusNanos(1_000))))
                .isNotEqualTo(business(with(golden(), "p", null, 1, OCCURRED)));
    }

    @Test
    void subMicrosecondTimestampsAreRejectedNotTruncated() {
        assertThatThrownBy(() -> with(golden(), "p", null, 1, OCCURRED.plusNanos(1)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("microsecond");
    }

    @Test
    void timestampsOutsideTheCanonicalRangeAreRejected() {
        assertThatThrownBy(() -> with(golden(), "p", null, 1, Instant.parse("1969-12-31T23:59:59Z")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> with(golden(), "p", null, 1, Instant.parse("+10000-01-01T00:00:00Z")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(PaymentCanonicalForm.businessCanonical(1,
                with(golden(), "p", null, 1, Instant.parse("9999-12-31T23:59:59.999999Z"))))
                .contains("occurred_at=27:9999-12-31T23:59:59.999999Z\n");
    }

    // ---- versioning -------------------------------------------------------------------------

    @Test
    void unknownVersionsAreRejected() {
        assertThatThrownBy(() -> PaymentCanonicalForm.businessHash(2, golden()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("version 2");
        assertThatThrownBy(() -> PaymentCanonicalForm.eventHash(0, golden()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PaymentSubmission(TENANT, "ledgersim", "e", 2, "p", null, usd(1), OCCURRED))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("schema version 2");
    }

    @Test
    void businessAndEventHashesNeverCoincide() {
        assertThat(business(golden())).isNotEqualTo(event(golden()));
    }

    @Test
    void storedPaymentHashesLikeItsSubmission() {
        PaymentSubmission s = golden();
        Payment p = Payment.receive(Ids.newId(), s.tenantId(), s.source(), s.paymentRef(), s.invoiceRef(), s.amount(),
                s.occurredAt(), business(s));
        assertThat(PaymentCanonicalForm.businessHash(1, p)).isEqualTo(business(s));
    }
}
