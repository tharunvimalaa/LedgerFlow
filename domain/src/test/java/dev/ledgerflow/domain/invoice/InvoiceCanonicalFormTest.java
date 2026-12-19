package dev.ledgerflow.domain.invoice;

import static dev.ledgerflow.domain.Fixtures.usd;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class InvoiceCanonicalFormTest {

    private static final TenantId TENANT_A = TenantId.of("tenant-a");
    private static final Instant ISSUED = Instant.parse("2026-01-01T10:00:00Z");
    private static final Instant DUE = Instant.parse("2026-01-31T00:00:00Z");

    private static InvoiceSubmission golden() {
        return new InvoiceSubmission(TENANT_A, "billing", "INV-1001", usd(12_500), ISSUED, DUE);
    }

    private static PayloadHash hash(InvoiceSubmission s) {
        return InvoiceCanonicalForm.hash(InvoiceCanonicalForm.V1, s);
    }

    // ---- golden vectors: SHA-256 computed independently with `printf ... | shasum -a 256` -----

    @Test
    void canonicalFormV1IsPinned() {
        assertThat(InvoiceCanonicalForm.canonical(1, golden())).isEqualTo("""
                ledgerflow.invoice
                v=1
                tenant_id=8:tenant-a
                source=7:billing
                external_ref=8:INV-1001
                amount_minor=5:12500
                currency=3:USD
                issued_at=27:2026-01-01T10:00:00.000000Z
                due_at=27:2026-01-31T00:00:00.000000Z
                """);
        assertThat(hash(golden()).hex()).isEqualTo("bea1c00377e24c1309005b9ff5c2b394ec927ea8d98c8fd52dadd0c40493fb03");
    }

    @Test
    void absentDueDateAndMicrosecondsArePinned() {
        InvoiceSubmission s = new InvoiceSubmission(TENANT_A, "billing", "INV-1001", usd(12_500),
                Instant.parse("2026-01-01T10:00:00.123456Z"), null);
        assertThat(InvoiceCanonicalForm.canonical(1, s)).endsWith("""
                issued_at=27:2026-01-01T10:00:00.123456Z
                due_at=~
                """);
        assertThat(hash(s).hex()).isEqualTo("db838d8232bc39c491a8f5f7c4e61bc4cfca743804d8fa6101e941ed8379b50d");
    }

    @Test
    void everyFieldChangesTheHash() {
        InvoiceSubmission g = golden();
        List<InvoiceSubmission> variants = List.of(
                new InvoiceSubmission(TenantId.of("tenant-b"), g.source(), g.externalRef(), g.amount(), g.issuedAt(), g.dueAt()),
                new InvoiceSubmission(g.tenantId(), "erp", g.externalRef(), g.amount(), g.issuedAt(), g.dueAt()),
                new InvoiceSubmission(g.tenantId(), g.source(), "INV-1002", g.amount(), g.issuedAt(), g.dueAt()),
                new InvoiceSubmission(g.tenantId(), g.source(), g.externalRef(), usd(12_501), g.issuedAt(), g.dueAt()),
                new InvoiceSubmission(g.tenantId(), g.source(), g.externalRef(), g.amount(), g.issuedAt().plusNanos(1_000), g.dueAt()),
                new InvoiceSubmission(g.tenantId(), g.source(), g.externalRef(), g.amount(), g.issuedAt(), null),
                new InvoiceSubmission(g.tenantId(), g.source(), g.externalRef(), g.amount(), g.issuedAt(), DUE.plusSeconds(1)));
        assertThat(variants).extracting(InvoiceCanonicalFormTest::hash).doesNotContain(hash(g)).doesNotHaveDuplicates();
    }

    @Test
    void lengthPrefixesPreventFieldBoundaryCollisions() {
        // "ab" + "c" vs "a" + "bc" in adjacent fields must not collide.
        InvoiceSubmission one = new InvoiceSubmission(TENANT_A, "ab", "c1", usd(1), ISSUED, null);
        InvoiceSubmission two = new InvoiceSubmission(TENANT_A, "a", "bc1", usd(1), ISSUED, null);
        assertThat(hash(one)).isNotEqualTo(hash(two));
    }

    @Test
    void storedInvoiceHashesLikeItsSubmission() {
        InvoiceSubmission s = golden();
        Invoice stored = Invoice.issue(Ids.newId(), s.tenantId(), s.source(), s.externalRef(), s.amount(), s.issuedAt(),
                s.dueAt(), hash(s));
        assertThat(InvoiceCanonicalForm.hash(1, stored)).isEqualTo(stored.payloadHash());
        // Allocation state is not part of the identity: a partly paid invoice still hashes the same.
        assertThat(InvoiceCanonicalForm.hash(1, stored.withAllocation(usd(1)))).isEqualTo(stored.payloadHash());
    }

    @Test
    void unsupportedVersionsAreRejected() {
        assertThatThrownBy(() -> InvoiceCanonicalForm.hash(2, golden())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> InvoiceCanonicalForm.hash(0, golden())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void submissionsOutsideTheCanonicalDomainAreRejected() {
        assertThatThrownBy(() -> new InvoiceSubmission(TENANT_A, "billing", "INV-1", usd(1),
                Instant.parse("2026-01-01T10:00:00.0000001Z"), null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new InvoiceSubmission(TENANT_A, "billing", "INV-1", usd(1),
                Instant.parse("1969-12-31T23:59:59Z"), null)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new InvoiceSubmission(TENANT_A, "billing", "INV-1", usd(1), ISSUED,
                ISSUED.minusSeconds(1))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new InvoiceSubmission(TENANT_A, "billing", "INV-1", usd(0), ISSUED, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new InvoiceSubmission(TENANT_A, "Billing", "INV-1", usd(1), ISSUED, null))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
