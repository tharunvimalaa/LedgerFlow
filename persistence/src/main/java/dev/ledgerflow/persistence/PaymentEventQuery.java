package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.ledger.Allocation;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.PaymentEvent;
import dev.ledgerflow.domain.reconciliation.ReconciliationIssue;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Status of one stored delivery (Stage 1E.1): its immutable ingestion record, next to the current
 * state of the business payment it resolved to, read from one snapshot.
 */
public final class PaymentEventQuery {

    /**
     * @param event       the delivery as stored; terminal and immutable once resolved (V4)
     * @param payment     current state of the payment the delivery resolved to; for a conflicting
     *                    delivery, the existing payment it conflicted with, which it did not change
     * @param allocations the payment's allocations, oldest first
     * @param openIssues  the payment's open review items, oldest first
     */
    public record Details(PaymentEvent event, Payment payment, List<Allocation> allocations,
                          List<ReconciliationIssue> openIssues) {
        public Details {
            Objects.requireNonNull(event, "event");
            allocations = List.copyOf(allocations);
            openIssues = List.copyOf(openIssues);
        }
    }

    private final ReadSnapshot snapshot;
    private final PaymentEventRepository events;
    private final PaymentRepository payments;
    private final AllocationRepository allocations;
    private final ReconciliationIssueRepository issues;

    public PaymentEventQuery(PlatformTransactionManager transactions, JdbcClient jdbc) {
        this.snapshot = new ReadSnapshot(transactions, jdbc);
        this.events = new PaymentEventRepository(jdbc);
        this.payments = new PaymentRepository(jdbc);
        this.allocations = new AllocationRepository(jdbc);
        this.issues = new ReconciliationIssueRepository(jdbc);
    }

    /** Empty if no delivery with this id exists in {@code tenant}. */
    public Optional<ReadSnapshot.Snapshot<Details>> find(TenantId tenant, UUID ingestId) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(ingestId, "ingestId");
        ReadSnapshot.Snapshot<Details> read = snapshot.read(() -> events.findById(tenant, ingestId)
                .map(event -> {
                    if (event.paymentId() == null) {
                        return new Details(event, null, List.of(), List.of());
                    }
                    Payment payment = payments.findById(tenant, event.paymentId())
                            .orElseThrow(() -> new IllegalStateException("delivery " + ingestId
                                    + " names a payment that does not exist"));
                    return new Details(event, payment, allocations.findByPayment(tenant, payment.id()),
                            issues.findOpenByPayment(tenant, payment.id()));
                })
                .orElse(null));
        return read.value() == null ? Optional.empty() : Optional.of(read);
    }
}
