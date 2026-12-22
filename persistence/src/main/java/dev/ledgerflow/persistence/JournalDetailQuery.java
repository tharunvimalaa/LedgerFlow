package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.ledger.JournalTransaction;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * One journal transaction with its lines, seal and compensation link, for transaction drill-down (Stage 3B).
 * Read from one {@link ReadSnapshot}: a journal and its lines are written in one transaction and never change
 * afterwards, but its seal and the compensation that may later reverse it are separate facts, and the snapshot
 * makes them agree with each other.
 */
public final class JournalDetailQuery {

    /**
     * @param seal           when the journal was sealed and the totals the database computed then
     * @param compensationId the journal that reverses this one, if one was posted
     */
    public record Detail(JournalTransaction journal, JournalRepository.SealInfo seal, UUID compensationId) {
    }

    private final ReadSnapshot snapshot;
    private final JournalRepository journals;

    public JournalDetailQuery(PlatformTransactionManager transactions, JdbcClient jdbc) {
        this.snapshot = new ReadSnapshot(transactions, jdbc);
        this.journals = new JournalRepository(jdbc);
    }

    /** Empty if no journal with this id exists in {@code tenant}. */
    public Optional<ReadSnapshot.Snapshot<Detail>> find(TenantId tenant, UUID id) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(id, "id");
        ReadSnapshot.Snapshot<Detail> read = snapshot.read(() -> journals.findById(tenant, id)
                .map(j -> new Detail(j, journals.sealInfo(tenant, id).orElseThrow(),
                        journals.findCompensationOf(tenant, id).map(JournalTransaction::id).orElse(null)))
                .orElse(null));
        return read.value() == null ? Optional.empty() : Optional.of(read);
    }
}
