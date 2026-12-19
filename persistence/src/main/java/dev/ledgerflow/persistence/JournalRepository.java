package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.JdbcMapping.instant;
import static dev.ledgerflow.persistence.JdbcMapping.money;
import static dev.ledgerflow.persistence.JdbcMapping.toDb;
import static dev.ledgerflow.persistence.JdbcMapping.uuid;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.ledger.AccountCode;
import dev.ledgerflow.domain.ledger.EntrySide;
import dev.ledgerflow.domain.ledger.JournalKind;
import dev.ledgerflow.domain.ledger.JournalLine;
import dev.ledgerflow.domain.ledger.JournalTransaction;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Low-level journal storage, following the V3 lifecycle: insert header unsealed, insert lines,
 * seal. Write methods are package-private: {@link PostingService} is the only writer.
 */
public class JournalRepository {

    private final JdbcClient jdbc;

    public JournalRepository(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /**
     * Inserts the unsealed header unless the tenant already has this operation key.
     * With a concurrent uncommitted insert of the same key, PostgreSQL blocks until that
     * transaction ends, then either inserts (it rolled back) or does nothing (it committed).
     *
     * @return true if this call inserted the header
     */
    boolean insertHeaderIfAbsent(JournalTransaction journal) {
        return jdbc.sql("""
                INSERT INTO journal_transactions (id, tenant_id, operation_key, kind, currency, reverses_journal_id, created_at)
                VALUES (:id, :tenant, :key, :kind, :currency, :reverses, :created)
                ON CONFLICT (tenant_id, operation_key) DO NOTHING""")
                .param("id", journal.id())
                .param("tenant", journal.tenantId().value())
                .param("key", journal.operationKey())
                .param("kind", journal.kind().name())
                .param("currency", journal.currency().name())
                .param("reverses", journal.reversesJournalId())
                .param("created", toDb(journal.createdAt()))
                .update() == 1;
    }

    void insertLines(JournalTransaction journal) {
        for (JournalLine line : journal.lines()) {
            jdbc.sql("""
                    INSERT INTO journal_lines (tenant_id, journal_id, line_no, account_code, debit_minor, credit_minor)
                    VALUES (:tenant, :journal, :lineNo, :account, :debit, :credit)""")
                    .param("tenant", journal.tenantId().value())
                    .param("journal", journal.id())
                    .param("lineNo", (short) line.lineNo())
                    .param("account", line.account().name())
                    .param("debit", line.debitMinor())
                    .param("credit", line.creditMinor())
                    .update();
        }
    }

    /** Seals the journal; the database validates it. Returns false if it was not found unsealed. */
    boolean seal(TenantId tenant, UUID journalId) {
        return jdbc.sql("""
                UPDATE journal_transactions SET sealed_at = now()
                 WHERE tenant_id = :tenant AND id = :id AND sealed_at IS NULL""")
                .param("tenant", tenant.value())
                .param("id", journalId)
                .update() == 1;
    }

    public Optional<JournalTransaction> findByOperationKey(TenantId tenant, String operationKey) {
        return findHeader("operation_key = :value", tenant, operationKey);
    }

    public Optional<JournalTransaction> findById(TenantId tenant, UUID id) {
        return findHeader("id = :value", tenant, id);
    }

    /** The compensation of a journal, if one was posted. */
    public Optional<JournalTransaction> findCompensationOf(TenantId tenant, UUID originalId) {
        return findHeader("reverses_journal_id = :value", tenant, originalId);
    }

    public Optional<SealInfo> sealInfo(TenantId tenant, UUID id) {
        return jdbc.sql("""
                        SELECT sealed_at, line_count, total_minor FROM journal_transactions
                         WHERE tenant_id = :tenant AND id = :id""")
                .param("tenant", tenant.value())
                .param("id", id)
                .query((rs, row) -> new SealInfo(instant(rs, "sealed_at"),
                        (Integer) rs.getObject("line_count"), (Long) rs.getObject("total_minor")))
                .optional();
    }

    /** Seal metadata computed by the database at sealing time. */
    public record SealInfo(Instant sealedAt, Integer lineCount, Long totalMinor) {
        public boolean sealed() {
            return sealedAt != null;
        }
    }

    private Optional<JournalTransaction> findHeader(String predicate, TenantId tenant, Object value) {
        Optional<Header> header = jdbc.sql(
                        "SELECT id, tenant_id, operation_key, kind, currency, reverses_journal_id, created_at"
                                + " FROM journal_transactions WHERE tenant_id = :tenant AND " + predicate)
                .param("tenant", tenant.value())
                .param("value", value)
                .query(JournalRepository::mapHeader)
                .optional();
        return header.map(h -> new JournalTransaction(h.id, h.tenantId, h.operationKey, h.kind, h.currency,
                h.reversesJournalId, h.createdAt, findLines(tenant, h.id, h.currency)));
    }

    private List<JournalLine> findLines(TenantId tenant, UUID journalId, CurrencyCode currency) {
        return jdbc.sql("""
                        SELECT line_no, account_code, debit_minor, credit_minor
                          FROM journal_lines WHERE tenant_id = :tenant AND journal_id = :journal ORDER BY line_no""")
                .param("tenant", tenant.value())
                .param("journal", journalId)
                .query((rs, row) -> mapLine(rs, currency))
                .list();
    }

    private static JournalLine mapLine(ResultSet rs, CurrencyCode currency) throws SQLException {
        Money debit = money(rs, "debit_minor", currency);
        Money credit = money(rs, "credit_minor", currency);
        EntrySide side = debit.isPositive() ? EntrySide.DEBIT : EntrySide.CREDIT;
        return new JournalLine(rs.getInt("line_no"), AccountCode.valueOf(rs.getString("account_code")), side,
                side == EntrySide.DEBIT ? debit : credit);
    }

    private record Header(UUID id, TenantId tenantId, String operationKey, JournalKind kind, CurrencyCode currency,
                          UUID reversesJournalId, Instant createdAt) {
    }

    private static Header mapHeader(ResultSet rs, int row) throws SQLException {
        return new Header(
                uuid(rs, "id"),
                TenantId.of(rs.getString("tenant_id")),
                rs.getString("operation_key"),
                JournalKind.valueOf(rs.getString("kind")),
                CurrencyCode.valueOf(rs.getString("currency")),
                uuid(rs, "reverses_journal_id"),
                instant(rs, "created_at"));
    }
}
