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
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Low-level journal storage. Stage 1B puts a transactional posting service in front of it; nothing
 * else should call {@link #insert} directly.
 */
public class JournalRepository {

    private final JdbcClient jdbc;

    public JournalRepository(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /** Inserts header and lines. Must run inside a transaction so a partial journal can never commit. */
    public void insert(JournalTransaction journal) {
        jdbc.sql("""
                INSERT INTO journal_transactions (id, tenant_id, operation_key, kind, currency, reverses_journal_id, created_at)
                VALUES (:id, :tenant, :key, :kind, :currency, :reverses, :created)""")
                .param("id", journal.id())
                .param("tenant", journal.tenantId().value())
                .param("key", journal.operationKey())
                .param("kind", journal.kind().name())
                .param("currency", journal.currency().name())
                .param("reverses", journal.reversesJournalId())
                .param("created", toDb(journal.createdAt()))
                .update();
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

    public Optional<JournalTransaction> findByOperationKey(TenantId tenant, String operationKey) {
        return jdbc.sql("SELECT id FROM journal_transactions WHERE tenant_id = :tenant AND operation_key = :key")
                .param("tenant", tenant.value())
                .param("key", operationKey)
                .query(UUID.class)
                .optional()
                .flatMap(id -> findById(tenant, id));
    }

    public Optional<JournalTransaction> findById(TenantId tenant, UUID id) {
        Optional<Header> header = jdbc.sql("""
                        SELECT id, tenant_id, operation_key, kind, currency, reverses_journal_id, created_at
                          FROM journal_transactions WHERE tenant_id = :tenant AND id = :id""")
                .param("tenant", tenant.value())
                .param("id", id)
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
                          UUID reversesJournalId, java.time.Instant createdAt) {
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
