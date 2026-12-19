package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.TenantId;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.TransactionSystemException;

/**
 * V3 journal enforcement, attacked with raw SQL that bypasses PostingService and the Java domain.
 * Nothing here may leave an invalid journal committed.
 */
class JournalIntegrityIT extends PostgresTestSupport {

    // ---- raw SQL helpers (no validation on purpose) ---------------------------------------

    private static UUID header(TenantId t, String key, String kind, UUID reverses) {
        return header(JDBC, t, key, kind, reverses);
    }

    private static UUID header(JdbcClient jdbc, TenantId t, String key, String kind, UUID reverses) {
        return jdbc.sql("""
                INSERT INTO journal_transactions (id, tenant_id, operation_key, kind, currency, reverses_journal_id)
                VALUES (gen_random_uuid(), :t, :k, :kind, 'USD', :r) RETURNING id""")
                .param("t", t.value()).param("k", key).param("kind", kind).param("r", reverses)
                .query(UUID.class).single();
    }

    /**
     * A generic journal header. The V3 mechanics are kind-agnostic; PAYMENT_RECEIVED is used because
     * V5 ties INVOICE_ISSUED and ALLOCATION journals to their invoice or allocation (see
     * BusinessJournalEnforcementIT), which these tests do not need.
     */
    private static UUID header(TenantId t, String key) {
        return header(t, key, "PAYMENT_RECEIVED", null);
    }

    private static void line(TenantId t, UUID journal, int no, String account, long debit, long credit) {
        line(JDBC, t, journal, no, account, debit, credit);
    }

    private static void line(JdbcClient jdbc, TenantId t, UUID journal, int no, String account, long debit, long credit) {
        jdbc.sql("""
                INSERT INTO journal_lines (tenant_id, journal_id, line_no, account_code, debit_minor, credit_minor)
                VALUES (:t, :j, :n, :a, :d, :c)""")
                .param("t", t.value()).param("j", journal).param("n", no).param("a", account)
                .param("d", debit).param("c", credit).update();
    }

    private static int seal(TenantId t, UUID journal) {
        return JDBC.sql("UPDATE journal_transactions SET sealed_at = now() WHERE tenant_id = :t AND id = :j AND sealed_at IS NULL")
                .param("t", t.value()).param("j", journal).update();
    }

    /** A valid, committed receipt journal: cash debit / unapplied receipts credit. */
    private static UUID committedJournal(TenantId t, String key, long amount) {
        return TX.execute(s -> {
            UUID j = header(t, key);
            line(t, j, 1, "CASH", amount, 0);
            line(t, j, 2, "UNAPPLIED_RECEIPTS", 0, amount);
            assertThat(seal(t, j)).isEqualTo(1);
            return j;
        });
    }

    private static long count(String sql, Object id) {
        return JDBC.sql(sql).param("id", id).query(Long.class).single();
    }

    // ---- tests -----------------------------------------------------------------------------

    @Nested
    class Sealing {

        @Test
        void validJournalSealsAndDatabaseComputesMetadata() {
            TenantId t = newTenant();
            UUID j = committedJournal(t, "op-1", 125_000);
            Map<String, Object> row = JDBC.sql("SELECT sealed_at, line_count, total_minor FROM journal_transactions WHERE id = :id")
                    .param("id", j).query().singleRow();
            assertThat(row.get("sealed_at")).isNotNull();
            assertThat(row.get("line_count")).isEqualTo(2);
            assertThat(row.get("total_minor")).isEqualTo(125_000L);
        }

        @Test
        void forgedMetadataIsOverwrittenBySeal() {
            TenantId t = newTenant();
            // The runtime role may update only sealed_at ...
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> {
                UUID id = header(t, "op-0");
                JDBC.sql("UPDATE journal_transactions SET line_count = 99 WHERE id = :id").param("id", id).update();
            })).hasMessageContaining("permission denied");
            // ... and when the table owner forges the metadata, the seal trigger overwrites it.
            UUID j = OWNER_TX.execute(s -> {
                UUID id = header(OWNER, t, "op-1", "PAYMENT_RECEIVED", null);
                line(OWNER, t, id, 1, "CASH", 10, 0);
                line(OWNER, t, id, 2, "UNAPPLIED_RECEIPTS", 0, 10);
                OWNER.sql("UPDATE journal_transactions SET sealed_at = now(), line_count = 99, total_minor = 1 WHERE id = :id")
                        .param("id", id).update();
                return id;
            });
            assertThat(count("SELECT line_count FROM journal_transactions WHERE id = :id", j)).isEqualTo(2);
            assertThat(count("SELECT total_minor FROM journal_transactions WHERE id = :id", j)).isEqualTo(10);
        }

        @Test
        void unsealedJournalCannotCommit() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> {
                UUID j = header(t, "op-1");
                line(t, j, 1, "CASH", 10, 0);
                line(t, j, 2, "UNAPPLIED_RECEIPTS", 0, 10);
            }))
                    .isInstanceOf(TransactionSystemException.class)
                    .hasStackTraceContaining("was not sealed before commit");
            assertThat(count("SELECT count(*) FROM journal_transactions WHERE tenant_id = :id", t.value())).isZero();
        }

        @Test
        void headerCannotBeInsertedAlreadySealed() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> JDBC.sql("""
                    INSERT INTO journal_transactions (id, tenant_id, operation_key, kind, currency, sealed_at, line_count, total_minor)
                    VALUES (gen_random_uuid(), :t, 'op-1', 'PAYMENT_RECEIVED', 'USD', now(), 2, 10)""").param("t", t.value()).update()))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("must be inserted unsealed");
        }

        @Test
        void emptyJournalIsRejected() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> seal(t, header(t, "op-1"))))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("has 0 line(s); at least two are required");
        }

        @Test
        void singleLineJournalIsRejected() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> {
                UUID j = header(t, "op-1");
                line(t, j, 1, "CASH", 10, 0);
                seal(t, j);
            }))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("has 1 line(s)");
        }

        @Test
        void unbalancedJournalIsRejected() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> {
                UUID j = header(t, "op-1");
                line(t, j, 1, "ACCOUNTS_RECEIVABLE", 100, 0);
                line(t, j, 2, "REVENUE", 0, 99);
                seal(t, j);
            }))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("is unbalanced: debits 100 <> credits 99");
        }

        @Test
        void nonContiguousLineNumbersAreRejected() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> {
                UUID j = header(t, "op-1");
                line(t, j, 1, "CASH", 10, 0);
                line(t, j, 3, "UNAPPLIED_RECEIPTS", 0, 10);
                seal(t, j);
            }))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("must be contiguous");
        }

        @Test
        void totalBeyondSigned64BitsIsRejectedLikeJavaMoney() {
            TenantId t = newTenant();
            // Every line fits in bigint and the journal balances, but the total does not fit:
            // Java's Money.plus would throw ArithmeticException for the same journal.
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> {
                UUID j = header(t, "op-1");
                line(t, j, 1, "CASH", Long.MAX_VALUE, 0);
                line(t, j, 2, "CASH", 1, 0);
                line(t, j, 3, "UNAPPLIED_RECEIPTS", 0, Long.MAX_VALUE);
                line(t, j, 4, "UNAPPLIED_RECEIPTS", 0, 1);
                seal(t, j);
            }))
                    .isInstanceOf(DataAccessException.class)
                    .hasMessageContaining("exceeds the signed 64-bit range");
        }

        @Test
        void maximumRepresentableTotalIsAccepted() {
            TenantId t = newTenant();
            assertThatCode(() -> committedJournal(t, "op-max", Long.MAX_VALUE)).doesNotThrowAnyException();
        }

        @Test
        void sealingMustNotChangeOtherColumns() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> JDBC.sql(
                    "UPDATE journal_transactions SET sealed_at = now(), kind = 'COMPENSATION' WHERE id = :j")
                    .param("j", header(t, "op-0")).update()))
                    .hasMessageContaining("permission denied");
            assertThatThrownBy(() -> OWNER_TX.executeWithoutResult(s -> {
                UUID j = header(OWNER, t, "op-1", "PAYMENT_RECEIVED", null);
                line(OWNER, t, j, 1, "CASH", 10, 0);
                line(OWNER, t, j, 2, "UNAPPLIED_RECEIPTS", 0, 10);
                OWNER.sql("UPDATE journal_transactions SET sealed_at = now(), currency = 'USD', created_at = now() - interval '1 day' WHERE id = :j")
                        .param("j", j).update();
            }))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("must not change any other column");
        }

        @Test
        void unsealedHeaderCannotBeEditedOtherThanBySealing() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> {
                UUID j = header(t, "op-1");
                JDBC.sql("UPDATE journal_transactions SET operation_key = 'op-2' WHERE id = :j").param("j", j).update();
            })).hasMessageContaining("permission denied");
            assertThatThrownBy(() -> OWNER_TX.executeWithoutResult(s -> {
                UUID j = header(OWNER, t, "op-1", "PAYMENT_RECEIVED", null);
                OWNER.sql("UPDATE journal_transactions SET operation_key = 'op-2' WHERE id = :j").param("j", j).update();
            }))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("only permitted update");
        }

        @Test
        void linesAreInsertOnlyEvenBeforeSealing() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> {
                UUID j = header(t, "op-1");
                line(t, j, 1, "CASH", 10, 0);
                JDBC.sql("UPDATE journal_lines SET debit_minor = 5 WHERE journal_id = :j").param("j", j).update();
            })).hasMessageContaining("permission denied");
            assertThatThrownBy(() -> OWNER_TX.executeWithoutResult(s -> {
                UUID j = header(OWNER, t, "op-1", "PAYMENT_RECEIVED", null);
                line(OWNER, t, j, 1, "CASH", 10, 0);
                OWNER.sql("UPDATE journal_lines SET debit_minor = 5 WHERE journal_id = :j").param("j", j).update();
            }))
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("immutable");
        }
    }

    @Nested
    class AfterSealing {

        @Test
        void appendingALineInTheSameTransactionIsRejected() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> {
                UUID j = header(t, "op-1");
                line(t, j, 1, "CASH", 10, 0);
                line(t, j, 2, "UNAPPLIED_RECEIPTS", 0, 10);
                seal(t, j);
                line(t, j, 3, "CASH", 5, 0);
            }))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("is sealed; lines cannot be added");
        }

        @Test
        void appendingALineLaterIsRejected() {
            TenantId t = newTenant();
            UUID j = committedJournal(t, "op-1", 100);
            assertThatThrownBy(() -> line(t, j, 3, "CASH", 5, 0))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("is sealed; lines cannot be added");
        }

        @Test
        void sealedHeaderIsImmutable() {
            TenantId t = newTenant();
            UUID j = committedJournal(t, "op-1", 100);
            assertDeniedToRuntimeAndRefusedForOwner(
                    "UPDATE journal_transactions SET operation_key = 'op-x' WHERE id = '" + j + "'", "is sealed and immutable");
            assertThatThrownBy(() -> JDBC.sql("UPDATE journal_transactions SET sealed_at = now() WHERE id = :j").param("j", j).update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("is sealed and immutable");
            assertThat(seal(t, j)).as("guarded re-seal touches nothing").isZero();
        }

        @Test
        void sealedLinesCannotBeUpdatedOrDeleted() {
            TenantId t = newTenant();
            UUID j = committedJournal(t, "op-1", 100);
            assertDeniedToRuntimeAndRefusedForOwner(
                    "UPDATE journal_lines SET debit_minor = 1 WHERE journal_id = '" + j + "' AND line_no = 1", "immutable");
            assertDeniedToRuntimeAndRefusedForOwner("DELETE FROM journal_lines WHERE journal_id = '" + j + "'", "immutable");
        }

        @Test
        void journalsCannotBeDeletedOrTruncated() {
            TenantId t = newTenant();
            UUID j = committedJournal(t, "op-1", 100);
            assertDeniedToRuntimeAndRefusedForOwner("DELETE FROM journal_transactions WHERE id = '" + j + "'", "immutable");
            assertDeniedToRuntimeAndRefusedForOwner("TRUNCATE journal_lines", "immutable");
            assertDeniedToRuntimeAndRefusedForOwner("TRUNCATE journal_transactions CASCADE", "immutable");
            assertThat(count("SELECT count(*) FROM journal_lines WHERE journal_id = :id", j)).isEqualTo(2);
        }
    }

    @Nested
    class KeysAndTenants {

        @Test
        void operationKeyIsUniquePerTenantOnly() {
            TenantId t = newTenant();
            committedJournal(t, "op-1", 100);
            assertThatThrownBy(() -> committedJournal(t, "op-1", 100))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("journal_transactions_operation_key");
            assertThatCode(() -> committedJournal(newTenant(), "op-1", 100)).doesNotThrowAnyException();
        }

        @Test
        void lineCannotJoinAnotherTenantsJournal() {
            UUID journalB = committedJournal(newTenant(), "op-1", 100);
            TenantId a = newTenant();
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> line(a, journalB, 3, "CASH", 1, 0)))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("journal_lines_journal_fk");
        }

        @Test
        void lineMustHaveExactlyOnePositiveSide() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> line(t, header(t, "op-1"), 1, "CASH", 10, 10)))
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("journal_lines_exactly_one_side");
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> line(t, header(t, "op-2"), 1, "CASH", 0, 0)))
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("journal_lines_exactly_one_side");
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> line(t, header(t, "op-3"), 1, "CASH", -5, 0)))
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("journal_lines_amounts_nonnegative");
        }
    }

    @Nested
    class Compensation {

        /** Posts a raw compensation of {@code original} with the given lines; returns its id. */
        private UUID compensate(TenantId t, String key, UUID original, long[][] lines, String[] accounts) {
            return TX.execute(s -> {
                UUID c = header(t, key, "COMPENSATION", original);
                for (int i = 0; i < lines.length; i++) {
                    line(t, c, i + 1, accounts[i], lines[i][0], lines[i][1]);
                }
                seal(t, c);
                return c;
            });
        }

        private static final String[] RECEIPT_ACCOUNTS = {"CASH", "UNAPPLIED_RECEIPTS"};

        @Test
        void exactInverseIsAccepted() {
            TenantId t = newTenant();
            UUID original = committedJournal(t, "op-1", 100);
            UUID c = compensate(t, "comp-1", original, new long[][]{{0, 100}, {100, 0}}, RECEIPT_ACCOUNTS);
            assertThat(count("SELECT count(*) FROM journal_transactions WHERE id = :id AND sealed_at IS NOT NULL", c)).isOne();
        }

        @Test
        void wrongAmountIsRejected() {
            TenantId t = newTenant();
            UUID original = committedJournal(t, "op-1", 100);
            assertThatThrownBy(() -> compensate(t, "comp-1", original, new long[][]{{0, 90}, {90, 0}}, RECEIPT_ACCOUNTS))
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("is not the exact inverse");
        }

        @Test
        void sameSidesInsteadOfFlippedIsRejected() {
            TenantId t = newTenant();
            UUID original = committedJournal(t, "op-1", 100);
            assertThatThrownBy(() -> compensate(t, "comp-1", original, new long[][]{{100, 0}, {0, 100}}, RECEIPT_ACCOUNTS))
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("is not the exact inverse");
        }

        @Test
        void wrongAccountIsRejected() {
            TenantId t = newTenant();
            UUID original = committedJournal(t, "op-1", 100);
            assertThatThrownBy(() -> compensate(t, "comp-1", original, new long[][]{{0, 100}, {100, 0}},
                    new String[]{"CASH", "REVENUE"}))
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("is not the exact inverse");
        }

        @Test
        void differentLineCountIsRejected() {
            TenantId t = newTenant();
            UUID original = committedJournal(t, "op-1", 100);
            assertThatThrownBy(() -> compensate(t, "comp-1", original, new long[][]{{0, 60}, {0, 40}, {100, 0}},
                    new String[]{"CASH", "CASH", "UNAPPLIED_RECEIPTS"}))
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("is not the exact inverse");
        }

        @Test
        void secondCompensationIsRejected() {
            TenantId t = newTenant();
            UUID original = committedJournal(t, "op-1", 100);
            compensate(t, "comp-1", original, new long[][]{{0, 100}, {100, 0}}, RECEIPT_ACCOUNTS);
            assertThatThrownBy(() -> compensate(t, "comp-2", original, new long[][]{{0, 100}, {100, 0}}, RECEIPT_ACCOUNTS))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("journal_transactions_single_reversal");
        }

        @Test
        void compensationOfACompensationIsRejected() {
            TenantId t = newTenant();
            UUID original = committedJournal(t, "op-1", 100);
            UUID c = compensate(t, "comp-1", original, new long[][]{{0, 100}, {100, 0}}, RECEIPT_ACCOUNTS);
            assertThatThrownBy(() -> compensate(t, "comp-2", c, new long[][]{{100, 0}, {0, 100}}, RECEIPT_ACCOUNTS))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("cannot itself be compensated");
        }

        @Test
        void unsealedOriginalCannotBeCompensated() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> {
                UUID original = header(t, "op-1");
                line(t, original, 1, "ACCOUNTS_RECEIVABLE", 100, 0);
                line(t, original, 2, "REVENUE", 0, 100);
                UUID c = header(t, "comp-1", "COMPENSATION", original);
                line(t, c, 1, "ACCOUNTS_RECEIVABLE", 0, 100);
                line(t, c, 2, "REVENUE", 100, 0);
                seal(t, c);
            }))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("cannot compensate unsealed journal");
        }

        @Test
        void crossTenantCompensationIsRejected() {
            UUID originalB = committedJournal(newTenant(), "op-1", 100);
            TenantId a = newTenant();
            assertThatThrownBy(() -> compensate(a, "comp-1", originalB, new long[][]{{0, 100}, {100, 0}}, RECEIPT_ACCOUNTS))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("journal_transactions_reverses_fk");
        }

        @Test
        void onlyCompensationsMayReferenceAnotherJournal() {
            TenantId t = newTenant();
            UUID original = committedJournal(t, "op-1", 100);
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> header(t, "op-2", "PAYMENT_RECEIVED", original)))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("journal_transactions_compensation_links");
        }
    }
}
