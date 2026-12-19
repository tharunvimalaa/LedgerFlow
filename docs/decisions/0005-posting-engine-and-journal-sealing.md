# ADR-0005: Double-entry posting engine and journal sealing

Date: 2026-12-18 · Status: accepted (Stage 1B, approved with corrections)

## Context
Every committed journal must balance, be immutable, and be posted at most once per business
operation. The blueprint requires enforcement in the Java posting routine and at the database
boundary. Future ingestion and allocation services must be able to post atomically with their
own writes.

## Decisions

**Business postings are pure domain functions** (`Postings`, no Spring, no I/O):
| Operation | Debit | Credit | Operation key |
|---|---|---|---|
| Invoice issued | ACCOUNTS_RECEIVABLE | REVENUE | `invoice-issued/{source}/{ref}` |
| Payment received | CASH | UNAPPLIED_RECEIPTS | `payment-received/{source}/{ref}` |
| Allocation | UNAPPLIED_RECEIPTS | ACCOUNTS_RECEIVABLE | `allocation/{paymentId}/{invoiceId}` |
| Compensation | flipped sides of the original | | `compensation/{originalJournalId}` |

Keys are deterministic, so a retried operation always produces the same key and fits the
256-character operation-key format for all valid inputs.

**One allocation per (payment, invoice) pair.** In the MVP a payment names one invoice. V3 enforces
this on the business pair itself with `UNIQUE (tenant_id, payment_id, invoice_id)`
(`allocations_one_per_payment_invoice`), so a different operation key cannot create a second
allocation for the same pair. Partial applications of one payment across several invoices, if
ever needed, require a new ADR.

**Upgrade safeguard.** Before changing anything, V3 refuses to run (and PostgreSQL's
transactional DDL leaves the schema at V2) if either of these holds:
- any V2 journal or journal line exists. V2 had no sealing, so those rows were never validated
  and V3 does not seal them retroactively.
- any (payment, invoice) pair has more than one allocation.
Stage 1 databases are disposable, so the remedy is a reset. `MigrationUpgradeIT` tests each
path in its own throwaway container: compatible data upgrades, unsealed journals are refused,
duplicate pairs are refused, and an empty database upgrades.

**Journal lifecycle enforced by V3**, independent of Java:
1. The header is inserted unsealed; inserting it already sealed is rejected.
2. Lines are insert-only, and can be added only while the header is unsealed. A line insert takes
   `FOR SHARE` on the header, which serialises with sealing.
3. Sealing is `UPDATE ... SET sealed_at = now() WHERE sealed_at IS NULL`. A BEFORE UPDATE
   trigger validates:
   - at least 2 lines
   - line numbers contiguous 1..n
   - debits = credits, summed as `numeric` so aggregation cannot overflow
   - total ≤ 2^63−1, the same limit as Java `Money`
   - for compensations: original sealed, not itself a compensation, same currency and line count,
     and every line the exact inverse
   It computes `line_count` and `total_minor` itself; values from the caller are overwritten.
   Sealing may not change any other column.
4. A deferred constraint trigger rejects COMMIT if any journal inserted in the transaction is unsealed.
5. After sealing: no UPDATE, DELETE or TRUNCATE of headers or lines, and no new lines.

Concurrent sealers serialise on the row lock taken by the UPDATE; the second sees `sealed_at`
already set and fails (or matches no row, through the `sealed_at IS NULL` guard).

**PostingService transaction contract.** Equivalent to `Propagation.MANDATORY`:
- It refuses to run without an active Spring transaction, and writes header, lines and seal in
  the caller's transaction, so postings commit or roll back with the caller's other writes.
- It expects READ COMMITTED.
- `post()` is package-private, so callers can only post journals built by `Postings`.

**Idempotency.**
- The header is inserted with `ON CONFLICT (tenant_id, operation_key) DO NOTHING`.
- On conflict, the existing journal is loaded and compared by content (id and timestamp are ignored):
  - identical → `AlreadyPosted` (no new effect)
  - different → `JournalConflictException`
- A concurrent duplicate blocks on the unique index until the first transaction ends, then sees
  the committed row.

**Compensation is internal.** `PostingService.compensate` is package-private and nothing in the
API or the business flows calls it. Refunds and allocation reversals are not offered: their effect
on invoice and payment balances (counters, statuses, review items) is not defined yet. Each
compensation has a unique key per original (`compensation/{id}`), and the V2 unique
`(tenant_id, reverses_journal_id)` constraint means a journal is compensated at most once, even
under a different key.

**Independent audit, and its current scope.** `LedgerAudit` recomputes invariants from raw
rows: balance, line count and numbering, seal metadata, compensation inverses, trial balance per
tenant, allocation drift and bounds, cross-tenant links and duplicate keys. Tests run it after
every case.

It validates **structural integrity only, not the completeness or correctness of business
postings**. A clean report today does not prove that:
- every invoice has its INVOICE_ISSUED journal, every payment its PAYMENT_RECEIVED journal,
  and every allocation its ALLOCATION journal
- each journal carries the right amount on the right accounts for its business record
- no journal exists without a business record (orphaned journals)
- invoice allocated totals agree with the allocation journals posted against receivables
These business-posting audits are acceptance criteria for 1C (ingestion: payments and events)
and 1D (allocation and reconciliation). See `docs/progress.md`.

## Consequences
- Every posting takes 2 + n statements (header, n lines, seal), plus the seal trigger's aggregate
  and the deferred check at commit. The cost is measured in 1H, not assumed.
- PostgreSQL superusers can still bypass triggers (for example with `session_replication_role`).
  The protection is aimed at application bugs and the application role, not at database administrators.
- A future refund or reversal needs its own ADR that defines balance effects before using compensation.
- The application and the migrations currently use the same database account (ADR-0003), so the
  application role could run DDL. Separate migration and restricted runtime roles are scheduled
  before any business API is exposed (1E prerequisite).
