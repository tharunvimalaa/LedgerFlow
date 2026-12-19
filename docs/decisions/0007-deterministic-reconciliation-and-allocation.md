# ADR-0007: Deterministic invoice issuance, reconciliation and allocation

Date: 2026-12-19 · Status: accepted (Stage 1D, approved with corrections)

## Context
Invoices and payments arrive independently and in any order: payments before their invoice,
several payments for one invoice, and redeliveries. Each payment must be matched only to the
invoice its own source-qualified reference names, in its own tenant. The matched amount is
allocated exactly once. Residual funds are never lost. A crash at any point must not lose work or
create a second financial effect. Refunds, fuzzy matching, REST endpoints and Kafka are out of scope.

## Decisions

**1. Idempotent invoice issuance** (`InvoiceIssuanceService`).
- Identity is `invoices (tenant_id, source, external_ref)`, the V2 unique key. One owned
  READ COMMITTED transaction runs in this order:
  1. take the reference lock (decision 4)
  2. `INSERT ... ON CONFLICT DO NOTHING`
  3. post the INVOICE_ISSUED journal (ACCOUNTS_RECEIVABLE debit, REVENUE credit)
- Invoice and journal commit together or not at all.
- If the identity is already taken, the stored invoice is compared field by field (amount,
  issued_at, due_at) and by canonical hash:
  - identical → `REPLAYED`, the original invoice, nothing written
  - different → `CONFLICT`, the original is kept unchanged, nothing written
- If the field comparison and the hash comparison disagree, the call throws.
- Unlike 1C, an invoice conflict writes no durable evidence row. The schema has no invoice-scoped
  review reason, and returning the conflict is enough. **Approved for the MVP.**
- **A replay never duplicates.** Replaying an issuance (REPLAYED) writes no invoice and no
  issuance journal. The unique identity key and the journal's operation key make that impossible.
  It may, however, legitimately finish reconciliation work that is still pending: it runs the
  wake-up for its reference again. That wake-up only reconciles payments still AWAITING_INVOICE,
  for example after a crash between the invoice commit and its first wake-up. Each of those
  payments is allocated at most once (decision 4).

**2. Canonical invoice form v1** (`InvoiceCanonicalForm`).
- Same encoding as ADR-0006, now shared through `CanonicalText`: domain line `ledgerflow.invoice`,
  `v=1`, then these fields:
  - `tenant_id`, `source`, `external_ref`
  - `amount_minor`, `currency`
  - `issued_at`, and `due_at` (`~` when absent)
- Allocation state is not part of it.
- Stored in `invoices.payload_hash`.
- Golden vectors were computed independently with `shasum`. `BusinessPostingAudit.invoiceHashV1`
  re-implements the form in SQL.
- The payment canonical form was moved onto `CanonicalText` without any change: its 1C golden
  vectors still pass.

**3. Exact matching rules** (`ExactMatching`, pure domain code).
| Payment | Decision | Payment afterwards |
|---|---|---|
| state RECONCILED or NEEDS_REVIEW | no change (`Unchanged`) | unchanged |
| no reference | review MISSING_REFERENCE | NEEDS_REVIEW, unapplied |
| reference without source | review UNQUALIFIED_REFERENCE; never matched, even if one invoice has that ref | NEEDS_REVIEW, unapplied |
| qualified, no such invoice in the tenant | `AwaitingInvoice` | AWAITING_INVOICE, unapplied |
| qualified, invoice found | allocate min(payment unapplied, invoice outstanding) | RECONCILED if nothing is left |
| ... with residual | as above, plus review OVERPAYMENT; residual stays in `unapplied_minor` | NEEDS_REVIEW |
| ... invoice already PAID | no allocation, review OVERPAYMENT for the whole amount | NEEDS_REVIEW, unapplied |

- A payment is evaluated once, and so has at most one allocation.
- Payment identity columns are never written. The V2 trigger enforces this.
- Review items use the key `review/{paymentId}/{reason}`, inserted with `ON CONFLICT DO NOTHING`.
  Evidence for an overpayment records the invoice amount, outstanding before, applied and residual.

**4. One transaction per reconciliation; lock order reference → invoice → payment.**
- `ReconciliationService.reconcile` owns one READ COMMITTED transaction. Inside it:
  - read the payment; if it is already evaluated, return `Unchanged` with no locks taken
  - take the reference lock on the payment's qualified reference
  - `SELECT ... FOR UPDATE` the invoice, if it exists
  - `SELECT ... FOR UPDATE` the payment
  - decide on the locked, current rows
  - write the allocation row, the invoice counter, the payment counter and state, the ALLOCATION
    journal (UNAPPLIED_RECEIPTS debit, ACCOUNTS_RECEIVABLE credit) and any review item
- The approved order "invoice before payment" holds. The reference lock is taken before both rows,
  so the full order is reference → invoice → payment, and the same in every code path. A
  transaction holds at most one reference lock.
- Guards behind the service's own check:
  - V3's unique (tenant, payment, invoice) and the allocation operation key prevent a second
    allocation.
  - V2's deferred triggers reject counters that disagree with allocation rows.

**5. The missing-invoice race is closed with a reference-level lock.**
- `ReferenceLocks` takes `pg_advisory_xact_lock(hashtextextended('invoice-ref/{tenant}/{source}/{ref}', 0))`.
- Issuance takes it before inserting; matching takes it before looking the invoice up. So:
  - **Invoice first:** the payment's lookup, a new statement after the lock is granted, sees the
    committed invoice (READ COMMITTED) and matches.
  - **Payment first:** the payment commits AWAITING_INVOICE before the invoice can be inserted. The
    invoice's wake-up runs after its own commit and finds the payment.
- The lock is transaction-scoped, so it cannot leak. A 64-bit hash collision only makes two
  unrelated references take turns, which is safe.
- `ReconciliationConcurrencyIT` proves both orders deterministically. A transaction is paused while
  it holds the lock, and the test asserts the other transaction stays blocked. Mutation M1/M2
  (dropping either lock) fails both tests.

**6. Out-of-order delivery and recovery.** Both paths are explicit, bounded calls; nothing polls.
- Creating an invoice (CREATED or REPLAYED) wakes up to `wakeLimit` (default 100) payments waiting
  for its reference, oldest first, each in its own reconciliation transaction.
- `PaymentIntake` is ingestion (the unchanged 1C transaction), then reconciliation in a second
  transaction. Between the two, the payment is durably PENDING_EVALUATION.
- Only a delivery that legitimately represents the payment starts reconciliation: ACCEPTED (new or
  replayed) and DUPLICATE_PAYMENT (identical business fields under a new event id).
  PAYMENT_CONFLICT and EVENT_CONFLICT never do, even though they name an existing payment, and
  even when that payment is still pending after a crash. The original is recovered by its own
  redelivery or by the sweep.
- `ReconciliationService.sweep(tenant | all, limit, cursor)` reconciles one page of up to `limit`
  payments that still have work:
  - PENDING_EVALUATION payments
  - AWAITING_INVOICE payments whose invoice now exists
- **Continuation cursor, so failures cannot starve the sweep.** Pages follow the fixed order
  (occurred_at, tenant_id, id). Each page starts strictly after the cursor the previous page
  returned (`BatchReport.next`, null at the end of the pass).
  - A payment that fails is reported and passed over in that pass, so later payments are always
    reached. It is never retried in a tight loop.
  - It keeps its pending state, so a later pass (cursor = null), started by the caller, tries it
    again.
  - A pass is bounded by the payments eligible ahead of the cursor; nothing polls.
- **Structured failures.** Each failure in `BatchReport.failures` carries the tenant, the payment,
  a `FailureKind`, `retryable`, the PostgreSQL SQLState (if any), the exception type and a message
  of at most 500 characters.

  | Kind | Retryable | Cause |
  |---|---|---|
  | `RETRIES_EXHAUSTED` | yes | a lock timeout, deadlock or serialisation failure on all bounded attempts |
  | `TRANSIENT_DATABASE_ERROR` | yes | connection loss (SQLState 08…), admin shutdown (57P…) |
  | `INTEGRITY_VIOLATION` | no | constraint or trigger refusal (23…) |
  | `INVARIANT_VIOLATION` | no | a domain invariant or invalid request (`IllegalStateException`, `IllegalArgumentException`) |
  | `UNEXPECTED` | no | anything else |

  Nothing a failed attempt wrote is committed.
- What recovers each crash:
  - crash after ingestion → the sweep, or a redelivery of the event
  - crash after the invoice commits, before wake-up → the sweep, or a retry of the issuance
  - crash inside any transaction → it rolls back completely; the pending state remains

**7. Bounded retries; deterministic order without a claim of global ordering.**
- Each transaction sets `lock_timeout = 5s`.
- Lock timeouts, deadlocks and serialisation failures are retried at most 3 times, with
  10 ms × attempt backoff, and then rethrown. The payment keeps its pending state for the sweep.
- `TransientFailures` recognises them by SQLState (`55P03`, `40P01`, `40001`) as well as by
  Spring's `ConcurrencyFailureException`. Spring's default translation leaves `55P03` uncategorised.
- Integrity violations are never retried.
- Candidate lists (wake-ups, the sweep) are ordered by (occurred_at, id). That makes a given
  sequence of calls deterministic. It is not a global event order: payments that are evaluated
  concurrently are processed in commit order.
- The totals do not depend on order. An invoice's allocated total is always min(amount, sum of
  payments naming it). Only which payment carries a residual can differ.

**8. The independent audit is extended, with no schema change.**
- `BusinessPostingAudit` gains 19 checks, all over `numeric`:
  - issuance journals: missing, incorrect lines, orphaned or duplicate
  - the invoice hash
  - allocation journals: missing, incorrect lines, orphaned
  - the allocation key
  - cross-tenant links, looked up by id alone
  - allocations to an invoice the payment does not name
  - invoice and payment counters and statuses against the allocation rows
  - reconciliation states, residuals without review, inconsistent review items
  - per-tenant balances:
    - AR = invoiced − allocated
    - UNAPPLIED_RECEIPTS = remaining unapplied
    - CASH = received
    - REVENUE = invoiced
- No V5 migration in 1D: V2/V3 already enforce counters, uniqueness, tenant scoping and the state
  CHECKs.
- **Decided at review: a prerequisite for 1E.** A new migration will add deferred, database-level
  enforcement of:
  - issuance and allocation journal completeness
  - exact posting correctness
  - matching integrity
  The test fixtures will be adapted to it without weakening existing constraints. Until then,
  correctness comes from the service posting in the same transaction, and the audit detects any
  deviation.
- **Update (1E.0, ADR-0008):** implemented as V5. The database now refuses at commit an
  invoice or allocation without its exact journal, and any orphaned business journal. It refuses
  at insert an allocation against an invoice the payment's reference does not name, and any
  compensation of an issuance, allocation or real payment receipt journal. The services in this
  ADR already satisfied every rule and are unchanged. They now run as the restricted
  `ledgerflow_runtime` role.

## Consequences
- Reconciliation is synchronous and per payment, and is never part of the ingestion transaction.
  Stage 2 can move it onto workers without changing the rules: the pending states are already
  durable.
- A payment's NEEDS_REVIEW state is terminal in 1D. Resolving review items (manual allocation,
  refunds) is later work.
- The global sweep (`tenant = null`) crosses tenants only to find work. Each payment is still
  reconciled inside its own tenant.
