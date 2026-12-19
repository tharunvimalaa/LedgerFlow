# ADR-0004: Core schema, identities and database-enforced integrity

Date: 2026-12-18 · Status: accepted (Stage 1A, approved with the source-qualification correction)

## Context
Stage 1 needs invoices, payments, allocations, journals and a review queue. The blueprint
requires tenant isolation, positive USD amounts, allocation bounds and unique operation keys,
enforced by the database and not only by Java.

## Decisions

**Identities (three kinds, never mixed)**
| Concept | Table | Unique key |
|---|---|---|
| Invoice | `invoices` | (tenant, source, external_ref) |
| Business payment | `payments` | (tenant, source, payment_ref) |
| Transport event | `payment_ingest` | (tenant, source, event_id) |
| Financial operation | `journal_transactions`, `allocations`, `reconciliation_exceptions` | (tenant, operation_key) |

Each identity row stores a SHA-256 `payload_hash` of its canonical content, so an identical retry
(same key, same hash) can be told apart from conflicting reuse (same key, different hash).

**Tenant isolation.** Every child table carries `tenant_id` and references parents by a composite
`(tenant_id, id)` foreign key. A row that links across tenants cannot be inserted. All repository
queries filter by tenant.

**Primary keys.** UUID version 7, generated in Java (`Ids.newId()`): time-ordered for index
locality, available before insert, so domain records never carry a null id.

**Database-enforced invariants (V2):**
- CHECK constraints: amounts > 0, currency = 'USD', `0 <= allocated <= amount`,
  `0 <= unapplied <= amount`, status consistent with counters, reference formats.
- Deferred constraint triggers verify at COMMIT that `invoices.allocated_minor` and
  `payments.amount - unapplied` equal the sum of their `allocations` rows. Counter drift and
  over-allocation therefore cannot commit, even from code that bypasses the domain.
- Allocations are immutable (UPDATE, DELETE and TRUNCATE are rejected). Invoices and payments cannot be deleted,
  and their identity, amount and hash columns cannot change.
- Journal lines must have exactly one positive side. A journal has at most one compensation.

**Deferred to V3 (Stage 1B):** journal balance at commit, and journal immutability. These belong
with the posting service and are tested together with it.

**Timestamps.** `timestamptz` stores microseconds; domain types reject sub-microsecond values so
a database round trip never silently changes a value. Input boundaries truncate explicitly.

**Source-qualified invoice references (review correction).** A payment points at an invoice with
the pair (`invoice_source`, `invoice_ref`), stored on `payments`, `payment_ingest` and
`reconciliation_exceptions`, and modelled as `InvoiceReference` in Java.
- Matching uses only the full invoice identity (tenant, invoice_source, invoice_ref). There is no
  lookup by bare reference, so the same reference in two source systems can never be confused.
- A reference without a source ("unqualified") is stored as received, but never matched
  automatically. It goes to review as `UNQUALIFIED_REFERENCE`.
- `invoice_source` without `invoice_ref` is rejected. `AWAITING_INVOICE` requires a qualified reference.
- `AMBIGUOUS_REFERENCE` was removed: with qualified matching there is at most one candidate.

**Matching indexes.** Invoice lookup uses the unique identity key. Payments waiting for an
invoice use a partial index on (tenant, invoice_source, invoice_ref) where
`reconciliation_state = 'AWAITING_INVOICE'`.

## Consequences
- Constraint triggers add per-row work at commit. The cost is measured in the 1H benchmark rather than assumed.
- Test data cannot be deleted. Tests isolate by creating a fresh tenant each, and the database is
  disposable (`docker compose ... down -v`).
- PostgreSQL may report any one of several violated CHECK constraints; tests accept each valid name.
