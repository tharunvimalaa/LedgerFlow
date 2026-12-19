# ADR-0006: Transactional, idempotent payment ingestion

Date: 2026-12-19 · Status: accepted (Stage 1C, approved with corrections)

## Context
A payment event can be redelivered, redelivered under a new event id, or reused with different
content. Each business payment must have exactly one financial effect (one PAYMENT_RECEIVED journal).
Every delivery must be accounted for, and conflicts must leave durable evidence. Matching and
allocation are out of scope (1D).

## Decisions

**Two identities, two hashes.**
| Identity | Key (unique index) | Hash compared |
|---|---|---|
| Transport event | `payment_ingest (tenant_id, source, event_id)` | event hash, `payment_ingest.payload_hash` |
| Business payment | `payments (tenant_id, source, payment_ref)` | business hash, `payments.payload_hash` = `payment_ingest.business_hash` |

**Canonical form v1** (`PaymentCanonicalForm`). UTF-8 text with a domain line
(`ledgerflow.payment` or `ledgerflow.payment-event`), `v=1`, then one `name=value` line per field in a
fixed order.
- Each value is `~` for null, otherwise `<UTF-8 byte length>:<value>`. Null, unqualified and
  qualified invoice references therefore hash differently, and field boundaries are unambiguous.
- Amounts are decimal minor units.
- Timestamps are UTC with exactly six fractional digits, so an instant hashes the same whatever
  offset or precision it was parsed from. Sub-microsecond input is rejected, never truncated, and
  the range is 1970 to 9999.
- The business hash covers tenant, source, payment_ref, invoice source and reference, amount,
  currency and occurred_at. It excludes the event id, the envelope (type, schema_version) and
  received_at.
- The event hash covers the envelope, the event id and every business field. It excludes only
  received_at, which the receiver assigns.
- `hash_version` is stored next to every hash. Golden vectors pin v1; they were computed
  independently with `shasum`. Any output change needs v2, a new ADR and a migration.
- Hashes are never trusted: `PaymentEvent` recomputes them on construction, and on every load from
  the database. `BusinessPostingAudit` recomputes them a second time, in SQL.

**Algorithm.** One READ COMMITTED transaction per call. `PaymentIngestionService` owns it and
refuses to run inside a caller's transaction, so a caller's rollback cannot discard conflict evidence.
1. `INSERT` the event as RECEIVED `ON CONFLICT DO NOTHING`. If the key was taken: same event hash →
   return the original result, writing nothing. Otherwise → EVENT_ID_REUSED evidence plus a review
   item (`EVENT_ID_CONFLICT`), and the original event stays untouched.
2. `INSERT` the payment `ON CONFLICT DO NOTHING`. If inserted → post the receipt journal (ADR-0005)
   and resolve the event as PROCESSED. If the key was taken and the business fields are equal →
   DUPLICATE_PAYMENT, with no journal. If they differ → CONFLICT, the delivery row is kept, plus
   PAYMENT_REF_REUSED evidence and a review item (`CONFLICTING_DUPLICATE`).

Concurrency safety comes from the unique keys. A competing insert blocks until the other
transaction ends, then sees the committed row. Keys are always taken in the order event, then
payment, and a waiting transaction holds no key that another one needs. The implemented paths
therefore have no lock cycle, and the concurrency tests observed no deadlock. A Java existence check is never used as the guard. Mutation C in `docs/progress.md`
shows what happens when one is.

**Outcomes as results, failures as exceptions.** Expected conflicts return `IngestionResult`, so their
evidence commits. Unexpected failures throw and roll back every write of the call: event, payment,
journal, outcome and evidence. A retry then starts from scratch. Examples are a database error, an
already existing receipt journal for a new payment (orphan) and injected faults.

**Database enforcement (V4).**
- Ingest rows are inserted as RECEIVED and resolved exactly once.
- Identity and payload never change, even before resolution.
- Terminal rows cannot be updated, deleted or truncated.
- The resolution trigger checks the named payment:
  - **Same identity**: same tenant, source and payment_ref.
  - **Fields, not just hashes** (review correction): the immutable business fields invoice_source,
    invoice_ref, amount_minor, currency and occurred_at are compared null-safely
    (`IS NOT DISTINCT FROM`), and the business hashes are compared too.
    - PROCESSED and DUPLICATE_PAYMENT require equal fields and an equal hash.
    - CONFLICT requires different fields and a different hash.
    - A copied or forged hash therefore cannot turn different fields into a duplicate, or
      identical fields into a conflict.
  - **Exact receipt** (review correction), for PROCESSED: the linked journal is the payment's own
    sealed, non-compensation PAYMENT_RECEIVED journal (same key and currency). It has exactly two
    lines, one CASH debit and one UNAPPLIED_RECEIPTS credit, each for the payment amount. A
    balanced journal on other accounts, a split or a swapped journal is refused.
- Unique indexes allow one PROCESSED delivery per payment and one delivery per journal. Unique
  indexes stay enforced even when a superuser switches triggers off.
- `payment_ingest_conflicts` is insert-only, unique per attempted delivery
  (tenant, source, event_id, event_hash), and a CHECK requires a real hash difference.
- Upgrade safeguard (review correction): V4 refuses to run, leaving the schema at V3, if any of
  these exist, because nothing written before V4 can have a valid ingestion history:
  - `payment_ingest` rows (they predate canonical hashing)
  - payments (no accepted delivery, unverified hash)
  - payment receipt journals (kind PAYMENT_RECEIVED or a `payment-received/` key)

  Invoices and their journals upgrade normally.

**Review queue.** One review item per conflict row (operation key `ingest-conflict/{id}`), with evidence
JSON built by the database from the stored conflict row. Under V2's one-open-item-per-payment-and-reason
index, further conflicts for the same payment add evidence rows but no second open item.

**Business-posting audit** (`BusinessPostingAudit`, 14 checks, whole database or one tenant). It
detects payments without a receipt journal, receipts with wrong accounts or amounts, orphaned
receipts (including extra receipts under made-up keys), receipts not linked to exactly one
accepted delivery, payments without exactly one accepted delivery, hash mismatches (recomputed in
SQL), inconsistent duplicate, conflict and accepted deliveries, inconsistent conflict evidence,
conflicts without a review item, and unresolved events.

## Approved decisions (1C review)
- **Grouped review items**: one open item per (payment, reason); every conflict keeps its own evidence row.
- **Canonical hash versioning**: as above; `payments.payload_hash` is business hash v1 until a v2 migration.
- **Synchronous unresolved-event audit**: in Stage 1, any committed RECEIVED event is a violation.
- **Transaction ownership**: the ingestion service owns its transaction and refuses an enclosing one.

**Revisit in Stage 2.** Asynchronous acceptance (durable RECEIVED plus outbox, then a worker
resolving) splits the transaction boundary in two: accept, then resolve. The worker's transaction
must keep the same guarantees: one financial effect, rollback of unexpected failures, and committed
conflict evidence. The `unresolved_ingest_events` audit then becomes "RECEIVED for longer than a
documented threshold".

## Consequences
- An accepted delivery takes 7 statements (event, payment, journal header, 2 lines, seal, resolve),
  plus the trigger lookups (payment, journal and 3 line counts). The cost is measured in 1H.
- `payments.payload_hash` has no version column. It is defined as business hash v1. A v2 needs a
  migration that versions it.
- PostgreSQL superusers can still bypass triggers. The audit is what detects such tampering.
