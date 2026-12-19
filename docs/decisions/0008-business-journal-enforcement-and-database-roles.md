# ADR-0008: Database enforcement of business journals, and separate database roles

Date: 2026-12-19 · Status: accepted (Stage 1E.0)

## Context
Through 1D, the rule "every invoice and allocation has its one exact journal" was kept by the
Java services and checked afterwards by `BusinessPostingAudit`. Raw SQL could commit an invoice
with no journal, an orphaned journal, or an allocation guessed against an invoice the payment
never named. The 1D review made database enforcement a prerequisite for 1E. Separately, the API
and Flyway shared one superuser connection, so any application bug or injection could alter
tables, disable triggers (`session_replication_role`) or TRUNCATE the ledger.

## Decisions

**1. V5 enforces business journals at commit, per row** (`V5__business_journal_enforcement_and_runtime_role.sql`).
- Deferred constraint triggers (`DEFERRABLE INITIALLY DEFERRED`):

  | trigger | when | the committed state must have |
  |---|---|---|
  | `invoices_require_issuance_journal` | invoice inserted | the journal `invoice-issued/{source}/{ref}` in the same tenant: kind INVOICE_ISSUED, not a compensation, same currency, sealed, exactly line 1 ACCOUNTS_RECEIVABLE debit = amount and line 2 REVENUE credit = amount |
  | `allocations_require_journal` | allocation inserted | matching intact (decision 2) and the journal under its key: kind ALLOCATION, exactly line 1 UNAPPLIED_RECEIPTS debit = amount and line 2 ACCOUNTS_RECEIVABLE credit = amount |
  | `journal_transactions_require_owner` | INVOICE_ISSUED or ALLOCATION journal inserted | its invoice or allocation exists, named by its key, and the journal is exactly that record's journal (no orphans, no second journal under a variant key) |

- Inside a transaction the order is free: records and journals may be written in any order and
  pass through incomplete states. Only the committed state is checked.
- **Exactly one** follows from the checks combined with the existing unique keys:
  - operation keys are unique per tenant (V2);
  - an allocation's key is fixed by its (payment, invoice) pair (decision 2), and that pair is
    unique (V3);
  - every journal of these kinds must use, and own, its record's key.
- **No table scans.** Each check reads only its own row's records through unique indexes:
  - `invoices_identity_key`
  - `journal_transactions_operation_key`
  - the journal_lines primary key
  - `allocations_one_per_payment_invoice`
  - the `(tenant_id, id)` keys

  The full-table checks in V5 run once, in the upgrade safeguard. One set of `ledger_*_problem`
  functions serves both the triggers and the safeguard, so the two apply identical rules.
- **Currency:** checked for equality with the record's currency. Today the V2 CHECKs allow USD
  only, so no other currency can be tested yet.

**2. Matching integrity: refused immediately** (`allocations_match_payment_reference`, BEFORE INSERT).
- An allocation must link the payment only to the invoice named by the payment's own
  source-qualified reference (`invoice_source`, `invoice_ref`), in the same tenant.
- An unqualified reference or a missing reference never matches.
- The allocation's currency must equal both the payment's and the invoice's.
- The operation key must be `allocation/{payment_id}/{invoice_id}`.
- This check reports before the V2 tenant-scoped foreign keys do. Those keys remain in place.

**3. Journal kind and key spaces** (`journal_transactions_business_kind`, BEFORE INSERT).
- INVOICE_ISSUED ⇔ key prefix `invoice-issued/`, and ALLOCATION ⇔ key prefix `allocation/`.
- PAYMENT_RECEIVED keys are already tied down by V4 for real receipts. Generic PAYMENT_RECEIVED
  journals outside that key space stay possible, which keeps the kind-agnostic V3 tests isolated.

**4. Business journals cannot be compensated** (`journal_no_business_compensation`). **Approved at review.**
- A business journal is one of:
  - an INVOICE_ISSUED or ALLOCATION journal
  - a real payment receipt: a journal in the `payment-received/` key space that V4 requires, or
    any journal a delivery links to
- A plain compensation of one would leave invoice and payment counters disagreeing with the
  ledger. Until a reversal workflow defines those effects, a compensation header that reverses a
  business journal is refused.
- `PostingService.compensate` and the V3 compensation rules are unchanged, for journals outside
  the business key spaces.

**5. Three database roles.**

| role | attributes | owns | used by |
|---|---|---|---|
| bootstrap administrator (`POSTGRES_USER`) | superuser | the database | `bootstrap.sql` only |
| `ledgerflow_migrator` | LOGIN, NOSUPERUSER, NOCREATEDB, NOCREATEROLE, NOBYPASSRLS | every schema object, `flyway_schema_history` included | Flyway (`spring.flyway.url/user/password`, its own connection) |
| `ledgerflow_runtime` | LOGIN, NOSUPERUSER, NOCREATEDB, NOCREATEROLE, NOREPLICATION, NOBYPASSRLS, NOINHERIT, member of nothing | nothing | the API datasource |

- **Runtime privileges** are exactly the list in `ledgerflow_apply_runtime_grants()` (V5):
  - SELECT and INSERT on the nine ledger tables
  - UPDATE only on the lifecycle columns:
    - invoices: `allocated_minor`, `status`, `version`
    - payments: `unapplied_minor`, `status`, `reconciliation_state`, `version`
    - payment_ingest: `status`, `payment_id`, `journal_id`, `result_code`
    - journal_transactions: `sealed_at`
  - Nothing else: no DELETE, TRUNCATE, REFERENCES, TRIGGER or MAINTAIN, and no access to
    migration history.
  - On the database: CONNECT only. On schema `public`: USAGE only.
  - It owns nothing, so it cannot use ALTER or DROP, or disable triggers. It may not set
    `session_replication_role`.
- **Every V2–V5 guard still applies** to the columns the runtime role may update.
- **Defence in depth.** Immutability is now enforced twice: the runtime role has no privilege,
  and the triggers still stop the owner. The tests show both.
- **Grants are applied by a function**, which first revokes everything on every relation from
  PUBLIC and from the runtime role. A later migration that adds a table replaces this function
  and calls it again. There are no default privileges.

**6. Bootstrap script** (`persistence/src/main/resources/db/bootstrap/bootstrap.sql`, psql, run by the administrator).
- Passwords are psql variables, so none are written in the repository. Without them, or when not
  run as a superuser, the script refuses with exit code 3.
- It is idempotent and repairing. Every run:
  - restates the role attributes
  - resets role settings
  - revokes every membership of either role, each as its own grantor, with CASCADE
  - revokes parameter grants
  - gives back the database if either role owns it
  - revokes everything on the database and on schema `public`, then grants only
    CONNECT/TEMPORARY (migrator) and CONNECT (runtime), plus USAGE/CREATE (migrator) and USAGE
    (runtime) on `public`
  - revokes default privileges toward the runtime role
  - hands objects owned by the administrator or the runtime role to the migrator (an ownership
    change only; nothing is dropped)
  - re-applies `ledgerflow_apply_runtime_grants()` once V5 exists
- Runs:
  - **fresh volume:** `infra/db/initdb/10-ledgerflow-bootstrap.sh`, run once by the postgres
    entrypoint
  - **existing volume:** `infra/db/bootstrap-existing-volume.sh`, run by hand after review
- **V5 refuses to migrate** until the runtime role exists and is restricted, and it refuses to
  run as the runtime role.

**7. Upgrade safeguards.** V5 refuses to upgrade, and leaves the schema, privileges and data at
V4, if any of these exist:
- invoices without their exact issuance journal
- allocations without exact matching or without their exact journal
- orphaned or incorrect business journals
- compensations of business journals

The reset decision belongs to the operator.

## Consequences
- Enforcement moves from the audit (detection) to the database (prevention). The audit remains
  as an independent second line. Its defect tests now stage defects as the table owner, with only
  the V5 triggers disabled, after proving that the runtime role's attempt is rolled back.
- Raw-SQL test fixtures must write the record and its journal together (`RawLedger`). Generic
  journal mechanics use PAYMENT_RECEIVED outside the business key spaces.
- Each invoice, allocation and business-journal insert costs a few index lookups at commit.
  This has not been measured; the 1H benchmark will.
- The live local volume was bootstrapped and migrated to V5 after approval, with a backup taken
  first (progress log, 1E.0).
- Spring's `DataSourceTransactionManager` reports commit-time failures as
  `TransactionSystemException`. Tests assert the SQLState and constraint fields of the
  PostgreSQL error, not message text.
