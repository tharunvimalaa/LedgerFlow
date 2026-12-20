# ADR-0019: Durable failure tracking, bounded retries and parking of notifications

Date: 2026-12-20 · Status: accepted (Stage 2E.0, with the review corrections of section 6)

## Context
Through 2D.1, a reconciliation notification that kept failing was retried without end. Its partition backed off
(ADR-0018 section 3), but nothing at or behind that record was ever acknowledged, so the partition stopped moving for
good ("A record that never succeeds", reconciliation-worker runbook). The only counter was in memory:
- `notFoundAttempts` (ADR-0015 section 4) began again at 1 after every restart or rebalance;
- other failures had no budget at all.

Not every failure deserves the same answer. The worker must distinguish these cases:
- a record that breaks the contract;
- an environment that is down;
- a record that is not visible yet;
- a failure before the notification could be verified;
- a wake-up that could not finish;
- financial work that the database refused.

Before 2E.0 the worker could only quarantine (ADR-0015 section 4), which means the record is wrong. A refused business
operation is not a corrupt record: the record is genuine, and so is the payment it names.

2E.0 adds three things:
- durable evidence of every failed attempt whose evidence write succeeds;
- retry budgets counted in PostgreSQL;
- **parking**: once a verified notification has used its budget and its parking row has committed, it is acknowledged
  so the records behind it proceed.

Parking is not reconciliation:
- no processed-event marker is written;
- no financial row changes;
- the payment keeps its durable state (`PENDING_EVALUATION` or `AWAITING_INVOICE`).

The **periodic recovery sweeper** of Stage 2C.1 (ADR-0016, `RecoverySweeperMain`) already runs on a schedule and
reconciles such payments straight from PostgreSQL once the cause is gone. It reads `payments`, not the parking table,
and needs nothing from 2E.0. What is **not** built here, and reserved for Stage 2E.1, is anything that acts on the
parked notifications themselves:
- a scheduler that retries parked notifications;
- leases on parked work;
- operator redrive.

## Decisions

### 1. Kinds of failure

| Kind | Examples | Category | Outcome |
|---|---|---|---|
| Contract violation | unparsable bytes, wrong topic, a message that differs from its stored record, a forged digest, a record not eligible | none (no retry) | **quarantined** at once (ADR-0015, unchanged) |
| Environment | connection failure or timeout (SQLSTATE class 08, 53, 57, 58), serialisation or deadlock (40), lock timeout (55P03), missing privilege (42501), unknown database or schema (3D000, 3F000); Spring's transient, recoverable, resource-failure, query-timeout and transaction-system exceptions; `SQLTransientException`, `SQLRecoverableException` anywhere in the cause chain | `INFRASTRUCTURE` | recorded, **never parked, never acknowledged**; retried with backoff indefinitely |
| Record not visible | the payment or invoice the message names does not exist in its tenant (yet) | `RECORD_NOT_FOUND` | retried until `notFoundAttempts` durable attempts **of this category**, then **quarantined** `RECORD_NOT_FOUND` as before |
| Failure before verification | not environmental, and raised while reading or comparing the stored record, or while writing the quarantine of a forged or ineligible message | `VERIFICATION_FAILED` | recorded, **never parked, never taken as complete, never acknowledged**; retried with backoff indefinitely |
| Incomplete wake-up | an invoice notification (verified) that could not wake every waiting payment within its rounds, or one of them failed | `WAKE_INCOMPLETE` (or `INFRASTRUCTURE` when every failure was environmental) | retried until `wakeAttempts` (default 10), then **parked** |
| Business processing failed | after verification: an integrity or check violation, a trigger refusing the write, an invariant check, any other unexpected exception | `PROCESSING_FAILED` | retried until `processingAttempts` (default 5), then **parked** |

The classifier is `FailureCategory.of(failure, verified)` (persistence). It walks the whole cause chain and looks at
every SQLSTATE in it. Rules, in order:
- an environmental failure is `INFRASTRUCTURE`, whenever it happens;
- a not-visible record is `RECORD_NOT_FOUND`;
- any other failure **before verification** is `VERIFICATION_FAILED`;
- after verification, an unknown failure is `PROCESSING_FAILED`: it is never treated as corruption, and it is never
  retried for ever either.

"Verified" means that the record exists in the message's tenant, that the message matches it field by field, that it
is eligible, and that any quarantine of the message has been written. The processor sets the flag only after all of
that. A forged message's claimed event id is therefore never used for a business decision: not for parking, and not
for `AlreadyComplete`.

A `CollisionException` (a different record at already-recorded coordinates) is none of these. It is never counted
and never parked; it is rethrown, as in ADR-0017.

### 2. What is stored (V9, append-only)
Three tables, insert-only for the runtime role (`SELECT`, `INSERT`). Triggers make them immutable for everyone,
including the owner (`UPDATE`, `DELETE` and `TRUNCATE` all raise). The restricted grants and the triggers are two
independent layers. LedgerBench's environment guard probes that the runtime role holds no `UPDATE`, `DELETE`,
`TRUNCATE` or `TRIGGER` privilege on these tables.

**`consumer_failed_records`**: one row per failed record. It holds:
- the exact identity: consumer group, topic, **topic id (incarnation)**, partition and offset;
- the raw `record_key` and `record_value` bytes (bounded as in V7);
- the identity the message **claims**: event id, tenant, event type, record id. These four are all null or all set
  (`consumer_failed_records_claim_complete`), and they are recorded only once the message parses. They are a claim,
  not a verified fact;
- `first_failed_at`, in database time.

These coordinates are unique (`consumer_failed_records_coordinates_key`). A record delivered at coordinates that
already have a failure history is compared **byte for byte**, with null and empty treated as different, **before
anything else is done** (section 3). A difference is a collision: the worker fails closed (not acknowledged), and the
stored row is unchanged.

**`consumer_retry_attempts`**: one row per failed attempt whose evidence write succeeded. It holds:
- `attempt_no`: 1, 2, 3 …, contiguous per record. A trigger refuses gaps and repeats
  (`consumer_retry_attempts_contiguous`), and concurrent writers retry the number;
- `category`;
- `sql_state`, if any;
- `detail`: a fixed template, `<CATEGORY>: <ExceptionSimpleName>[, sqlState xxxxx]` or the processor's own message.
  It never contains an exception text, so no record content leaks into it; it is printable ASCII, at most 500
  characters;
- `delivery_attempt`: the in-memory count of the delivering consumer, kept for diagnosis only. It is never used for a
  decision;
- `failed_at`, in database time.

**`consumer_parked_notifications`**: at most one row per failed record. It holds the category, the number of
attempts, the verified event id and a detail. The trigger `consumer_parked_notifications_matches_attempts` refuses the
row unless all of the following hold:
- `attempts` equals the stored attempt count;
- the category is the **last** attempt's, and is `WAKE_INCOMPLETE` or `PROCESSING_FAILED`. Infrastructure and
  unverified failures are never parked;
- there is **no processed-event marker** for the event in the group at that moment;
- `verified_event_id` is **present**, equals the claimed id and `ledger_event_id(type, tenant, record)`, and the record
  exists in that tenant;
- `parked_at` is the database's time.

The marker check makes sure a notification that is already complete is never parked. It does **not** stop a
concurrent or later genuine copy of the same notification from completing afterwards: parking blocks nothing,
reserves nothing and changes no financial row. If that happens, the parked row stays as the record of what happened
to that one delivery, beside the marker the other copy wrote. The tests show this cannot create a second financial
effect.

V9 also replaces `ledgerflow_apply_runtime_grants()` with V7's list plus the three tables, and applies it. V1 to V8
are unchanged (their checksums are pinned in `MigrationIT`).

### 3. Processing and state transitions
For one delivery at coordinates C (group, topic, topic id, partition, offset):

```
delivered ──► failure evidence at C?  (one indexed lookup: failed record LEFT JOIN parking)
                 │ yes, other bytes   ──► collision: NOT acknowledged (whether the record would succeed, fail or be
                 │                        quarantined; nothing parsed, processed or written)
                 │ yes, parked        ──► Parked(newly=false): acknowledged, nothing written
                 │ yes, not parked, or no evidence
                 ▼
               topic expected? parse ── fails ──► quarantine (unchanged)
                 ▼
               verify (record exists in tenant, matches, eligible; else quarantine) ─► verified
                 ▼
               marker exists? ──yes──► AlreadyComplete: acknowledged
                 ▼
               process ── ok ──► Completed (marker + financial effect, one transaction): acknowledged
                 │ failure (category K, from the failure and whether verification had completed)
                 ▼
  [tx 1] failed-record row (once, byte-compared)   [tx 2] attempt n+1 (contiguous)
                 │ either write fails ──► original failure thrown: NOT acknowledged
                 ▼
               K = INFRASTRUCTURE or VERIFICATION_FAILED ──► thrown: NOT acknowledged (retry, backoff)
               K = RECORD_NOT_FOUND, stored attempts in K < budget ──► thrown: NOT acknowledged
               K = RECORD_NOT_FOUND, budget reached ──► quarantined RECORD_NOT_FOUND: acknowledged after its commit
               K parkable (verified), attempts in K < budget ──► thrown: NOT acknowledged
               K parkable (verified), budget reached:
                    marker exists now? ──yes──► AlreadyComplete: acknowledged (never parked)
                    [tx 3] park row ── fails ──► original failure thrown: NOT acknowledged
                                    └─ commits (or was already there) ──► Parked: acknowledged
```

Points that matter:
- **Evidence is checked first.** A different record at coordinates with a failure history is refused before
  parsing, processing or quarantine. Without this, a valid replacement could succeed, or malformed bytes could be
  quarantined, at coordinates whose stored bytes say otherwise. The check is the same single lookup that recognises a
  parked redelivery.
- **Acknowledgment follows the commit.** `Parked` is returned only after the park insert has committed, or when the
  park row is read back as already present. Every exception, including a failed or uncertain park
  (`TransactionSystemException`, a lost connection), means the worker does not acknowledge. The next delivery repeats
  the decision from durable state.
- **Budgets are durable and per category.** The count is the number of stored attempts **in that category** for
  those coordinates, `RECORD_NOT_FOUND` included. It is never the in-memory delivery attempt: that counts every
  failure of the offset, infrastructure failures included, and starts again at 1 after a restart. So a restart, a
  rebalance or another member continues the count, and neither infrastructure retries nor an inflated in-memory count
  can use up a budget. An attempt is counted only if its evidence write succeeded. If the write fails, no budget is
  checked: the failure is thrown and nothing is acknowledged.
- **Idempotent redelivery.** A parked notification delivered again with identical bytes is recognised before any
  work. It returns `Parked(newly=false)`, writes nothing and is acknowledged. A notification that completed meanwhile
  (for example, its first failure was a lost commit acknowledgment) is found complete through its **verified** event
  id and is never parked; the database also refuses to park it.
- **Concurrent copies** (two members during a rebalance) number their attempts contiguously. At most one park row is
  written: `ON CONFLICT DO NOTHING` plus read-back, and exactly one caller sees `newlyParked`.
- **No blocking on the poll thread.** All of this runs inside `NotificationProcessor` on the scheduler's database
  threads (ADR-0018). The poll thread only applies the result. Like a `Quarantined` result, a `Parked` result is
  acknowledged without its work, so it **requests the topic-identity recheck** (ADR-0017) before the partition's
  offset is committed past it. Every other 2D.0 and 2D.1 rule applies unchanged: identity stamp, pending commit,
  ownership epoch, halt. The recheck detects a recreation it can see; online topic recreation is still not supported
  (reconciliation-worker runbook, "Recreating a topic").

### 4. Financial safety
- Parking writes no marker and touches no financial table. `financialSnapshot` is unchanged across retries and
  parking (`ConsumerRetryParkingIT`).
- The failed attempt's own transaction rolled back. Its evidence is written in separate transactions **after** it,
  when those writes succeed. A wake-up keeps whatever earlier rounds committed: each payment is its own transaction,
  as in 2C.
- The payment of a parked notification keeps its durable state. The recovery sweep (ADR-0016) reconciles it. It reads
  `payments`, not Kafka or the parking table, and runs either periodically as the 2C.1 sweeper or explicitly through
  `ReconciliationService.sweep`. In the tests the sweep reconciles a parked payment once the injected cause is
  removed, and still writes no marker. A later genuine copy at other coordinates then completes as `UNCHANGED`, with
  no second allocation.
- One financial effect per operation stays enforced by the existing unique keys and the marker in the same
  transaction. Nothing in 2E.0 relaxes them. Both ledger audits run after every 2E.0 integration test.

### 5. Settings
| Environment variable | Default | Range |
|---|---|---|
| `LEDGERFLOW_RECON_NOT_FOUND_ATTEMPTS` (existing) | 5 | 1 to 100 |
| `LEDGERFLOW_RECON_WAKE_ATTEMPTS` | 10 | 1 to 100 |
| `LEDGERFLOW_RECON_PROCESSING_ATTEMPTS` | 5 | 1 to 100 |

The worker refuses to start on a database without the three V9 tables.

### 6. Review corrections
These were made after the first review, before V9 was approved or applied anywhere; V9 was corrected and re-pinned.
1. **Failed-coordinate collisions.** Before the correction, only parked coordinates were compared before
   processing. Coordinates that had failed but were not yet parked were compared only when another failure was
   recorded, so a different, valid message could succeed there. Now the evidence lookup compares any failure history
   first (section 3).
2. **Durable budgets only.** `RECORD_NOT_FOUND` used `max(in-memory attempt, durable count)`. It now uses the durable
   count of its own category only. Two older tests had reached the budget through a large in-memory attempt; they now
   deliver three times, with their assertions unchanged.
3. **Verification and quarantine failures.** A failure while verifying, or while writing a quarantine, could become a
   parkable `PROCESSING_FAILED`. Once its budget was reached, a forged message naming an already-processed event
   could then be answered `AlreadyComplete` on its unverified event id, and so be acknowledged. Such a failure is now
   `VERIFICATION_FAILED`: never parked, never `AlreadyComplete`. The parking path requires verification, both in code
   and in V9 (`verified_event_id` required).
4. **Topic identity.** A `Parked` result now requests the same identity recheck as a `Quarantined` one.
5. **Privilege guards.** The LedgerBench guard's forbidden-privilege probe now covers the three V9 tables. It is
   generated from a checked list, with tests for refusal and coverage.
6. **Documentation**: the scheduled recovery sweeper exists since 2C.1; evidence is recorded only when its write
   succeeds; the marker check at parking time does not block later completion.

## Consequences and limitations
- **Infrastructure and unverified failures block a partition indefinitely.** This is deliberate. Parking during an
  outage would park everything, and parking an unverified claim would act on what a forger wrote. The partition
  waits; it is never acknowledged. Each such attempt adds one `consumer_retry_attempts` row when the database accepts
  the evidence write (for example, a missing privilege on one table), at most one row per backoff period (30 s at
  most) per blocked partition. After 100000 attempts the number check refuses the row; the original failure is still
  thrown and nothing is acknowledged.
- **Classification is by exception type, SQLSTATE and verification.** After verification, a refused write whose
  SQLSTATE is not environmental (a check, unique or trigger violation, P0001) is `PROCESSING_FAILED`, even if a human
  would call it a configuration problem. It is parked after its budget, and the payment remains recoverable by the
  sweep.
- **Parking is per coordinates.** The same event at other coordinates (re-published by the relay, or another topic
  incarnation) is another delivery with its own count and may complete normally. A recreated topic gets new rows for
  the same offsets (V8 rules), not a collision.
- **Parked notifications are not retried.** Their payments are recovered by the periodic 2C.1 sweeper, or by an
  explicit sweep, once the cause is gone. Retrying, leasing or redriving the parked notifications themselves is Stage
  2E.1. A parked invoice notification's remaining `AWAITING_INVOICE` payments are woken the same way (the sweeper
  wakes `AWAITING_INVOICE` payments whose invoice exists).
- **Budgets count attempts, not time.** With the default backoff (200 ms, doubling), the default processing budget
  of 5 parks after about 3 s of backoff (0.2 + 0.4 + 0.8 + 1.6 s), plus the attempts themselves. The budget does not
  wait for an outside fix.
- **Cost.** Every delivery makes one indexed lookup (failed records by their unique coordinates, joined with parking
  by primary key) before parsing, and every failure makes two to three short transactions. This has not been measured
  (no benchmark in this stage).
- The in-memory not-found limit of ADR-0015 "Consequences and limits" ("a restart begins again at attempt 1") is
  superseded.

## Verification (2E.0)
- `FailureCategoryTest`: the classification table (verified and unverified), parkability and budgets.
- `ConsumerSchedulingTest`: a `Parked` result is acknowledged and later records proceed.
- `ReconciliationConsumerTest`: a `Parked` result re-verifies the topic incarnation, and nothing at or past it is
  committed under an incarnation that has changed.
- `ConsumerRetryParkingIT` (PostgreSQL), for each case:
  - parking after the durable budget across restarts (a new processor each attempt, delivery attempt always 1);
  - redelivery recognised with nothing written;
  - recovery by the sweep, with no marker and no second effect;
  - a notification that completed is never parked;
  - infrastructure recorded and never parked;
  - evidence writes or the parking write failing throw the original failure, and the redelivery parks;
  - not-found counted durably, then quarantined; infrastructure attempts and an inflated in-memory count do not use
    up its budget;
  - a wake-up parked with its progress kept and finished by the sweep;
  - collisions on parked and on failed-but-unparked coordinates, for a valid replacement that would succeed and for
    malformed, null and empty bytes, with nothing processed or quarantined, and incarnations kept apart;
  - a forged notification naming an already-processed event whose quarantine write fails: `VERIFICATION_FAILED`,
    never `AlreadyComplete` or parked, not acknowledged, then quarantined once the write succeeds;
  - concurrent copies contiguous and parked once;
  - every V9 guard, the required verified identity included;
  - both audits.
- `ParkingIT` (PostgreSQL and Kafka; a test-only trigger makes PostgreSQL refuse one payment's update), for each case:
  - parked, and the records behind it on the same partition reconciled and committed past;
  - redelivery after a rewind adding nothing;
  - the count surviving a worker restart and a rebalance;
  - a failing parking write blocking the partition until it succeeds;
  - a V8 database refused;
  - one effect per payment, and both audits.
- `MigrationUpgradeIT`: V8 to V9 changes no existing row and invents no history. `MigrationIT` pins V9.
- Each review correction was reverted once, and its regression test failed:
  - evidence compared only for parked records: the replacement-collision test failed;
  - `max` restored: the durable not-found test and the `ConsumerProcessingIT` not-found test failed;
  - verification ignored: the forged-notification test failed;
  - identity recheck removed: the `ReconciliationConsumerTest` parked-identity test failed.
- LedgerBench: V9 forbidden privileges refused, every append-only consumer table probed, the probe generated only from
  its checked list. The generated probe was also run once against a throwaway PostgreSQL 18.7 container with V1 to V9
  applied: it reported nothing, then reported all three privileges after they were granted. The container was
  removed afterwards.
