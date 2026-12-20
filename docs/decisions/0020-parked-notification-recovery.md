# ADR-0020: Durable, bounded recovery of parked notifications

Date: 2026-12-20 · Status: accepted (Stage 2E.1, with the review corrections below)

## Context
Stage 2E.0 (ADR-0019) parks a verified notification once it has used its business budget: the record is acknowledged
so its partition moves on, and its evidence stays in three immutable V9 tables. Parking is not reconciliation. Before
2E.1 a parked notification was never retried. The periodic sweeper (ADR-0016) recovers the *payment* from `payments`,
but nothing ever completed the *notification*: no processed-event marker was written for it, and no one could ask for
it to be tried again after a cause was fixed.

2E.1 adds a recovery worker that retries parked notifications from the bytes PostgreSQL already holds, with bounded
budgets, leases that survive crashes, and an explicit manual-review end state with a local operator redrive.

## Decision

### 1. V10: separate state and history; V1 to V9 unchanged
V10 is append-only. It does not alter V1 to V9 tables, triggers or rows, and V9 evidence is never updated or deleted.
It adds two tables:

- `consumer_recovery_state`: one row per parked notification (`failed_record_id` references
  `consumer_parked_notifications`). Columns: group, status (`SCHEDULED`, `LEASED`, `RECOVERED`, `MANUAL_REVIEW`),
  budget round, business/infrastructure/total attempt counters, `next_attempt_at`, the lease (token, owner, expiry),
  the completion (`PROCESSED` or `ALREADY_COMPLETE`) and its time, the last event with its category, SQLSTATE,
  fixed-template detail and actor, and a version. Row-shape CHECKs require a lease exactly when `LEASED`, and a
  completion exactly when `RECOVERED`.
- `consumer_recovery_events`: the append-only history. Every state change writes one row with `seq` = the new
  version: the event, the from and to status, counters, category, detail, actor, lease and schedule.

**The database enforces the state machine** (trigger `consumer_recovery_state_transition`, SQLSTATE 23514):
- **Insert:** must name a parked notification of the same group. It starts as `SCHEDULED` / `ENROLLED`, version 1,
  zero counters, with times set to the database's `now()`.
- **Update:** identity, group and creation time are immutable. `RECOVERED` is final. The version grows by exactly one
  and `updated_at = now()`.
- **Per event:**
  - `CLAIMED` only from a due `SCHEDULED` row or an *expired* `LEASED` row, with a new token and a lease of at most 1 h;
  - `ATTEMPT_FAILED` adds exactly one to the infrastructure counter *or* the business counter;
  - `RELEASED` counts nothing;
  - `EXHAUSTED` needs a business category;
  - `REJECTED` needs the `REJECTED` category;
  - `RECOVERED` needs a processed-event marker in `consumer_processed_events` for (group, the parked row's
    `verified_event_id`);
  - `REDRIVE_REQUESTED` is allowed only from `MANUAL_REVIEW`, by an `operator:` actor. It opens a new round with zero
    counters, due now.

An AFTER trigger writes the history row in the same statement. A BEFORE trigger on the history table refuses any row
that does not match the current state version. Neither table can be deleted or truncated (`ledger_reject_mutation`);
history rows are immutable. V10 adds 7 triggers, so LedgerBench now expects 54.

**Enrolment is done by the worker, not by a trigger on the V9 tables.** V9 stays untouched, and notifications parked
before V10 existed are enrolled too, in bounded batches (`INSERT ... SELECT ... ON CONFLICT DO NOTHING`). The upgrade
itself invents no recovery state.

### 2. Claims, leases and fencing
A claim is a single statement:
- a CTE selects a due row with `FOR UPDATE SKIP LOCKED`, ordered by `next_attempt_at` (an expired lease by its expiry);
- the update gives it a new `gen_random_uuid()` token and the expiry `now() + lease`, both taken from the database
  clock.

**A pass claims one recovery at a time, just before processing it**, up to `CLAIM_BATCH` per pass. No lease waits in
a queue behind slower work. Batch claims would let a lease expire before its holder even reached the item; another
worker could then take it over, and the first worker would still start processing it. Just before processing starts,
the worker also checks against the database clock that its token is still the current, unexpired lease. If the lease
expired or was replaced in that short window, the item is not attempted (`LEASE_LOST`). A stop requested between the
claim and the processing gives the claim back unattempted (`RELEASED`).

**What this does not prevent:** a lease that expires *during* processing can lead to overlapping attempts. A slow
redrive outlives its lease, another worker claims the item and redrives it too. This is safe: both run the same
financial operation, which the Stage 1 keys and locks apply exactly once, and the processed-event marker is written
once. The slower worker's result write is then fenced out by its token. Overlap costs work, never money. Set
`LEASE_MS` well above the slowest expected redrive.

An expired lease can be claimed again (its history says whose lease expired). Every result write (`complete`, `fail`,
`exhaust`, `reject`, `release`) is a conditional update `WHERE status = 'LEASED' AND lease_token = :token` and reports
whether it applied. A stale worker whose lease was taken over changes nothing (outcome `LEASE_LOST`). As with the
outbox (ADR-0014), the token is fencing, not authorization: the runtime role could write any token, but the worker
never writes one it did not get from its own claim.

### 3. No transaction held while processing; financial logic reused
A pass works in this order:
1. enrol;
2. claim (short transaction, committed);
3. process each claim with no transaction open (`redrive` checks that none is active);
4. record the outcome (short transaction).

Recovery calls the existing `NotificationProcessor` through a new `redrive(Parked)` entry. It rebuilds the delivery
from the stored key and value bytes and runs **the same** checks and processing as a Kafka delivery:
- the topic, the event contract and its hash;
- the verified event id stored with the parked row;
- tenant, reference and record eligibility;
- the reconciliation services.

The redrive path differs in only two places:
- it does not take the "this record is already parked" short circuit, which is what makes recovery possible;
- a record that fails verification is *rejected* (`RedriveRejected`), never quarantined. It was already verified once,
  so a failure now means the stored bytes or rows changed, and the right answer is an operator, not a quarantine row
  under Kafka coordinates it did not arrive at.

Nothing is republished to Kafka, no offset is touched, and no parking evidence is deleted. Recovery creates no
operation of its own: its effect is the one the notification already described, made exactly once by the Stage 1 keys
and locks, and its marker by `consumer_processed_events` (ADR-0015).

### 4. When an item counts as recovered
`RECOVERED` is written only after one of these:
- the redrive returned `Completed`, so processing succeeded and its marker committed;
- the redrive returned `AlreadyComplete`: a valid marker already existed (the Kafka consumer or an earlier recovery
  got there first). The sweeper writes no marker, so a payment the sweeper reconciled first is completed by recovery
  as `Completed` with outcome `UNCHANGED`.

The database checks the marker. Parking, a failed verification or a failed quarantine write never lead to
`RECOVERED`. If the completion write itself fails or its outcome is unknown, the item is reported `UNCERTAIN` and the
lease is left to expire. The next claim finds the marker and records `ALREADY_COMPLETE`, with no second effect.

### 5. Budgets and backoff
The business budget is `BUSINESS_ATTEMPTS` per round (default 5, 1 to 100). Business categories are
`PROCESSING_FAILED`, `WAKE_INCOMPLETE` and `VERIFICATION_FAILED`, the last because the record was verified at parking,
so a verification that cannot complete now is not environmental.

| Failure | Counters | Effect |
|---|---|---|
| `INFRASTRUCTURE` | infrastructure and total, never the business budget | rescheduled with the same capped backoff, **without limit** |
| business | business and total | retried with backoff `min(RETRY_BASE × 2^(n−1), RETRY_MAX)`; the attempt that reaches the budget is recorded as `EXHAUSTED` → `MANUAL_REVIEW` |
| rejection (the record no longer verifies or is not found) | business and total (one attempt), without checking the budget | `REJECTED` → `MANUAL_REVIEW` at once |
| success (`Completed` or `AlreadyComplete`) | total | `RECOVERED` |

`MANUAL_REVIEW` is never claimed again until an operator asks for a redrive.

**No terminal state is guaranteed during an outage.** Infrastructure failures (database, privileges, locks, timeouts)
never use the budget, so a recovery keeps being retried at the capped backoff for as long as the environment is
broken. It stays `SCHEDULED` and is neither recovered nor sent to manual review. This is deliberate: an outage must not
push every parked notification into manual review. The infrastructure counter and the logs (`INFRASTRUCTURE_RETRY`)
show it. Resolution resumes when the environment is restored.

### 6. Operator command, local only
`RecoveryAdmin` is a CLI with three subcommands:
- `list` (group, status, limit ≤ 500);
- `show <id>`: the state, the parked summary, the V9 delivery attempts and the recovery history, never the record
  bytes;
- `redrive <id> --round N --operator NAME --reason TEXT`.

**The database URL must be well formed and name one loopback host.** The accepted shape is
`jdbc:postgresql://HOST[:PORT]/DATABASE[?PARAMS]`:
- `HOST` is exactly `127.0.0.1`, `localhost` or `[::1]`, in lower case;
- `PORT` is decimal, 1 to 65535, without leading zeros;
- `DATABASE` is a plain name (letters, digits, `_`, `-`);
- the only parameters are `sslmode` and `gssEncMode`, with their documented values, each at most once.

Everything else is refused (exit 3):
- user info, host lists, fragments, whitespace and percent-encoding;
- alternative spellings of a loopback host (`127.1`, `127.0.0.2`, `[0:0:0:0:0:0:0:1]`, `LOCALHOST`, `localhost.`,
  decimal or hex addresses);
- every other parameter, including host and port overrides (`PGHOST`, `host`, `PGPORT`), `service`,
  `targetServerType`, `socketFactory`, `options` and credentials.

The password is never printed. This guards against accidental misconfiguration, such as a variable left pointing at
another database. **It is not an authorization boundary:** the command holds the runtime role's credentials, and
`localhost` still resolves through the host's own resolver configuration.

**A redrive names the round it resolves.** `--round N` must be the round in which the recovery is in
`MANUAL_REVIEW`, as `show` or `list` reports it. The update is conditional on both the status and the round
(`WHERE status = 'MANUAL_REVIEW' AND budget_round = N`), so each round is redriven at most once:

| Situation | Outcome | Writes |
|---|---|---|
| in `MANUAL_REVIEW` in round N | `REQUESTED`: round N + 1, counters 0, due now | state + one history row |
| a later round exists (a repeat, a concurrent duplicate, or a delayed one arriving after round N + 1 has itself ended in `MANUAL_REVIEW`) | `STALE` | none |
| round N is the current one but still running | `NOT_IN_MANUAL_REVIEW` | none |
| recovered | `ALREADY_RECOVERED` (final) | none |
| no such recovery | `NOT_FOUND` | none |

Without the expected round, a delayed duplicate would have opened another round after the previous redrive had already
been used up. To redrive again intentionally, the operator names the current round. Earlier rounds keep their history,
and V9 is not touched. There is no public API and no UI.

### 7. Process, privileges and limits
`RecoveryWorkerMain` runs on its own, needs no Kafka, and refuses a database without V10. It uses:
- one thread and a Hikari pool of at most 2;
- the same server-side timeouts as the other workers;
- `application_name` `ledgerflow-recovery-worker-<name>` (the operator command uses `ledgerflow-recovery-admin`).

Shutdown is bounded like the sweeper's. A pass stops claiming once a stop is requested, and a claim not yet started is
released. A claim still blocked inside the database has its connections aborted, and its lease simply expires.

**Requested stop versus unexpected termination.** `close()` never interrupts the worker thread; it signals a stop
latch. So the thread ends normally only after a stop request. If it ends any other way, the worker records a failure
and is unhealthy, and `RecoveryWorkerMain` exits with status 2. That covers an `Error`, a bug, and an interrupt nobody
requested (`interrupted without a stop request`). Before the review correction, an unsolicited interrupt ended the
thread without a recorded failure, and the supervisor reported a normal exit (0).

The lease must outlast the shutdown wait (checked at startup). The runtime role gets `SELECT, INSERT` on both tables
and column-level `UPDATE` of the lifecycle columns of `consumer_recovery_state` only. It gets no table-level `UPDATE`,
no `DELETE`, `TRUNCATE`, `TRIGGER` or `REFERENCES`. Diagnostics are fixed templates with class names and SQLSTATEs,
passed through `LogSafety`.

## Consequences
- A parked notification ends in one of two states: `RECOVERED`, backed by a marker, or `MANUAL_REVIEW` with a reason.
  Business failures are bounded per round. Infrastructure failures are not, so during an outage a recovery can stay
  `SCHEDULED` indefinitely (section 5).
- Claiming one item at a time costs one claim statement and one lease check per item. Each pass is still bounded by
  `CLAIM_BATCH`.
- Recovery, the sweeper and the Kafka consumer may race freely. Each financial effect still happens once; the tests
  compare full financial snapshots and run both ledger audits.
- `TRUNCATE consumer_parked_notifications` by the owner now stops at the V10 foreign key before the immutability
  trigger. The 2E.0 test probes it with `CASCADE`, which the trigger still refuses.

## Limitations
- The operator command connects as the runtime role, because there is no separate operator role. The database still
  enforces the redrive rules (only from `MANUAL_REVIEW`, `operator:` actor, new round); the CLI's loopback check is a
  guard against mistakes, not a security boundary.
- Fencing is by token, not authorization (section 2). A lease that expires during processing can cause overlapping
  attempts; that is safe but wasted work (section 2).
- The worker enrols only for its configured group. Another group needs its own worker.
- No metrics endpoint: progress is in the logs and the tables.
- No benchmark was run for this stage.

## Review corrections (2026-12-20)
Stage 2E.1 was provisionally approved subject to four corrections and a documentation fix. All were made before
acceptance; V10 needed no change, so its pinned checksum is unchanged.

1. **Queued leases.** Batch claims became just-in-time single claims with a lease check before processing (section 2).
   Regression: `ParkedRecoveryIT.aSlowFirstNotificationNeverLetsAQueuedLeaseExpireUnderAnotherWorker`. Worker A
   claims the first of two items and is held past its lease. Worker B takes the expired first item and the second.
   A then reports `LEASE_LOST` without processing anything and never held the second item. With the lease check
   removed, the test fails.
2. **Redrive idempotency across rounds.** The redrive requires the expected round (section 6). Regression:
   `ParkedRecoveryIT.aRedriveAppliesAtMostOncePerRoundEvenWhenRepeatedRacedOrDelayed`. Round 1 is redriven, and round 2
   is exhausted. A delayed duplicate for round 1 is then `STALE` and leaves the state and history equal. An intentional
   redrive of round 2, raced by six operators, opens round 3 exactly once.
3. **Unexpected termination.** An unsolicited interrupt is a failure (section 7). Regression:
   `RecoveryWorkerIT.anUnsolicitedInterruptIsAnUnexpectedTerminationAndTheSupervisorExitsNonZero`: the supervisor
   returns 2. `aRequestedStopIsANormalExitForTheSupervisor` checks that a requested stop still returns 0. With the
   failure recording removed, the first test fails (0 instead of 2).
4. **Local operator safety.** A strict URL shape and a parameter allowlist (section 6), tested by
   `RecoverySettingsTest.theOperatorCommandIsLocalOnly` with accepted and refused forms.
5. **Documentation.** The retry table now shows that `REJECTED` counts one business and one total attempt. It also
   states that infrastructure retries have no limit, so no terminal state is guaranteed during an outage (section 5).

## Verification
- `ParkedRecoveryIT` (persistence, 18 tests): recovery from stored bytes with V9 evidence byte-identical, budgets,
  infrastructure that never uses the budget, rejection with no writes, concurrent claimers, expired leases and stale
  fencing, a crash after claim, a crash after the financial commit before completion, a failed completion write, races
  with the sweeper and the Kafka path, a slow item whose lease another worker takes over, and repeated, raced and
  delayed redrives. Each test compares financial snapshots and
  runs both audits.
- `RecoveryWorkerIT` (worker, 9 tests) runs the process component, its supervisor exit status and the operator
  command without Kafka.
- `RecoverySettingsTest` covers bounds, backoff, environment, argument validation and the URL checks.
- `MigrationUpgradeIT` covers V9 to V10.
- `RuntimeRoleIT` checks the exact grants. LedgerBench guards the privileges and triggers.
