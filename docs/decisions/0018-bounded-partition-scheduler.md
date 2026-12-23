# ADR-0018: Bounded partition scheduler: polling separated from database work

Date: 2026-12-20 · Status: accepted (Stage 2D.1, with the review corrections of section 3a and section 4)

## Context
Through 2D.0 each reconciliation consumer thread did everything itself: poll, process every record of the batch in
the database, commit, and on a failure back off by **pausing the whole thread** (ADR-0015 section 5, ADR-0017
"Consequences"). Three problems followed, recorded as 2D requirements in ADR-0015 section 7:
- a slow transaction, a lock wait or a long invoice wake-up (up to `maxWakeRounds × wakeBatch` payment transactions)
  ran on the polling thread. If it outlasted `max.poll.interval.ms` (300 s) the group dropped the member, its
  partitions were lost and everything uncommitted was redelivered;
- one failing record delayed every other partition of its thread by the backoff;
- the thread processed its partitions one after another, so one slow partition held back all the others.

2D.1 separates polling from database work. It keeps every 2D.0 offset safeguard (topic identity, start, halt, gaps,
pending commits) and every database guarantee (markers, quarantine, unique keys). It adds no migration (V1 to V8
unchanged), does not change the API, does not park records that keep failing (2E), and makes no performance claim.

## Decisions

### 1. Threads: the poll thread owns the consumer; database work runs on a bounded executor
- The **poll thread** is the only thread that calls the `KafkaConsumer`. It fetches, buffers, dispatches, applies
  completions, commits, pauses and resumes, and handles rebalances. It never touches the database. The one call made
  from other threads is `wakeup()`, which Kafka documents as thread-safe.
- Each consumer has its own **executor** of `processingThreads` platform threads (`<consumer>-db-<n>`, default 4,
  1 to 16). Its queue has the same capacity and can never fill, because the poll thread never has more than
  `processingThreads` tasks outstanding (the `AbortPolicy` would only signal a bug). A task runs the unchanged
  `NotificationProcessor`, which holds at most one pooled connection at a time.
- The pool has `concurrency × processingThreads` connections (it was `concurrency + 1`). Poll threads use none.
- A completion (result, failure, or a JVM `Error`) goes on a queue. The task then wakes the poll thread with
  `wakeup()`, but only while the poll thread is blocked in `poll`. It is woken through a `volatile` flag set before the
  poll and cleared after it. The flag and the queue are checked in Dekker order (set the flag, then look at the queue;
  add to the queue, then look at the flag), so no completion is missed. A wake-up can still land just after a poll
  returned. Every blocking request of the poll thread treats a `WakeupException` as such a stray wake-up and retries
  within the same deadline. During rebalance callbacks the flag is cleared, because the callbacks make blocking
  requests; when a callback returns, the poll is woken if a completion arrived meanwhile.
- An `Error` in a task is not swallowed. The poll thread rethrows it, the loop ends as a crash, and the worker becomes
  unhealthy (ADR-0015 section 6.3), as before.

### 2. Scheduling: one record in flight per partition, in order
- Fetched records are appended to the ownership's buffer (`PartitionProgress`, ADR-0017's state per ownership).
  Records arrive in offset order. A record below what the ownership started from, handled or already fetched is an
  offset regression: the buffer is dropped, the consumer seeks to the record, and the identity is verified first
  (ADR-0017 section 7). The consumer's own seeks reset the expectation and are never mistaken for a regression.
- **At most one record in flight per partition, across ownership periods.** The poll thread keeps the running task of
  each partition, whichever ownership dispatched it. A new owner (the same consumer, reassigned) dispatches nothing
  for that partition until the old task has finished. Within an ownership, records are dispatched strictly in
  offset order.
- Dispatch is round-robin: a partition that has just dispatched moves to the back of the rotation, so a busy
  partition cannot monopolise the threads.
- **Per-partition backoff.** A failed record returns to the head of its buffer and waits `min(base × 2^(n-1), max)`
  (its own consecutive failures). Nothing after it is dispatched; other partitions carry on. An identity that cannot
  be established backs off the same way.
- A pending identity check (after a quarantine or a quarantine collision) is made before the partition's next
  dispatch. 2D.0 made it only before the next commit.

### 3. Bounds and backpressure
| Bound | Value | Enforced by |
|---|---|---|
| tasks per consumer | `processingThreads` (default 4) | dispatch stops when that many are outstanding |
| connections | `concurrency × processingThreads` | HikariCP maximum pool size |
| records the application retains per consumer (buffered + in flight) | `maxBufferedRecords` (default 500, at least `maxPollRecords`) | before each poll, if `held + maxPollRecords > maxBufferedRecords`, every partition is paused; the same check when partitions are assigned (section 3a); a last-resort guard on buffering |
| records buffered per partition | about one poll ahead: paused at `maxPollRecords`, so at most `2 × maxPollRecords − 1` | per-partition pause |
| records per poll | `maxPollRecords` (1 to 500) | Kafka `max.poll.records` |
| completions queued | at most `processingThreads` | one completion per task |

A partition is **paused** while it is halted, backing off, awaiting the identity check of a regression, or holding
`maxPollRecords` records, and every partition is paused while the consumer is at its memory bound. Partitions are
resumed as soon as none of this holds. The consumer **keeps polling with every partition paused**, so it stays in the
group (heartbeats and `max.poll.interval.ms`). The poll timeout is `pollTimeout`, shortened to the next backoff or
time a pending commit becomes eligible (section 4), and zero only when completions are already waiting. The loop never
spins.

**What `maxBufferedRecords` bounds.** It is a count of records the application itself retains: those in the
ownerships' buffers plus those in flight (abandoned tasks of ended ownerships included until they finish). It is
not a bound on JVM heap and not on record size (a record's key and value are as large as the producer made them). It
does not cover the Kafka client's own fetch buffers, which are bounded separately by the client's
`fetch.max.bytes`, `max.partition.fetch.bytes` and the number of partitions it fetches (Kafka defaults; 2D.1 does
not tune them), nor the completion queue (at most `processingThreads` entries), the executor queue, the JDBC driver,
or HikariCP. Memory use as such was not measured.

### 3a. Capacity across rebalances (review correction)
The capacity check runs before `poll`, but rebalance callbacks run **inside** `poll`, and the client fetches for
newly assigned partitions in that same poll. Those partitions start unpaused. With the eager protocol (the
configured `RangeAssignor`) the revoked ownerships' buffers are dropped first, but abandoned in-flight tasks still
count. With an incremental assignment, retained partitions keep their buffers. Either way, the pre-poll check did
not know the new partitions, so the poll could return up to `maxPollRecords` more than the bound allows.
- `onPartitionsAssigned` now re-applies every pause rule (`adjustPauses`) after establishing the new ownerships, so
  a new partition is paused before the client can fetch for it whenever the consumer is at its bound (or the
  partition is halted or backing off).
- **Last-resort guard.** While buffering a fetch, a record is kept only while the records held are below
  `maxBufferedRecords`. The rest of that partition's fetch is not kept: the consumer seeks back to the first refused
  record and pauses the partition, so the records are fetched again once there is room. Nothing refused is
  acknowledged: the watermark cannot pass it, because it was never handled and the position is back at it. Nothing
  is lost either: the refetched record is above everything kept, so it is not mistaken for a regression. Each refused
  record is counted (`refetched`, with a WARN). With the pauses working it stays at zero; it exists for client
  behaviour the pauses do not cover.

### 4. Offsets: the 2D.0 rules, with buffered and in-flight work
- **Watermark.** It moves when an in-flight record's completion is applied (`offset + 1`; gaps between consecutive
  records are covered). It also moves over gaps to the consumer's position, but **only when nothing is buffered or in
  flight** for the ownership: then every record fetched below the position has been handled. When a record arrives
  for an idle ownership, the offsets between the watermark and that record are gaps (a fetch returns consecutive
  records). The watermark is also capped, as defence in depth inside `PartitionProgress`, at a failed record (2D.0),
  at the record in flight and at the first buffered record (2D.1). It can therefore never pass buffered, in-flight or
  failed work.
- **Epochs.** Every task carries its ownership's epoch. A completion is applied only if its partition is still owned
  by that same `PartitionProgress` (same epoch) and has exactly that record in flight. Otherwise it is **stale**: it is
  counted (`staleCompletions`) and discarded, and it never moves an offset. A completion from a revoked or lost
  ownership therefore cannot advance a later ownership's offsets, even on the same consumer.
- **Commits stay synchronous** (`commitSync`, bounded). Per loop iteration, every partition is committed in one
  call if it has an offset pending, its retry time has come, and it is either *quiescent* (nothing in flight, and
  nothing buffered or a backoff running) or has had an offset pending for `COMMIT_INTERVAL` (1 s). That is one commit
  per batch rather than one per record. A record that keeps failing never holds back the prefix before it, and
  under constant load the handled prefix is committed at least every second. Failed commits stay pending and are
  retried after their backoff, also without new records. Commit metadata, the topic-id stamp and the halt stamp are
  unchanged.
- **Poll timeout and commits (review correction).** The poll timeout is shortened to the time a pending commit
  becomes eligible by time alone: the retry time, and, unless the partition is quiescent, the end of
  `COMMIT_INTERVAL`. Before the correction it was shortened to the retry deadline only. Once that deadline had
  passed while the commit was not eligible (a record in flight before `COMMIT_INTERVAL`, or an identity check that
  cannot run while busy), the timeout became zero on every iteration: a busy loop until the commit became eligible,
  which for a stuck identity check could last indefinitely. Now:
  - only deadlines still in the future shorten the timeout;
  - a commit that only an event can unblock (a completion, which wakes the poll, or an identity check, which the
    commit step retries after every poll) adds no deadline;
  - a deadline that has already passed was evaluated by the commit step just before, which runs again after the
    poll.

  A failed commit is still retried without new records, at the latest one `pollTimeout` after it falls due. No measurement justified asynchronous commits, so
  there are none.
- Late financial commits are harmless. A record abandoned by an ownership (section 5) may still commit its database
  work after the partition has moved. The next owner redelivers it and finds its marker, its quarantine row, or
  `UNCHANGED` (ADR-0015 section 4, ADR-0016). None of this relies on Kafka or on the scheduler.

### 5. Ownership changes and stop
- **Revocation** (still the owner inside the callback): wait up to `requestTimeout` for in-flight records of the
  revoked partitions, applying their completions. Then make one bounded commit of the handled prefixes, then discard
  the ownerships, buffers included. Records still in flight are **abandoned** (`abandoned`, a WARN naming the
  offset). Their completions will be stale.
- **Loss**: no wait, no commit, discard. Anything still in flight is abandoned.
- **Stop** (`stop()`, then the worker's `close()`): no new dispatch. Buffered records are dropped without
  acknowledgment. The consumer waits up to `shutdownTimeout` for records in flight, commits only handled prefixes
  once, and closes the client, bounded by `requestTimeout`; its revocation callback commits nothing new and does not
  wait again. It then shuts its executor down and waits for its threads. The worker waits
  `stopBound = shutdownTimeout + 3 × requestTimeout` for every consumer thread **and** every executor. If a task is
  still blocked in the database by then, it aborts the pool's connections: the transaction rolls back, nothing of it
  was acknowledged, and the record is redelivered. The worker then waits once more and **throws** if any consumer or
  executor thread is still alive. It never reports a clean stop with threads running (`isTerminated()`).

### 5a. Topic identity, start and halt (ADR-0017), unchanged
Establishment on assignment, the stamp rules, re-verification after a quarantine, a collision or a regression, the
halt and its stamp all work as in 2D.0. Re-verification and establishment never run while a record of that partition
is in flight: they may replace the ownership. Halted partitions stay paused and drop their buffer.

### 6. Every poll-thread request is bounded, so polling never starves
Database work is gone from the poll thread. What remains between two polls is bounded:
- each blocking consumer request (`commitSync`, `committed`, `beginningOffsets`, `endOffsets`) and each topic-id
  lookup by `requestTimeout` (default 5 s, 100 ms to 20 s), with stray-wake-up retries inside the same deadline;
- metadata work (topic-id lookups, one per topic per iteration, memoised; offset reads for establishment and
  re-verification) by a **per-iteration budget** of `2 × requestTimeout`. When it is spent, the remaining work is
  deferred to the next iteration (`DEFERRED`: records are sought back, no failure counted);
- the revocation wait by `requestTimeout`.

`ConsumerSettings.longestPollGap() = pollTimeout + 6 × requestTimeout` (35.5 s by default). The settings refuse any
combination above half of `max.poll.interval.ms` (150 s), and the largest allowed values give 125 s.
`consumerConfig` refuses a `max.poll.interval.ms` other than the 300 s the bound was checked against. The long
invoice wake-up of ADR-0015 section 7 now runs on an executor thread. Its own bounds (`wakeBatch`, `maxWakeRounds`,
statement and lock timeouts) are unchanged. It no longer competes with the poll interval.

### 7. Configuration
New: `LEDGERFLOW_RECON_PROCESSING_THREADS` (4), `LEDGERFLOW_RECON_MAX_BUFFERED_RECORDS` (500),
`LEDGERFLOW_RECON_REQUEST_TIMEOUT_MS` (5000). `requestTimeout` replaces `shutdownTimeout` as the bound of commits and
topic-id lookups. The 2C.0 eight-argument `ConsumerSettings` constructor remains and fills in the defaults, with
`requestTimeout` capped at its shutdown timeout. New counters: `dispatched`, `staleCompletions`, `abandoned`,
`pausedPolls`, `refetched` (section 3a), and the high-water marks `maxBuffered` and `maxInFlight`.

## Verification (disposable Testcontainers PostgreSQL 18.7 and Kafka 4.4.0; no live database)
- `ConsumerSchedulingTest` (unit, 12, `MockConsumer` with a durable log whose poll honours positions, pauses,
  `max.poll.records` and rotation, and optionally its timeout; handler gates are latches the test opens,
  uninterruptible like a JDBC socket read):
  - a blocked partition does not stop another, which commits in full while the poll count keeps rising;
  - a failing partition with a 5 s backoff does not delay another, which finishes in under 3 s;
  - buffered and in-flight records are never acknowledged: the commit stays at the in-flight record although the
    position is past the trailing markers (12), and reaches 12 after release;
  - with 4 partitions × 60 records, 2 threads, `maxPollRecords` 5 and `maxBufferedRecords` 12: `maxInFlight` ≤ 2,
    `maxBuffered` ≤ 12, no dispatch while both threads are blocked, at least 150 of 200 polls made with every
    partition paused, then all 240 records in order with no duplicates;
  - one blocked partition buffers at most `2 × maxPollRecords − 1`;
  - a completion from a revoked ownership arrives after reassignment: it is discarded, the new owner waits for the
    old task (one in flight per partition), commits `[1, 4]` and never 2;
  - a completion arriving after a loss is discarded, with no commit attempt in or after the loss;
  - a stop with a blocked task ends the poll thread in under 4 s, commits only the handled prefix and does not report
    the executor terminated until the task ends; a completion after the stop commits nothing;
  - an `Error` in a task crashes the loop and is reported;
  - review corrections:
    - with one thread, `maxPollRecords` 5 and `maxBufferedRecords` 10, P0 fills the bound behind a blocked record.
      Then P1 (20 records) is assigned inside a poll (incrementally, so P0 keeps its buffer). P1 is not fetched,
      `maxBuffered` stays ≤ 10 and `refetched` stays 0, so the assignment's own pauses held it back. After release,
      all 60 records are processed once each, in order;
    - with a client that ignores pauses, records over the bound are refused (`refetched` > 0), `maxBuffered` stays
      ≤ 10 and nothing is committed while blocked. Every record is then processed once, in order;
    - a commit fails at quiescence and the next record goes in flight. The retry falls due at +600 ms but cannot
      be made until the commit interval (+1 s). With the mock honouring poll timeouts (200 ms), fewer than 25 polls
      happen in that window; with the old timeout, hundreds. The retry then succeeds without any new record.
  The 13 `ReconciliationConsumerTest` cases of 2D.0 run unchanged on the new scheduler, except one assertion
  (below). `PartitionProgressTest` (+2) covers buffer, in-flight, per-partition backoff, the watermark caps and the
  commit-interval age. `ConsumerSettingsTest` (+2) covers the bounds, the poll-gap limit and the environment.
- **Mutation check.** Each of these makes at least one test fail: dropping the epoch check, dropping the cross-epoch
  one-in-flight rule, dropping the global pause, dropping the per-partition pause, ignoring the thread cap,
  committing whenever an offset is pending (no quiescence rule), acknowledging in-flight records at stop, and
  advancing over gaps while busy (with both the caller check and the `PartitionProgress` cap removed). Of the review
  corrections:
  - dropping the re-check on assignment fails the reassignment test, which the guard alone still kept within the
    bound;
  - dropping the guard fails the pause-ignoring test;
  - restoring the old poll timeout fails the commit-retry test.

  After the corrections, 15 consecutive clean runs of the four consumer unit test classes.
- `SchedulerIT` (worker, real broker and PostgreSQL, 4):
  - a record blocked on one partition, with one buffered behind it, while three records on other partitions are
    reconciled and acknowledged; after more than two commit intervals of polling, the blocked partition's committed
    offset is still its first record;
  - with `max.poll.interval.ms` = 3 s, a database call held for more than 7 s by a frozen TCP proxy: polling
    continues (more than 20 polls), no revocation or loss, no redelivery, one completion, no commit failure;
  - worker A reconciles a payment (committed) but its completion is held. Worker B joins, and A's revocation
    abandons the record. A's own commits never pass the record. The late completion is discarded
    (`staleCompletions` = 1). The partition's current owner acknowledges it after finding it complete: one financial
    effect, at least one `AlreadyComplete`;
  - `close()` while the second of three records is blocked in the database: bounded (under `2 × stopBound + 3 s`), the
    worker aborts the connection, no consumer or `-db-` thread survives, only the handled prefix is committed, and a
    new worker reconciles the remaining two exactly once.

  Every test ends with `LedgerAudit` and `BusinessPostingAudit` clean.
- Unchanged and green on the new scheduler: `OffsetTrackingIT` (failed commits recovered without new records, lost
  and revoked ownership, transaction markers), `OffsetStartIT` and `TopicRecreationIT` (incarnation stamps, halt
  across restarts), `ReconciliationWorkerIT` (thread death and supervision, end to end), and `AsynchronousPipelineIT`
  (packaged worker processes on the new defaults; LedgerSim convergence, `validateFinalOrderIndependent`, both
  audits).
- **Test changes.**
  - `ReconciliationConsumerTest.aTopicRecreatedDuringTheAssignment…` asserted that nothing was ever committed under
    the old identity. With pipelining, record 0's offset (1) may be committed before record 1's quarantine reveals
    the new incarnation. The assertion is now: no commit under the old identity past offset 1, and the last commit is
    the new incarnation's 2. A commit stamped with the old id is never trusted by a later owner (ADR-0017 section 4).
  - `OffsetTrackingIT.offsetGapsLeftByTransactionMarkers…` read the end offset right after `commitTransaction()`.
    The coordinator may write the marker a moment later, and the precondition failed once (3 instead of 4). It now
    waits, bounded, for both markers. This was a pre-existing race in the test, not in the worker.

## Consequences and limits
- Records of **different partitions** of one consumer are now processed concurrently, up to `processingThreads`.
  Within a partition, order and one-at-a-time are kept. Financial safety across partitions is the database's, as it
  already was across consumers and replicas (locks, unique keys, markers). Which payment keeps an over-subscribed
  invoice's residual can therefore vary more than before. It is checked by invariant, as in 2C.1.
- At-least-once delivery is unchanged. Abandonment on revocation or stop adds redeliveries; it never adds effects.
- A record that never succeeds still blocks **its** partition for ever, retried with capped backoff. Parking is 2E.
  (2E.0, ADR-0019: a business failure or an incomplete wake-up is now parked after a durable budget and acknowledged,
  so the partition proceeds; an infrastructure failure still blocks its partition, deliberately.)
- Pending commits wait for quiescence or 1 s, so a crash can redeliver up to about one second of handled records per
  partition (more if commits fail). This is harmless and replaces 2D.0's once-per-poll commit. Not measured.
- **Fairness limit of the global bound (found while fixing a CI flake, 2026-12-23).** A dispatched record leaves its
  partition's buffer, so a partition with a blocked record is paused at `maxPollRecords` buffered only after its next
  fetch. Two consecutive fetches of one partition can therefore hold `2 * maxPollRecords - 1` buffered plus one in
  flight; when that plus `maxPollRecords` exceeds `maxBufferedRecords` (for example 5, 5 and 12), every partition is
  paused and a partition whose first records have not been fetched yet waits until the blocked record completes.
  Nothing is lost or reordered, memory stays bounded, and the consumer resumes and drains every partition once the
  record completes (test `aPartitionThatFillsTheBufferWithConsecutiveFetchesDelaysOthersOnlyUntilItsRecordCompletes`).
  The delay lasts as long as the blocked record: a business failure is parked after its budget, but an infrastructure
  failure blocks its partition deliberately (above), and the others wait with it. One blocked
  partition cannot cause it when `maxBufferedRecords >= 3 * maxPollRecords` (two fetches plus one in flight, then one
  more poll, still fit); several blocked partitions, up to `processingThreads`, multiply that need. The scheduler was
  deliberately not changed: settings validation (`maxBufferedRecords >= maxPollRecords`) still allows a smaller
  bound, and a stricter rule or a per-partition cap is a Stage 4 decision, not a release-gate change.
- `requestTimeout` bounds each request, not the broker. A coordinator that never answers makes commits fail and
  retry; nothing is skipped.
- Not measured: throughput, latency, the cost of `wakeup()` per completion, the effect of `processingThreads` on lock
  contention. No benchmark was run (not in scope).
- A real broker restart, and a process kill between a database commit and the offset commit, are still not tested
  (2D.0 limits).

## Alternatives considered
- **Short poll timeouts instead of `wakeup()`.** Simpler, but every record of a partition would wait up to that
  timeout to be dispatched, or the loop would poll many times a second for nothing. `wakeup()` is the documented
  cross-thread call. Its only hazard, a stray wake-up during a later request, is contained by retrying within the
  request's own deadline.
- **One executor for the whole worker.** It would share threads across consumers, but tie the consumers'
  shutdown together and blur which ownership a task belongs to. Per-consumer executors keep ownership and shutdown
  local; the pool bound is the same product.
- **Asynchronous commits.** Not justified by any measurement. Synchronous commits are batched (section 4) and bounded.
- **Pausing everything during any backoff (2D.0).** Rejected: this is the head-of-line blocking 2D.1 removes.
- **Interrupting tasks on revocation or stop.** PgJDBC does not reliably honour interrupts during I/O. Aborting the
  pool's connections (HikariCP) is the reliable bound, and the database rolls the transaction back.
- **Spring Kafka's container.** Revisited (ADR-0015). Its concurrency model is per-consumer-thread and would not
  express "one in flight per partition across ownerships" or the epoch check without the same code around it.
