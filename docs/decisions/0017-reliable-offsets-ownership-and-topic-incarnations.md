# ADR-0017: Reliable offset tracking, assignment ownership and topic-incarnation-aware quarantine

Date: 2026-12-20 · Status: accepted (Stage 2D.0, conditionally approved at review; the three review corrections
are sections 2 (start), 4 (unstamped offsets) and 7 (regression halt))

## Context
ADR-0015 (2C.0) built the reconciliation consumer with deliberately simple offset handling and recorded four
requirements for Stage 2D (section 7). Three of them are about correctness, and 2D.0 addresses them:
- a failed `commitSync` was logged and forgotten: the offset was committed again only if another record on that
  partition succeeded, so an idle partition kept an old committed offset and its next owner redelivered work;
- the committed offset was always *last processed record + 1*. Offsets are not dense: transaction markers and
  compacted or aborted offsets are not delivered to the application. A partition whose last offset is such a gap
  therefore never reached its end offset, and lag could never drop to zero;
- offset and retry state lived in plain per-thread maps keyed by partition, cleared on revocation, with no notion of
  *which* ownership they belonged to;
- quarantine rows were keyed by topic **name**, partition and offset. A deleted and recreated topic restarts its
  offsets at 0, so its records collided with the earlier incarnation's evidence. ADR-0015 section 6.1 made that fail
  closed (the partition stalled until an operator acted).

The fourth item, bounding long invoice wake-ups against `max.poll.interval.ms`, and per-partition backoff,
partition scheduling and continuous polling during slow database work belong to 2D.1 and are not part of this
ADR. Nothing here changes the financial services, the processor's verification rules or the markers.

## Decisions

### 1. One state object per ownership period (`PartitionProgress`)
Each assigned partition gets a `PartitionProgress` when it is assigned, with a strictly increasing epoch per
consumer. It holds the verified topic id, where this ownership started, the **watermark** (end of the contiguous
handled prefix), the highest offset this ownership committed, the retry state of a failed record and the commit
backoff. It is discarded when the partition is revoked or lost, and replaced when the topic turns out to be a new
incarnation (section 4). No offset, retry count or pending commit carries over to a later ownership, even when the
same consumer gets the same partition back.

### 2. Start and watermark: the contiguous handled prefix, gaps included
- **Start (review correction 1).** Where an ownership starts is established once, together with its topic identity
  (section 4), from the verified assignment: the trusted committed offset, or else the earliest retained offset. The
  consumer seeks to it explicitly. It is never inferred from the first record or the first position seen. Until it is
  known, nothing is processed, advanced or committed. Before the correction the start was the first record or
  position observed, so an ownership whose only remaining offsets were gaps (for example the commit marker after a
  record an earlier owner handled) took the position *after* the gap as its start and never committed it: the
  partition stayed one offset behind for ever.
- Records are processed in offset order, as in 2C.0. A record is *handled* when the processor returns normally:
  its database work, or its quarantine, is committed in PostgreSQL. The watermark moves to *offset + 1*.
- **Gaps.** After every poll, empty polls included, each partition's watermark moves to the consumer's position,
  provided every record delivered below that position was handled. The loop guarantees this: whenever a partition
  stops early (a failure, a stop request, an unestablished identity, an offset regression), the consumer seeks back
  to the first record it did not handle, so the position never runs ahead of unhandled work. If the loop is
  interrupted before visiting every partition of a poll, the gap step is skipped for that iteration. The watermark
  is also capped at a failed record (defence in depth: the seek already guarantees it).
- **Failure.** A failed record stops its partition, the consumer seeks back to it, and the whole thread backs off
  (unchanged 2C.0 model). The watermark stays at the failed record: everything before it, gaps included, may be
  committed; nothing at or after it may.
- **Never down, within one intact incarnation.** An ownership commits an offset only when it is beyond both where
  it started and the highest offset it already committed. A halt (section 7) re-commits the same offset with a
  different stamp, never a lower one. The guarantee is per topic incarnation: a recreated topic legitimately starts
  a new offset sequence at 0, and its first commit may be lower than the last commit of the old incarnation.

### 3. Commits: pending until they succeed, retried without traffic
- After every poll, every owned partition with a watermark beyond its last commit is committed in one
  `commitSync`, bounded by the shutdown timeout. A failure leaves the offsets pending, and each partition backs
  off at `min(base × 2^(n-1), max)` (the consumer backoff settings). The loop polls every `pollTimeout` whether
  records arrive or not, so a failed commit is retried while the partition stays idle. Retries stop when the
  ownership ends, and the next owner redelivers from the last committed offset.
- Every commit carries metadata `ledgerflow.v1 topic_id=<uuid>`: the incarnation the offset belongs to (section 4).
- **Revocation**: inside `onPartitionsRevoked` the consumer is still the owner. It makes one bounded commit of what
  it handled (only for partitions whose identity is established and not awaiting a check), then discards the state.
  **Loss** (`onPartitionsLost`, the member was dropped from the group): nothing is committed, because another member
  may already own the partition. The state is discarded.
- **Shutdown**: after the loop ends on a stop request, one attempt for everything pending.
- **Why replay is safe.** Database work that committed before a rebalance is simply delivered again to the next
  owner. A payment notification finds its marker (`AlreadyComplete`), and its financial effect was atomic with that
  marker (ADR-0015 section 4). An invoice notification finds its marker. An invalid record finds its quarantine row
  with identical bytes. The unique keys and atomic transactions prevent a second financial effect, not the offset
  commit. 2D.0 changes none of these guarantees.

### 4. Topic incarnation (Kafka topic id)
The consumer API does not attach the topic id to records. The worker therefore keeps one `Admin` client for its
lifetime and asks the cluster (`describeTopics`) through `TopicIdentity`:
- **On assignment**: the topic id of each assigned topic (one lookup per topic), and the partitions' committed,
  earliest retained and end offsets (one call each). Only a committed offset whose metadata names the **current**
  topic id is trusted, and the ownership starts there. Every other case starts at the earliest retained offset;
  redelivery is harmless and skipping is not:
  - an offset stamped with **another** topic id was committed for an earlier incarnation, for example by a consumer
    that finished its commit after the topic was deleted and recreated (`identityChanges`);
  - **an offset without our stamp (review correction 2)**: committed before 2D.0, or by hand with
    `kafka-consumer-groups`. Nothing says which incarnation it belongs to, so it is not trusted
    (`unstampedOffsets`, and a WARN naming the offset and where the replay starts);
  - no committed offset at all.
  A stamped offset of the current incarnation that lies beyond the end of the log, or one stamped `halted`, halts the
  partition (section 7).
- **No operator override.** The worker has no setting that makes it trust an unstamped offset. Upgrading a 2C.x
  group therefore replays each partition once from its earliest retained offset; every record is found complete
  (markers, quarantine rows), so the cost is time, not correctness. 2D.0 offers no shortcut: writing a stamp by
  hand is not a supported procedure, because it would assert an incarnation nobody verified. If a skip is ever
  needed, it must come as its own decision with an audit trail, not as a configuration flag.
- **Fail closed when identity is unknown.** Until a partition's identity is established, none of its records is
  processed and nothing of it is committed. The records are sought back, the thread backs off, and establishment
  is retried before the next attempt (`identityUnavailable` counts the attempts).
- **Re-verification.** The identity is verified again (a fresh `describeTopics`) after a record is quarantined,
  before anything is committed past it; after a `CollisionException`; and after an offset regression (a record
  or a position below the ownership's start or watermark). Same id: continue, except after a regression, which
  halts the partition (section 7). Different id: the ownership's state is discarded uncommitted, a fresh
  `PartitionProgress` is established for the new id, and the partition is re-read from its beginning
  (`identityChanges`). Unavailable: nothing is committed and the check is retried.
- **`Delivery` carries the verified topic id** (required: null and Kafka's reserved ids are refused), so the
  processor cannot quarantine without an incarnation.

### 5. V8: incarnation-aware quarantine (append-only; V1 to V7 unchanged)
- `consumer_quarantine.topic_id uuid`. V7's unique constraint on `(group, topic, partition, offset)` is replaced by
  `UNIQUE (group, topic, topic_id, partition, offset)`. A recreated topic's records get their own rows, even with
  byte-identical content. The byte-for-byte comparison on a conflict is unchanged; it now applies within one
  incarnation, where an offset names exactly one record, so a `CollisionException` now means a record was
  attributed to the wrong incarnation, or a foreign write.
- **V7 evidence is preserved and nothing is invented.** No row is updated: the column is added without a default,
  and the V7 immutability triggers stay in place. V7 rows keep `topic_id NULL`, meaning the incarnation was never
  recorded. A partial unique index keeps them unique on V7's coordinates. `CHECK (topic_id IS NOT NULL) NOT VALID`
  enforces an incarnation for every row written from V8 on without asserting one for history. It must never be
  validated. A second check refuses Kafka's reserved ids (all zeros; `…0001`, the metadata topic).
- A record quarantined under V7 and redelivered after the upgrade gets a second row under its now-known
  incarnation. The evidence is duplicated, never merged and never lost.
- No grant changes: the runtime role's table-level `SELECT, INSERT` covers the column.

### 6. Safe topic recreation (procedure) and what cannot be detected
Recreating a topic is an operator action. Procedure (runbook):
1. stop the reconciliation workers (and the relay) and wait for them to exit;
2. delete the topic and wait until the broker no longer lists it;
3. recreate it with the contract configuration (`TopicProvisioner.ensure`, 8 partitions);
4. if the group still has offsets for the topic, reset them to the earliest offset of the new topic
   (`kafka-consumer-groups --reset-offsets --to-earliest --topic <name>`), or delete them;
5. start the workers. Each logs its assignment; an `identityChanges` count above 0 means a stale offset or a live
   recreation was detected and the partition was re-read from its beginning.

Limits, stated plainly:
- **Detection is not atomic with delivery.** Records do not carry the topic id. If the topic is deleted and
  recreated **while a worker owns its partitions**, records fetched from the new incarnation can be processed under
  the old id until the next verification: after a quarantine, a collision, an offset regression or a rebalance. Valid
  notifications are unaffected, because markers are keyed by event id and verified against PostgreSQL. An invalid
  record can be quarantined under the old id. Its bytes are still stored, so evidence is never lost, but it may be
  labelled with the wrong incarnation and be quarantined a second time, correctly labelled, when the partition is
  re-read.
- A concurrent recreation that produces no quarantine, no regression and no rebalance is not detected until the
  next assignment. The committed offset is then checked against its stamp: only a stamp of the current incarnation
  is trusted.
- **Online recreation is not claimed to be safe.** The restriction stands: recreate topics with the workers stopped.
  The detection above limits the damage of a mistake; it does not make arbitrary online recreation safe.
- If the broker keeps no committed offset for the recreated topic, the consumer starts at the earliest offset.
- The checks use the topic id as the broker reports it. A topic whose `describeTopics` gives no id (older brokers)
  is treated as unestablished: fail closed, nothing is processed.

### 7. Same-incarnation offset regression: halt (review correction 3)
A log that goes backwards **within one incarnation** (an unclean leader election truncating it, or an offset reset
that lands below what this group handled) is not recreation, and the committed offset is not "too high but
harmless". New records will be written at offsets the group has already committed past, and a consumer that
resumes from the committed offset after a restart skips them silently. 2D.0 as first submitted re-handled the
redelivered records and kept the higher committed offset, which has exactly this flaw. It now fails closed:
- **Detection.** At assignment: a committed offset stamped with the current topic id and beyond the log's end
  offset. During an ownership: a record or a position below its start or watermark, after a fresh `describeTopics`
  confirms the topic id is unchanged (a changed id is recreation, section 4).
- **Halt.** The partition is paused; nothing more of it is processed, advanced or committed. The offset the group
  already has is re-committed unchanged with the stamp `ledgerflow.v1 topic_id=<uuid> halted=offset-regression`, so
  a restart, another member or a later assignment stays halted, even after the log has grown past the offset again
  (`halted`, and an ERROR naming the partition, the offsets and the reason). A halted partition shows lag.
- **Operator recovery** (runbook): stop the workers; find out what happened to the log; reset the group's offset for
  the partition to the earliest offset (`kafka-consumer-groups --reset-offsets --to-earliest`) or delete it, which
  replaces the halt stamp; start the workers. The unstamped offset is not trusted (section 4), so the partition is
  replayed from its earliest retained offset: handled records are found complete, and the records written after the
  truncation are handled for the first time. The worker never clears a halt itself.
- **Limits.** A real truncation could not be produced on the test broker; the tests set a committed offset beyond the
  end (what a consumer observes after truncation) and drive a mid-ownership regression through `MockConsumer`.
  Records lost by truncation are gone from Kafka; recovering them is outside the worker.

## Verification (disposable Testcontainers PostgreSQL 18.7 and Kafka 4.4.0; no live database)
- `ReconciliationConsumerTest` (unit, 13 after the review corrections, `MockConsumer` with a log that survives polls and injectable commit
  failures): failed commits retried on empty polls with no redelivery and no second commit; a failing earlier record
  holds the commit at its offset (`[1, 3]` with attempts `1,1,2,3,4,5,1`); gaps `0,2,5` commit 6, a position-only
  gap commits 9, a gap before a failing record commits up to it and never past; a revoked ownership's pending offset never appears under the next ownership,
  and retry counts restart; a lost partition gets no commit in or after the callback; no processing or commit
  without an identity; a recreation discovered after a quarantine discards the state, re-reads under the new id and
  commits nothing under the old one; a stale-stamped committed offset is not trusted, a current one is. Every test
  also asserts that committed offsets never decrease (equal only for a halt stamp). `PartitionProgressTest` (unit,
  4): watermark, cap, verified start, backoff, regression halt. Mutation check (as submitted): removing any one of eight safeguards (lost-state discard, revoked-state
  discard, failure cap, keeping failed commits pending, stamp check, re-check after quarantine, gap advance,
  regression detection) makes at least one of these tests fail.
- **Review corrections.** Unit: a partition with only skipped offsets and no delivered record commits from its
  earliest offset 0 to 3 (lag zero), then a failing record pins the commit although the position moves past it; a
  log going backwards under the same topic id halts (nothing re-handled, a new record at a passed offset not
  handled, the group's offset 5 re-committed only with the halt stamp) and stays halted after a revocation and new
  assignment although the log grew past 5; a stamped offset beyond the end halts at assignment; an unstamped offset
  replays from the earliest retained offset (1, after retention). Mutation check: trusting unstamped offsets,
  dropping the beyond-the-end check, dropping the mid-ownership halt and ignoring the halt stamp each make a test
  fail. `OffsetStartIT` (own broker, 3): an ownership whose only remaining offset is a real transaction commit
  marker reaches the end offset with nothing delivered; an unstamped and a stale-stamped committed offset on two
  partitions both replay from the earliest offset, every record quarantined once; a stamped offset beyond the end
  halts, stays halted across a worker restart after 12 more records pass it, and after the operator reset (to the
  earliest, unstamped) every record is handled.
- `OffsetTrackingIT` (worker, real broker and PostgreSQL, 5): three injected commit failures, then the commit lands
  with no further record on the partition (end offset unchanged), one allocation, no redelivery; a failing second
  record keeps the committed offset at it while the first is reconciled and the third untouched, then all commit;
  two transactions leave two commit markers, and the committed offset reaches the end offset past the trailing
  marker; a member stalled past `max.poll.interval.ms` after its database commit gets `CommitFailedException` and
  `onPartitionsLost`, commits nothing for the lost state, rejoins and commits after an `AlreadyComplete`
  redelivery (one marker, one allocation); worker A, whose commits always fail, hands its partitions to worker B on
  revocation; B redelivers all 8 and finds them complete, A commits nothing, and there are 8 allocations.
- `TopicRecreationIT` (own broker, 1): an invalid record at offset 0 of incarnation A is quarantined; the topic is
  deleted and recreated (new id); a late commit with A's stamp at offset 5 is put on the group; the worker
  recognises it, reads B from 0, and quarantines all 7 records under B. Offset 0 has two rows (A's bytes, B's
  bytes), B's byte-identical copy of A's record has its own row, there are no failures, and the final commit
  carries B's stamp.
- `ReconciliationWorkerIT` (updated): an earlier incarnation's row at the next offset no longer stalls anything (two
  rows); a different record at quarantined coordinates **of the same incarnation** still fails closed and stays
  unacknowledged, and the identity re-check finds it unchanged.
- `ConsumerProcessingIT` (+2): the same coordinates in three incarnations give three rows, while a redelivery and a
  same-incarnation collision behave as before; null and reserved topic ids are refused by `Delivery`, by the
  repository and by the database. `MigrationUpgradeIT` (+1): a V7 database with three quarantine rows (NULL, empty
  and invalid-UTF-8 bytes) upgrades to V8 with every V7 column unchanged, no topic id invented, the `NOT VALID`
  check not validated, a redelivered V7 record stored again under its incarnation, an id-less insert refused, and an
  owner `UPDATE` setting a topic id refused by the immutability trigger. `MigrationIT` pins V8.

## Consequences and limits
- Still at least once end to end, and effectively once in PostgreSQL. 2D.0 reduces avoidable redelivery (pending
  commits, gaps) but does not remove it: a crash between the database commit and the offset commit still
  redelivers, by design.
- An ownership that cannot commit (for example, a broker that refuses every commit) keeps working and keeps
  retrying with backoff. Its handled work is redelivered to the next owner. Nothing is skipped and nothing is
  committed beyond handled work.
- One `describeTopics` per topic per assignment and per batch that quarantined, plus one `committed` call per
  assignment. Not measured; no performance claim.
- The thread-wide backoff, sequential partition processing and the long invoice wake-up remain as in 2C.0 (2D.1).
  2D.1 ([ADR-0018](0018-bounded-partition-scheduler.md)) replaces them with a bounded scheduler; every rule of this
  ADR is kept, and the watermark is additionally capped at buffered and in-flight records.
- Retry counts (not-found attempts) are per ownership. A rebalance restarts them at 1, as a restart already did.

## Alternatives considered
- **Commit `ConsumerRecords.nextOffsets()` instead of the position.** It is equivalent within a poll, but it is
  absent for partitions that returned nothing. A trailing marker fetched after the last record would then never be
  committed. The position also covers idle partitions.
- **Asynchronous commits.** Fewer round trips, but ordering and retry need more care. They are deferred to 2D.1
  together with the scheduler.
- **Topic id from the consumer's internal metadata.** It is not part of the public API (`ConsumerRecord` has no
  topic id in kafka-clients 4.4). The `Admin` lookup is public and bounded.
- **Invent topic ids for V7 rows (the current one).** That would assert facts we never recorded. Rejected: NULL
  means unknown.
- **Make collisions overwrite or skip.** Rejected again: evidence is append-only, and skipping loses it.
