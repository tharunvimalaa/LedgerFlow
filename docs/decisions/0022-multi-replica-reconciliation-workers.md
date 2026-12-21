# ADR-0022: Several independent reconciliation workers share one consumer group, and the group recovers from a membership change

Date: 2026-12-20 · Status: accepted (Stage 2G, approved at review with two documentation clarifications, recorded in sections 4 and 5)

## Context
Stages 2B to 2F built the asynchronous pipeline and tested its crash windows with **one** reconciliation worker
process (ADR-0021, which lists "one worker replica" as a limitation). The blueprint (section 3) says the workers are
replicated in one consumer group, and its Stage 2 exit gate says "three replicas operate on test fixtures". Before 2G,
several replicas had been exercised only inside one JVM and by timing-dependent kills in `AsynchronousPipelineIT`.

2G adds no feature. It answers three questions:
1. Do 1, 2, 3 and 4 independent worker processes, sharing one group, each take part in the work, and does the financial
   result stay exact and identical across those configurations?
2. If one replica dies at a known point while work keeps arriving, do the survivors take over its partitions, and does a
   replacement join safely?
3. Where are the limits, in connections, memory and partitions, and what does "local processes" mean compared with
   "independent machines"?

It does not measure throughput. Comparative measurement belongs to Stage 2H, and nothing below is evidence about
speed or linear scaling.

## Decision

### 1. No product change
No production file, migration (V1 to V10 unchanged) or dependency changed. The experiments run the production worker
and relay. A defect would have justified a narrow fix; none was found.

Two test-support changes, both in `worker/src/test`:
- `CrashTestSupport` starts and removes its broker **per test class** (`@BeforeAll` / `@AfterAll`) instead of once per
  JVM. Before, the first experiment class to finish stopped the broker that a second class would then have used.
- `CrashWorkload.generate(seed, invoices, hot, paymentsPerHot, prefix)` adds hot invoices. With `hot == 0` it is the
  previous generator (same seeds, same steps).

### 2. The experiments (`ReplicaScalingIT`, runbook [`replica-scaling.md`](../runbooks/replica-scaling.md))
**Processes.** Every replica is its own JVM (`ChildProcess`, `-Xmx256m`, no inherited `LEDGERFLOW_*` variable, database
URL checked by the disposable-database guard), running the production `ReconciliationWorker` through the existing
passive test entry point `CrashWorkerMain`, which only appends each handled delivery to a per-replica `DeliveryLog`. The
relay is the production relay. Each configuration has a **new disposable database** and a new consumer group,
positioned at the end of every partition. Every replica uses the same settings (1 consumer thread, 4 database
threads, defaults); only the number of processes changes.

**Workload** (`CrashWorkload`, seeded, identical in every configuration): 6 tenants of different sizes (10 to 30
ordinary invoices each); 449 notifications in all.
- 10 **hot invoices**: 14 payments each, about 150 % of the invoice in total (so the last ones leave residuals), a
  third accepted before the invoice, two repeated under new event ids.
- Exact, partial, split, over-paid and over-subscribed invoices; payments that arrive before their invoice; one
  orphan payment per tenant; repeated business payments.
- **Duplicate deliveries** injected into the topics while the run is active: every seventh published notification
  is produced again, byte for byte, into its own partition, and a copy of every third hot-invoice payment notification
  is produced into a **different** partition of the payment topic (one owned by another replica when there is one);
  56 copies of both kinds in each stable run.
- All 16 partitions (2 topics x 8) hold records of the workload (asserted). Because the keys are fixed, the
  distribution is the same in every run (13 to 22 records per invoice partition, 30 to 73 per payment partition,
  copies included).

**Evidence** for "who did what" comes from five independent places, and they are compared:

| Fact | Source |
|---|---|
| membership, assignments | the broker's `describeConsumerGroups` (members by client id `reconciler-<name>-0`) |
| the same assignment | each worker's own last `assigned [...]` line (asserted equal to the broker's) |
| work of one replica | its delivery log; and its own final counters (`completed` equal to the log) |
| the effect | PostgreSQL: markers, journals, allocations, `LedgerValidation`, both ledger audits |
| connections, memory | `pg_stat_activity` sampled while draining; `ps -o rss` after |

**Stable configurations (1, 2, 3, 4).** The replicas start, and the group is stable with every replica assigned
**before** any notification is accepted, so each replica owns its partitions for the whole run (verified by two assignment snapshots, see section 4) and its work can be
attributed to it. Asserted per run:
- group `STABLE`, exactly the started members, disjoint ownership of all 16 partitions, every replica owns some, the
  broker's and the workers' own accounts equal, no membership change during the run;
- **every replica completed work** (`Completed` > 0) and handled only partitions it owned;
- every notification completed by exactly one replica (a misrouted copy excepted, see section 4), and each
  marker's coordinates are those of a completed delivery; markers = outbox rows;
- each same-partition duplicate completed once and delivered again as `AlreadyComplete`;
- no quarantine, parking, halt, crash, identity change or failed offset commit; offsets carry the unchanged stamp
  and reach the end of every log; every record has a marker;
- per tenant, the order-independent validation (expectation from the seeded workload alone) and both audits; across the
  database no cross-tenant allocation, no duplicated operation key, at most one allocation per payment, no
  over-allocated invoice.

A comparison test then asserts that the 1, 2, 3, 4 replica runs and the membership-change run end with the **same
order-independent fingerprint** (a SHA-256 over every invoice's allocated amount, the payment and ingest totals and
statuses, the awaiting count and every account's debit and credit sums).

**Membership change** (`replicaKilledAtBarrierIsTakenOverBySurvivorsAndReplacedByANewReplica`). Three replicas; one
(`r3`) is `CrashWorkerMain … before-commit`, so it parks for ever at its **first offset commit**, after its
database work committed. While it is parked and alive, the test:
1. records that it completed work and acknowledged none (the committed offsets of its 4 partitions still equal the
   group's start) and that it handled only its own partitions;
2. accepts more work and injects duplicates; the survivors keep completing work (asserted to progress);
3. sends SIGKILL and confirms it (exit 137, no live pid);
4. waits for the group to be stable with the two survivors owning **all 16** partitions, including the victim's;
5. waits until every notification the victim completed has been delivered again to a survivor as `AlreadyComplete`;
6. starts a replacement, waits for the group to be stable with three members owning all 16 partitions disjointly
   and the replacement owning some, and accepts the rest of the workload;
7. drains, stops the live replicas with SIGTERM (clean stop), and asserts the same final checks as above, with the
   victim's log in "completed exactly once", every record of the victim's partitions handled by someone other than the
   victim, and the replacement having completed work.

**Partition ceiling** (`nineConsumersOnTwoTopicsOfEightPartitionsLeaveOneIdle`): nine consumers with the production
consumer configuration join one group on both topics; the test asserts that eight own partitions (one of each topic)
and one owns none.

### 3. Observations (single runs on 2026-12-20, from the full build)
Apple M3 laptop, 8 cores, Docker 29.8.0, JDK 25. Observations, not benchmarks. They depend on the machine and on the
configured timeouts.

| Replicas | Assignment (`i` = invoice topic, `p` = payment topic) | Completed by replica | Group stable after first start | DB connections, peak sampled | Worker RSS after the drain |
|---|---|---|---|---|---|
| 1 | r1 = i0-7, p0-7 | 449 | 1.4 s | 5 | 245 MiB |
| 2 | r1 = i0-3, p0-3; r2 = i4-7, p4-7 | 237, 212 | 1.8 s | 9 | 192 and 196 MiB |
| 3 | r1 = i0-2, p0-2; r2 = i3-5, p3-5; r3 = i6-7, p6-7 | 165, 200, 84 | 5.1 s | 12 | 187 to 202 MiB |
| 4 | two partitions of each topic each | 123, 114, 128, 84 | 5.5 s | 17 | 173 to 188 MiB |

- The number of notifications completed by each replica **is** the number in the records of its partitions, which are
  not equal (the keys are not uniform, and hot invoices concentrate in one partition). This is not load balance, and no
  efficiency is implied.
- Every configuration ended with the identical fingerprint (`7bfdcac7b08450d6…`) over 449 notifications.
- Failures counted by any replica's own counters: 0. `parked`, `quarantined`, `halted` and `crashes`: 0.

**Membership change** (SIGKILL confirmed 15 ms after the signal; assignments before / after the kill / final):
- before: r1 = i0-2, p0-2; r2 = i3-5, p3-5; r3 = i6-7, p6-7; the victim had completed 2 notifications, none acknowledged;
  the survivors had completed 143 when it parked;
- after the kill: r1 = i0-3, p0-3; r2 = i4-7, p4-7, **32.4 s** after the kill (the session timeout is 30 s);
- the victim's completed notifications were delivered again to a survivor as `AlreadyComplete` 32.8 s after the kill;
- the replacement `r4` was assigned `i6-7, p6-7` 2.6 s after it started, and completed 35 notifications;
- 81 duplicate deliveries were injected; every one was completed at least once and none had a second financial effect.

### 4. What the experiments say about assignment and contention
- **Range assignment co-partitions the two topics.** The group's partition assignment (the default `RangeAssignor`) assigns
  each topic's partitions on its own. Both topics have 8 partitions and a notification's key is the same for an
  invoice and its payments, so the invoice notification and the payment notifications of one invoice land in
  partitions with the same number, which one member owns. In every stable run, **no hot invoice had its notifications
  completed by more than one replica** (0 of 10). In the membership-change run, one did: the killed replica and a
  survivor each completed some of one hot invoice's notifications.
  This is an observation of the present configuration, not a guarantee. The assignments recorded here are **snapshots**
  (the broker's description and each worker's last `assigned` line, taken when the group was stable, and again after the
  drain, where they were equal). They do not show that no partition moved in between, and nothing in the design
  guarantees continuous ownership: any rebalance can move a partition. Any statement about co-location holds only for
  the snapshots. The strategy is unchanged. Correctness: correctness does not depend on it (row locks,
  unique keys and markers do the work), but it means two replicas race on the same invoice only around a rebalance,
  or for a copy delivered through another partition.
- **Misrouted copies**: the experiment makes that race possible on purpose. A hot-invoice payment notification is also
  placed in a partition another replica owns, so that two replicas may handle it at the same time or in either order.
  In every run, each was completed at least once and delivered at least twice, the financial result stayed exact, and
  no markers or allocations were duplicated. **No notification was reported `Completed` twice in these runs**, so a
  true simultaneous overlap was *not* observed. The assertions allow it: reading the code, a notification that
  two replicas handle at once could be reported `Completed` by both (the marker insert is `insertIfAbsent`), while the
  second evaluation of the payment is expected to be `NoChange` (`ExactMatching`). That path was not taken in these runs,
  so it is a reading of the code, not an observation.
- **Rebalances are eager** (`RangeAssignor`): every join or leave revokes every partition of every member and assigns
  them again, and each member first commits the prefix it handled (the `revoked` counters of the replicas, 4 to 20 in the runs). Nothing is lost
  or applied twice, but every member pauses at each membership change.
- **Takeover takes about the session timeout.** A dead member's partitions make no progress for the 30 s until the
  coordinator removes it; the survivors' own partitions continue throughout (asserted).

### 5. Capacity and limits
**Database connections.** One worker's pool is `CONCURRENCY x PROCESSING_THREADS` (default 1 x 4 = 4; at most 8 x 16). The
relay, the sweeper and the recovery worker each have 2; the API has 10. PostgreSQL's default `max_connections` is
100, of which 3 are reserved for superusers; `infra/compose.yaml` does not change it (the experiments' container
reported 100).
```
connections = workers x CONCURRENCY x PROCESSING_THREADS + 2 x (relays + sweepers + recovery workers)
            + 10 x API instances + a few for migrations and operators            <= 97
```
Sampled peaks of 5, 9, 12 and 17 for 1 to 4 workers with one relay agree with 4 per worker + the relay's pool. With
defaults, connections alone would allow about 20 workers; the partition ceiling stops useful scaling long before.

**Worker JVM resources.** The experiments give each worker `-Xmx256m`. Resident set sizes after the drain were 173 to 245 MiB
per worker (a single reading each, including heap, metaspace, thread stacks and the Kafka client's buffers). They show
that 256 MiB sufficed for this workload; they are not a sizing rule. `MAX_BUFFERED_RECORDS` (500 per consumer) bounds a
**count of records the application retains**, not bytes and not total JVM memory. The 4096-byte limit is the contract
limit on a valid notification payload (topic `max.message.bytes`); it is not a bound on every raw Kafka record a client
might fetch, and the Kafka client's own fetch buffers, the heap outside the retained records and thread stacks are
covered by neither. The
packaged jar sets no heap limit, so a local multi-worker run should pass one.

**Partitions.** Two ceilings, both measured or asserted:
- **8 consumers can own a partition**: each topic has 8, and each is assigned on its own (the nine-consumer
  experiment: eight own `iN, pN`, one is idle). `workers x CONCURRENCY` above 8 adds idle consumers and connections;
- **16 records can be processed at once**: one record per partition at a time (ADR-0018). `PROCESSING_THREADS` above
  the partitions a consumer owns adds idle connections.
One hot invoice is one key, hence one partition **in each topic**, hence at most one record at a time **per topic** for that
invoice, whatever the number of replicas. The scheduler allows one in-flight record per partition, not one across both
topics: an invoice's `invoice.created` record and a payment record for it can be in flight together, on one replica
(different executor threads) or, around a rebalance or for a misrouted copy, on two. What makes that safe is not the
scheduler. PostgreSQL row locks on the invoice and payment, the unique operation keys, the processed-event marker and the
ledger's balance, allocation-bound (0 to invoice amount) and tenant constraints serialise the financial effect, so the
result is the same in any interleaving. The experiments' final validation checks exactly that.
`LedgerTopics.PARTITIONS` is 8; raising it re-maps every key and is a topic-incarnation change (ADR-0013, ADR-0017) that
needs its own ADR.

**Local processes versus independent machines.** 2G ran processes on one machine: one CPU, memory, disk and Docker
VM shared by all replicas, the database (2 CPUs, 1 GiB) and the broker; one failure domain. The correctness mechanisms
(group, markers, unique keys, leases that use the **database's** clock) do not depend on co-location. Machines
apart would add network latency and partial failures (the existing connect, socket, statement and request timeouts
bound them), a larger shared pool on one primary, and, for recovery, the 30 s session timeout and the leases as the
real times. They would also need a non-loopback listener and authentication, which the prototype does not have and
the project rule (loopback only) forbids. **Not tested**: nothing in 2G is a statement about independent machines.

### 6. Test-sensitivity check
The one safeguard that matters most for this stage was removed temporarily to see whether the experiments notice.

| Mutation | Safeguard removed | Experiment run | Result |
|---|---|---|---|
| M4 | `NotificationProcessor`: the processed-marker short circuit (`processed.find … AlreadyComplete`) removed for invoices and payments | `twoReplicas` | **failed**: a duplicated notification was completed twice (`completed once`), before the financial validation |

The file was restored and compared with `cmp` against a copy taken first; `git diff` shows no production change. The check
used only the experiments' disposable infrastructure.

## Consequences
- The blueprint's "three replicas operate on test fixtures" is demonstrated with independent processes (3 of 3 completed
  work, 449 notifications, identical result), as is takeover of a killed replica's partitions and a replacement.
- ADR-0021's limitation "one worker replica; multi-replica takeover with real processes not produced" is lifted for the
  crash window it used (the first offset commit) and for the membership-change cases above.
- The test JVM starts one more broker (per class) and `ReplicaScalingIT` adds about 2.5 minutes to `verify`.

## Limitations
- **Not performance.** One run per configuration, 449 notifications, timings dominated by group joins (1 to 6 s) and the
  30 s session timeout. No throughput, latency, efficiency or speed-up is claimed. Each replica ran 1 consumer thread
  with 4 database threads; other combinations were not run.
- **Single broker, no replication; one machine.** As in ADR-0021. No availability claim.
- **One crash window for the replica kill** (the first offset commit, with 2 records completed and unacknowledged). The
  other windows were exercised with one replica in 2F. A kill during a rebalance, of two replicas at once, or of the
  coordinator's broker is not produced. The victim parks the poll thread, so a longer unacknowledged backlog in one
  replica was not created.
- **The race on a misrouted copy is allowed, not shown** (section 4).
- **Order-independent only.** The comparison fingerprint excludes the RECONCILED / NEEDS_REVIEW split, allocation counts and
  exception counts, which depend on the order of reconciliation (ADR-0016 section 6, ADR-0021).
- `LedgerValidation` still mirrors `FinancialValidation` in another module (ADR-0021's future task).
- The runbook's by-hand multi-worker procedure was **not executed** in 2G; it is documented from the configuration and
  marked as such.
- Ports are bound to loopback in every experiment; nothing was run across machines.

## Verification
- `ReplicaScalingIT`, 7 tests: passed in the targeted run (170 s) and in the full build.
- `./mvnw -B -ntp clean verify -Dledgerflow.python.expected=3.14`: **BUILD SUCCESS**, 21:54 min. 886 tests, 0 failures,
  0 errors, 0 skipped (surefire / failsafe: domain 118; events 27 / 12; persistence 20 / 416; worker 59 / 75;
  api 31 / 128).
- LedgerSim (`python3 -W error::ResourceWarning -m unittest discover -s ledgersim/tests`): 85 tests, OK. LedgerBench
  (`-s benchmarks/tests`): 52 tests, OK.
- The first targeted run failed 1 of 7 on an error in the new comparison test (it compared the number of injected
  duplicates between the membership-change run, which injects later, and the stable runs). Test only; corrected.
- The build logs contain no `55432`; the live `ledgerflow-postgres` was not touched.
