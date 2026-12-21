# Runbook: several reconciliation workers in one consumer group (Stage 2G)

Decision record: [ADR-0022](../decisions/0022-multi-replica-reconciliation-workers.md). It holds the observations, the
capacity arithmetic and the limitations. This page says how to reproduce the experiments, how to size a local
multi-worker run, and how to read what the experiments report.

**This page makes no performance claim.** The experiments show that replicas share work safely and that the group
recovers from a membership change. They do not measure throughput, and nothing here says that more workers are
faster. Comparative measurement is Stage 2H.

**Disposable infrastructure only.** `ReplicaScalingIT` starts its own Testcontainers PostgreSQL and Kafka broker, one new
database per experiment. It never uses the compose services or the live `ledgerflow-postgres`. Every worker JVM's
database URL must pass the disposable-database guard before the JVM starts (as in
[`crash-recovery.md`](crash-recovery.md)).

## Reproduce

```sh
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
# The seven experiments only (needs Docker; about 3 minutes after compilation):
./mvnw -B -pl worker -am verify -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false \
       -Dit.test=ReplicaScalingIT -Dfailsafe.failIfNoSpecifiedTests=false
# One configuration, for example three replicas:
./mvnw -B -pl worker -am verify -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false \
       -Dit.test='ReplicaScalingIT#threeReplicas' -Dfailsafe.failIfNoSpecifiedTests=false
# Or as part of everything:
./mvnw -B clean verify
```

The test `everyConfigurationReachesTheSameOrderIndependentFinancialResult` compares the other experiments' results, so it
is skipped (not failed) when run alone or when only some of them ran.

Each experiment prints `[2G evidence]` lines, which Maven writes into the failsafe XML report:

```sh
grep -h -A8 "2G evidence" worker/target/failsafe-reports/TEST-dev.ledgerflow.worker.crash.ReplicaScalingIT.xml
```

## What the experiments do

| Test | Replicas | What it shows |
|---|---|---|
| `oneReplica` | 1 | the baseline: one worker owns all 16 partitions |
| `twoReplicas`, `threeReplicas`, `fourReplicas` | 2, 3, 4 | the same workload on a fresh database; every replica owns partitions and completes work |
| `replicaKilledAtBarrierIsTakenOverBySurvivorsAndReplacedByANewReplica` | 3, then 2, then 3 | a replica parked at a crash barrier and killed with SIGKILL while work keeps arriving; survivors take over its partitions; a replacement joins |
| `everyConfigurationReachesTheSameOrderIndependentFinancialResult` | - | the five runs above end with one and the same order-independent fingerprint |
| `nineConsumersOnTwoTopicsOfEightPartitionsLeaveOneIdle` | 9 consumers, no database | the partition ceiling, with the production consumer configuration |

**Workload** (identical in every configuration; seeded, so the same keys land in the same partitions):
6 tenants of different sizes; 449 notifications; 10 hot invoices (14 payments each, together about 150 % of the
invoice, a third of them accepted before the invoice, two of them repeated under new event ids); exact, partial,
split, over-paid and over-subscribed ordinary invoices; payments before their invoice; one orphan payment per tenant;
repeated business payments. During each run, byte-identical duplicate Kafka deliveries are injected into the topics,
and a copy of every third hot-invoice payment notification is injected into a *different* partition of its topic.

**Processes.** Each worker is the production worker run through the test-only passive entry point `CrashWorkerMain`, which
appends every handled delivery to the replica's own `DeliveryLog`. The relay is the production relay. Every
replica is a separate JVM (`-Xmx256m`) with one consumer thread and 4 database threads (the defaults). The group is
positioned at the end of every partition before the workers start, and the group is stable with every replica
assigned before the first notification is accepted.

**Where each fact comes from**

| Fact | Source |
|---|---|
| members and assignments | the broker (`describeConsumerGroups`: member client ids `reconciler-<name>-0` and their partitions) |
| the same assignment | the worker's own last `assigned [...]` log line (compared for equality with the broker's). These are snapshots taken when the group was stable, not a guarantee of continuous ownership |
| work done by one replica | that replica's delivery log, and its own final `stopped: Snapshot[...]` counters (equality checked) |
| the effect | PostgreSQL: markers, journals, allocations, the order-independent validation and both ledger audits |
| connections | `pg_stat_activity`, sampled while the backlog drains (peak, by application name) |
| memory | `ps -o rss` of each worker after the drain |

## What each experiment asserts

Stable configurations (1 to 4 replicas):
- the group is `STABLE` with exactly the started replicas; every partition (2 topics x 8) has exactly one owner, and
  every replica owns at least one; the broker's and the workers' own account of ownership are equal; the membership
  did not change during the run;
- all 16 partitions hold records of the workload;
- every replica **completed** work (`Completed` > 0) and handled only partitions it owned;
- every notification was completed by exactly one replica, except a misrouted copy, which two replicas may handle at
  the same time; each marker's coordinates are those of a completed delivery; markers = outbox rows;
- every injected same-partition duplicate was completed once and then delivered again as `AlreadyComplete`;
- each replica's `completed` counter equals the count in its own delivery log; nothing quarantined, parked, halted,
  crashed or identity-changed; no offset commit failed;
- the committed offsets carry the unchanged incarnation stamp, are not below where the group started, reach the end of every
  log, and every record of every tenant below them has a marker;
- for each tenant, the order-independent validation (`LedgerValidation`, expectation from the seeded workload
  alone) and both ledger audits are clean; across the database, no cross-tenant allocation, no duplicated
  operation key, at most one allocation per payment, no over-allocated invoice.

Membership change (3 replicas, a killed one, a replacement):
- the victim is parked at the first offset commit, after its database work committed: it has completed work and
  acknowledged none of it (its partitions' committed offsets equal the group's start);
- work keeps arriving, and the survivors keep completing work, while the victim is parked;
- SIGKILL, confirmed (exit 137, no live pid);
- the group becomes stable with two members that own all 16 partitions, including the victim's; every
  notification the victim had completed is delivered again to a survivor as `AlreadyComplete`; every record of
  the victim's partitions was handled by a replica other than the victim;
- a replacement joins; the group is stable again with three members, disjoint ownership of all 16 partitions, and the
  replacement owning some; the replacement completes work;
- then the same final checks as above, with the victim's log included in "completed exactly once".

## Sizing a local multi-worker run

Per worker (all values default, see [`reconciliation-worker.md`](reconciliation-worker.md)):

```
database connections of one worker   = RECON_CONCURRENCY x RECON_PROCESSING_THREADS      (default 1 x 4 = 4)
consumers of one worker              = RECON_CONCURRENCY                                  (1 to 8)
```

Whole system (default pools):

```
connections = workers x CONCURRENCY x PROCESSING_THREADS     reconciliation workers
            + relays x 2 + sweepers x 2 + recovery workers x 2
            + API instances x 10                              (hikari maximum-pool-size, api/application.yaml)
            + a few for Flyway and operators
            <= max_connections - superuser_reserved_connections     (PostgreSQL defaults: 100 - 3 = 97)
```

In the experiments (4 workers, 1 relay), the sampled peak was 16 to 17 against a ceiling of 4 x 4 + 2. `max_connections`
was 100 (the image default; `infra/compose.yaml` does not change it).

Two ceilings, not one, bound useful work:

| Ceiling | Value | Why |
|---|---|---|
| consumers that can own a partition | **8** | each topic has 8 partitions, and the group's `RangeAssignor` assigns each topic on its own: a ninth consumer in the group is idle (measured by the ninth-consumer experiment) |
| records processed at once | **16** | one record per partition at a time (ADR-0018), 2 topics x 8 partitions |

So `workers x CONCURRENCY > 8` adds idle consumers and connections without adding work. `PROCESSING_THREADS` larger than
the partitions a consumer owns adds idle connections. One hot invoice is one key, hence one partition per topic,
hence one record at a time *per topic* for that invoice, however many replicas exist. The scheduler limits one record per partition, not one across the two topics, so an invoice's invoice and payment records can be in flight together; PostgreSQL row locks, the unique operation keys, the markers and the ledger invariants make that safe (ADR-0022 section 5). The partition count is fixed by `LedgerTopics.PARTITIONS`;
raising it re-maps keys and means a new topic incarnation (ADR-0013 and ADR-0017) and is a decision for its own ADR.

JVM memory: the experiments run each worker with `-Xmx256m` (set by `ChildProcess`). Worker resident set sizes after the
drain are in ADR-0022. They are observations, not sizing guidance; the worker holds at most 500 records per consumer
(`MAX_BUFFERED_RECORDS`), a count of records the application retains; it is not a byte or total-memory bound. 4096 bytes is the contract limit on a valid notification payload, not a bound on every raw Kafka record or on the client's buffers. The jar's default entry point sets no heap limit, so a
local multi-worker run should set one explicitly (`java -Xmx256m ...`), as the experiments do.

## Start several workers by hand (local, disposable data only)

> Not executed by Stage 2G. The automated experiments above are the verified path. Use a **throwaway** database and
> broker. Never point extra workers at a database whose contents you want to keep unchanged, because workers reconcile
> whatever is published to the topics.

One worker per terminal, **the same group**, a **different name** each:

```sh
./mvnw -pl worker -am package -DskipTests
export LEDGERFLOW_RECON_GROUP=ledgerflow.reconciliation.v1      # the default; every replica must use the same one
LEDGERFLOW_WORKER_NAME=r1 java -Xmx256m -cp worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar \
     -Dloader.main=dev.ledgerflow.worker.reconciliation.ReconciliationWorkerMain \
     org.springframework.boot.loader.launch.PropertiesLauncher
# the same again with LEDGERFLOW_WORKER_NAME=r2, r3, ...
```

Distinct names matter: they make the Kafka client ids (`reconciler-<name>-<i>`), the thread names and the
`application_name` of the database sessions (`ledgerflow-reconciliation-worker-<name>`) tell the replicas apart. The default name is
`reconciler-<pid>`, which is also distinct.

Look at the group (read-only; the broker container is `ledgerflow-kafka`):

```sh
docker exec ledgerflow-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
       --describe --group ledgerflow.reconciliation.v1 --members --verbose
```

and the database connections of each process:

```sql
SELECT application_name, count(*) FROM pg_stat_activity
 WHERE usename = 'ledgerflow_runtime' GROUP BY 1 ORDER BY 1;
```

Stop a worker with SIGTERM (Ctrl-C): it commits what it handled and leaves the group. A killed worker is replaced after the
**session timeout (30 s)**; the survivors' partitions are not affected in the meantime, but its own make no progress.

## Local processes versus independent machines

What 2G ran is **several processes on one laptop**. They share its CPU, memory, disk and the one Docker VM that runs
PostgreSQL (limited to 2 CPUs and 1 GiB in `infra/compose.yaml`) and the broker. That is one failure domain, and
the replicas compete for the same cores. What the experiments establish is *correctness*: the group, the markers and the
database keys keep the financial effect single when several processes share the work.

Moving a worker to another machine changes things that the experiments did not exercise:

| Aspect | Local processes (tested) | Independent machines (not tested, reasoning only) |
|---|---|---|
| correctness mechanism | consumer group, processed-event markers, database unique keys | the same; none of it depends on co-location |
| leases and `processed_at` | the database's own clock (`now()`) | the same; worker clocks are not used for leases |
| network | loopback | latency and partial failure between worker, broker and database; the existing bounds (connect, socket, statement, request timeouts) apply, and a slow link counts as a failure when it exceeds them |
| database | a few dozen connections | the same arithmetic, but each machine adds its own pool; the connection ceiling is shared and is one primary's |
| ports | every port bound to 127.0.0.1 (project rule) | needs a non-loopback listener and authentication, which this prototype does not have: out of scope (CLAUDE.md, blueprint section 1) |
| failure domain | one | several, so the 30 s session timeout and the leases become the real recovery times |
| capacity | cores of one laptop | cores added, but the partition ceiling (8 consumers) and the database stay the limits |

Nothing in the experiments should be read as a statement about running across machines.

## When something looks wrong

| Observation | Meaning and action |
|---|---|
| a replica's `Completed` is 0 while it owns partitions | no records were published to its partitions (check the per-partition record counts), or the replica is not consuming: look for `UNHEALTHY` and `assigned [` in its log |
| the group never becomes stable | a member is parked or blocked in `poll` (more than `max.poll.interval.ms`, 5 min); check each member's last log lines |
| `revoked` is large on every replica after a join or leave | normal: the `RangeAssignor` rebalances eagerly, so every member revokes and is assigned again; each commits the prefix it handled first |
| survivors do not own the dead worker's partitions | wait for the 30 s session timeout; the dead member is still in the group until then |
| a notification is `Completed` twice | possible only when two replicas handled the same notification at once (a copy in another partition, or a rebalance); the marker and the financial effect are still single, which the final validation checks |

## What not to do
- Do not run these experiments against the compose services or any database you want to keep.
- Do not add replicas beyond the ceilings and call the result scaling.
- Do not compare the figures in these runs with each other as performance: they are single observations from
  correctness experiments, dominated by group join times and the 30 s session timeout.
