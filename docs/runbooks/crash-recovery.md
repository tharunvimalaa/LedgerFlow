# Runbook: crash-recovery experiments (Stage 2F)

Decision record: [ADR-0021](../decisions/0021-process-crash-recovery-experiments.md). The failure matrix, the
measured observations and the limitations are there. This page says how to reproduce the experiments, and how to
read what they leave behind.

**Disposable infrastructure only.** The experiments start their own Testcontainers PostgreSQL and Kafka broker. They
never use the compose services or the live `ledgerflow-postgres`. Every child process's database URL must pass the
disposable-database guard before the child starts.

## Run

```sh
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
# The six experiments only (needs Docker; about 2 to 3 minutes after compilation):
./mvnw -B -pl worker -am verify -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false \
       -Dit.test=CrashRecoveryIT -Dfailsafe.failIfNoSpecifiedTests=false
# Or as part of everything:
./mvnw -B clean verify
```

Each experiment prints one `[2F evidence]` line with:
- the confirmed kill (pid, exit 137, time until the process was gone);
- the pre-crash and post-recovery figures;
- the measured recovery times;
- a financial snapshot.

Find the lines with:

```sh
grep -h "2F evidence" worker/target/failsafe-reports/*CrashRecoveryIT*
```

## What each experiment does

| # | Fault | Mechanism |
|---|---|---|
| S1 | relay killed after its claim, before sending | `CrashRelayMain CLAIMED <barrier>` |
| S2 | relay killed after the Kafka acknowledgment, before marking the row | `CrashRelayMain ACKNOWLEDGED <barrier>`, batch 1 |
| S3 | worker killed after its database commit, before its offset commit | `CrashWorkerMain <log> before-commit <barrier>` |
| S4 | recovery worker killed after a successful redrive, before `RECOVERED` | `CrashRecoveryWorkerMain <barrier>` |
| S5 | broker stopped and started with its storage kept, one published notification held unfinished | `CrashWorkerMain <log> hold /billing/<ref> <barrier> <release>` holds that invoice's records before processing; `docker stop` / `docker start` of the same container (fixed loopback port); the test then creates the release file |
| S6 | PostgreSQL unreachable for the worker | loopback TCP proxy `outage()` / `restore()` |

The `Crash*Main` classes are **test sources**: they are not in the packaged jar, and no production entry point has a
crash switch. Each one runs the production component with its existing fault hook. At the window it writes a barrier
file (`key=value` evidence, renamed into place atomically) and parks until the test kills it.

## Test-sensitivity checks (how they were done)
ADR-0021 records three mutations (M1 to M3) and their results. To repeat one:
1. Copy the production file somewhere outside the repository.
2. Make the single change.
3. Run only the targeted experiments, for example `-Dit.test='CrashRecoveryIT#aTemporaryDatabaseOutage*'`.
4. Copy the file back, then check `cmp` against the copy and `git diff 7f659b5 -- <file>`. Both must show nothing.

Never commit a mutation, and never run one against anything but the experiments' disposable infrastructure.

## Reading the evidence by hand
When a run fails, the failsafe report holds the last 40 lines of each child. The databases are dropped and the
broker is removed after the run. To inspect a state, stop a test under a debugger after its barrier and query the
experiment's database (`relay_<pid>_<n>` on the Testcontainers port), using the queries of the other runbooks:
- leases: [`outbox-relay.md`](outbox-relay.md);
- markers and offsets: [`reconciliation-worker.md`](reconciliation-worker.md);
- recovery state and history: [`recovery-worker.md`](recovery-worker.md).

## What the experiments mean for operations
The table pairs each crash with what an operator does. Each row comes from one experiment's observations.

| Event | What happens | Operator action |
|---|---|---|
| Relay dies after claiming rows | The rows stay leased until `LEDGERFLOW_OUTBOX_LEASE_MS` expires, then any relay publishes them. Publication is delayed by up to one lease | none; keep a relay running |
| Relay dies after Kafka acknowledged | The row is published again after its lease expires, with the same event id and bytes. The worker finds it complete (`AlreadyComplete`) | none; duplicates in Kafka are expected |
| Worker dies before its offset commit | The replacement, once the dead member's session has timed out (30 s), receives the uncommitted records again and finds them complete | none; expect a takeover delay of about the session timeout |
| Recovery worker dies before recording `RECOVERED` | The item stays `LEASED` until the lease expires; the next worker claims it and records `ALREADY_COMPLETE` from the marker | none |
| Broker restarted, storage kept | Acceptance continues; the relay retries; clients reconnect; nothing is lost or applied twice | wait for the broker to answer, then check that the backlog drains |
| Broker storage lost | **Not covered**: unconsumed notifications are gone. The sweeper ([`recovery-sweeper.md`](recovery-sweeper.md)) reconciles their payments from PostgreSQL | run the sweeper; recreate topics as in the worker runbook |
| Database unreachable to the worker | Nothing is acknowledged, marked, parked or quarantined. Delivery attempts fail and back off, and processing resumes when the database returns | restore the database; watch the `not acknowledged, retrying` lines stop |

## What not to do
- Do not run these experiments against the compose services or any database you want to keep.
- Do not read the recovery times as performance figures. They are set by the configured leases and by the session
  timeout.
- Do not read S5 as high availability: there is one broker and no replication.
