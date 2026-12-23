# LedgerFlow progress log

## Stage 3: product and observability (started 2026-12-21)

### Public release v0.1.0 (2026-12-23)
- Repository made public under the MIT license, full history preserved (no rewrite, no force-push): https://github.com/tharunvimalaa/LedgerFlow
- Static demonstration deployed with GitHub Pages from the manual `pages` workflow (captured application output, no live backend, no script): https://tharunvimalaa.github.io/LedgerFlow/
- Release: https://github.com/tharunvimalaa/LedgerFlow/releases/tag/v0.1.0
- Verified without authentication: repository page, README (the Mermaid diagram and the hero image are present in the served page), LICENSE, every `docs/` link and image the README references (HTTP 200), the Pages site and all of its images.
- Last CI before release: run 51284206887 on `b0ba8f6`, both jobs green (Maven and LedgerSim, no rerun).
- No paid service, no backend hosting, no performance or production change. Stage 4 is not started. Open for Stage 4: the Kafka `MESSAGE_TOO_LARGE` warning and the ADR-0018 fairness limit.

### First GitHub CI run (2026-12-22/23): findings and fixes
All test-code defects; no production code changed. The Python job exceeded its 15-minute limit because the LedgerSim fake API
did not disable Nagle's algorithm (about 40 ms per request on Linux; 41 s after the fix). `OutboxPublisherIT` failed on keyless
records written by other ITs to the shared broker (reproduced locally with reverse failsafe order, fixed in three readers).
`ParkedRecoveryIT.infrastructureFailuresNeverUseTheBusinessBudget` assumed one attempt per pass with a 10 ms backoff (now `claimBatch` 1).
`ConsumerSchedulingTest.backpressureKeeps...` failed once in CI and could not be reproduced in about 470 runs; the likely cause is two
consecutive five-record fetches of one partition filling the twelve-record bound before the second partition received a record
(the test supplied 60 records for P0 up front and the mock's fetch rotation depends on the poll count). The test now supplies one
record per partition first and waits for both gates; a new test demonstrates the consecutive-fetch case deterministically and that the
scheduler resumes and drains once the blocked record completes. The fairness limit is recorded in ADR-0018; the scheduler is unchanged.
Whether this was the actual cause of the CI failure is not proven.

### Stage 3E: demo experience and portfolio readiness (2026-12-28), conditionally approved; corrections applied, at the final review gate
Decision record: [ADR-0029](decisions/0029-demo-dataset-and-reproducible-demonstration.md) (accepted). Walkthrough: [`demo.md`](demo.md). Release review and licence
recommendation: [`release-readiness.md`](release-readiness.md). **Nothing is committed, pushed or deployed; no remote exists.** (The MIT `LICENSE` was added in the final corrections below.) No production code,
financial logic, migration (V1 to V10 unchanged), benchmark or live-database change. The live container `ledgerflow-postgres` was verified unchanged by every stack
run (fingerprint before and after), and no test container, network or volume was left behind.

**Built.**
- 3E.1: `ledgersim/ledgersim/demo.py` and `generate-demo`; 191 deliveries (demo-a 130, demo-b 61; 88 invoice requests, 103 payment events; 84 unique invoices,
  86 unique payments, 74 allocations, 244 journals), covering paid, instalment-paid, partly paid, unpaid, overpaid, missing and unqualified references, orphan payments,
  payment-before-invoice, six duplicate/conflict kinds and cross-tenant cases; committed in `deploy/demo/dataset/`; a recovery batch of 5 late payments. `Workload`
  gained optional `tenant_names` (no existing hash or generator version changed). 8 new unit tests; LedgerSim now has 93 tests, all passing.
- 3E.2: `deploy/compose.demo.yaml` (profile `demo`, service `demo-seed`, digest-pinned `python:3.14.6-slim`, gateway namespace, no ports, read-only mounts) and
  `deploy/demo/demo.py` (`seed`, `status`, `verify`, `recovery-batch`), fail-closed. `PortableDeploymentFilesTest` gained one guard (11 tests pass).
- 3E.3: `deploy/test/demotest.py` (scenarios `guards`, `sync`, `distributed`) and the walkthrough in `demo.md`.
- 3E.4: `deploy/test/demo_capture.py` + `.cjs` (screenshots, API snapshots; raw capture of 33 images in the ignored `deploy/test/out/screenshots/`), 11 curated images in `docs/demo-site/img/`, and the static page `docs/demo-site/` (built by `build.py`).
- 3E.5: README rewritten, Blueprint section 3E added, `docs/release-readiness.md`.

**Results (actual).**
- First run: `python3 -I deploy/test/demotest.py all`: PASS, 237 checks, rc 0 (superseded by the 247-check run in the final corrections; the figures below are from that first run), live database untouched, no leftovers ([`deployment-results/3e-demotest.json`](deployment-results/3e-demotest.json)).
  - guards: default start is empty; seeder refused a foreign project name, a similar name, a remote target, a recovery batch before seeding, and seeding over foreign data, each
    with nothing sent and no row changed.
  - sync: seed 191 deliveries in about 1.2 s (the seed command took 8.0 s including container start), 184 ok + 7 expected conflicts, 0 mismatches; SQL derivation, ledger totals
    (REVENUE credits = invoiced, CASH debits = received, AR and unapplied nets), one journal per effect, 14-check audit clean; a second seed sent nothing; re-sending all 191
    deliveries (87 replayed, 7 rejected) changed no row count and not the cash total; the recovery batch twice changed nothing the second time; tenant isolation and the exception
    queue verified.
  - distributed (2 workers, monitoring overlays): same checks under the order-independent `async` comparison; re-send 184 replayed + 7 rejected, no change in any count including the
    outbox. **A.** workers stopped, sweeper running: payments first seen pending after 4.4 s, reconciled after 7.0 s (timed from the start of the delivery command, container start-up
    included), zero worker markers for the batch, sweeper log `sweep pass=... examined=3 outcomes={MATCHED=3}`. **B.** workers and sweeper stopped: 2 payments stayed
    `PENDING_EVALUATION` for all 8 samples (about 30 s), 2 published-not-processed, Prometheus Kafka offset distance 2, sweeper target down; restart to drained in 19.8 s;
    end state equals the expectation, audit clean, no duplicate marker or allocation, a full re-send afterwards changed nothing.
- `python3 -m unittest discover -s tests` (LedgerSim): 93 tests OK. `./mvnw -B -o -pl events test -Dtest=PortableDeploymentFilesTest`: 11 tests OK. `monitortest.py static`: pass.
- `./mvnw verify` and `stacktest.py all` were **not** re-run: no production Java, compose base file or migration changed in this stage (the only Java change is the new guard test).

**Observations and limits (honest).**
- Timings are single runs on one laptop and are not benchmarks. `demotest` asserts that the sweeper reconciled, not how fast.
- After a restart the sweeper may reconcile before a worker does (observed: allocation 3 s before the worker's marker); both are safe by design.
- During the large distributed seed the outbox relay logged Kafka `MESSAGE_TOO_LARGE ... splitting and retrying` warnings. No loss was observed and every check passed. **Cause not established**; a Stage 4 investigation (see the final corrections).
- The static page and screenshots show demonstration data from one run; the evidence for failure timing is the test report. Distributed tracing does not exist and is not claimed.
- The Blueprint's Stage 3 "selected traces" and five discovery conversations remain not done.


**Final corrections (conditional approval, 2026-12-28), all applied.**
1. *Docker commands.* `docs/demo.md` ("Stop, and reset") and the README now give the real `-f` file lists for both modes and separate `stop`/`down` (data kept) from `down -v` (destructive, this project's volumes only; the development database is a different project). The seeder's refusal message no longer prints a command without files.
2. *Seeder isolation.* The claims "can reach only the gateway" and "no route to the internet" were wrong: the seeder joins `netns`, which is on `edge` and `backend`. Compose comments, `demo.py`, ADR-0029 and `deployment.md` now say it is not network isolation and list the real safeguards (loopback-only target in code, project and state checks, no credentials, no published port, unprivileged, read-only, no capabilities, read-only mounts, no Docker socket).
3. *Recovery-batch safety.* `seed`, `verify` and `recovery-batch` now require identity, not counts: every invoice and payment of a demo tenant must match the dataset by source, reference, amount and the invoice a payment names (`holds_exactly`). New regression scenario `lookalike`: the demo posted with every amount +1 cent has exactly the demo's counts (demo-a 57/58/63, demo-b 27/28/30); `seed` and `recovery-batch` both exit 2 with "nothing was sent", `verify` exits 1, and no row or amount changed.
4. *Kafka warning.* Recorded as a Stage 4 investigation (ADR-0029, README, release-readiness). Hypothesis only: producer batching versus the 4096-byte topic `max.message.bytes`. Root cause **not** confirmed; no Kafka setting or production code changed.
5. *Screenshots.* One copy: `docs/demo-site/img/` (11 desktop and mobile images), used by the static demonstration and the README; `docs/screenshots/` was removed (it was never committed) and the raw capture now goes to the ignored scratch directory.
6. *Licence.* MIT, `Copyright (c) 2026 Tharun Vimalaadhithan`: `LICENSE` added; README and release-readiness updated.
7. *Publication safety.* All 28 commits (one branch, no tags, stashes or remote) were scanned for private keys, platform tokens, credential-like values, personal paths and risky paths, large blobs and commit messages: nothing found beyond the documented local-only default passwords. The author name and email in metadata are published with the owner's approval; **history was not rewritten**. Details in `release-readiness.md`.
8. *Accuracy.* README benchmark figures re-checked against both reports; the sentence "steady-state throughput is at least 250 events/s" was replaced by "200/s sustained in 3 of 3 trials, 250/s in 2 of 3"; LedgerSim README test count corrected to 93.

**Verification after the corrections.**
- `python3 -I deploy/test/demotest.py all`: guards, lookalike, sync, distributed all PASS, **247 checks**, rc 0, live database untouched, no leftovers ([`deployment-results/3e-demotest.json`](deployment-results/3e-demotest.json)). Distributed failure walkthrough in this run: workers stopped, sweeper running: first seen pending after 4.4 s, reconciled after 6.5 s, zero worker markers for the batch; workers and sweeper stopped: 2 payments pending in all 8 samples (about 33 s), Kafka offset distance 2, sweeper target down; restart to drained in 20.1 s; end state equal to the expectation, ledger audit clean, a full re-send afterwards (184 replayed, 7 rejected) changed no count.
- LedgerSim 93 tests, `PortableDeploymentFilesTest` 11 tests, `monitortest.py static`: re-run results in the report below. `./mvnw verify` not re-run: no production Java changed.
- README, `demo.md`, `release-readiness.md`, `deployment.md`, ledgersim README and ADR-0029 links, and every `src`/`href` of the static page, resolve; the page has no script and no external reference.

**Next:** the final review gate. Any commit, remote, push or hosting of the static demo is a separate request; the proposed procedure is in `release-readiness.md`.

### Stage 3D.1: optional Prometheus, Grafana, dashboards and alert rules (2026-12-26; review corrections 2026-12-27), accepted
Decision record: [ADR-0028](decisions/0028-monitoring-stack.md). Reference: [`monitoring.md`](monitoring.md). Runbook:
[`runbooks/monitoring.md`](runbooks/monitoring.md). Nothing is committed or pushed. No service, financial logic, migration
(V1 to V10 unchanged), benchmark or live-database change; the live container `ledgerflow-postgres` was verified unchanged by
every stack run, and no test container, network or volume was left behind.

**Built.** An optional overlay (`deploy/compose.monitoring.yaml`, `compose.monitoring-distributed.yaml`) with Prometheus
`v3.5.0` (`sha256:63805ebb8d2b3920190daf1cb14a60871b16fd38bed42b857a3182bc621f4996`, internal network only, no host port,
bounded retention) and Grafana `12.1.1` (`sha256:a1701c2180249361737a99a01bc770db39381640e4d631825d38ff4535efa47d`,
`127.0.0.1:13000` only, login required); API and worker targets (every replica, by Docker DNS); 31 alert rules in two
files; three generated, provisioned, read-only dashboards (Overview, Workers, API and JVM). No Alertmanager (no receiver
exists).

**Semantics, and how each was checked.**
- *Unknown is not zero*: every threshold alert has an "unobserved" sibling (promtool tests: NaN never fires the
  threshold alert, does fire the unobserved one; a missing worker role fires). Panels map NaN to Unknown and absent series
  to No data; value panels use `last` and gaps are not bridged. Live: during a Kafka outage the offset distance was NaN,
  not 0, and the API-down case left the gauges absent.
- *Counter resets*: counters are only read through `rate()`/`increase()` (static test over every rule and panel). Live: a
  restarted reconciliation worker took the raw sum from 19 to 8 while `increase()` stayed non-negative and no failure or
  liveness alert fired; promtool tests show a reset is not a burst and a later real failure still fires.
- *Capped observations*: capped flags have their own stat panels and alerts, and descriptions say "at least". Unit-tested
  for the outbox cap; **no live test drives a count to the 10 000 cap** (that is covered by the 3D.0 persistence tests).

**Evidence** (this machine, macOS arm64, Docker Desktop; reports `docs/deployment-results/3d1-monitortest-all.json`,
`3d1-stacktest-all.json`):
- `promtool check config/rules` and `test rules`: pass (both configs, both rule files, and the rule and tile unit-test files `api_test.yml`, `pipeline_test.yml`, `tiles_test.yml`).
- `python3 -I deploy/test/monitortest.py all`: static, sync and distributed pass, 286 checks, 0 failures (after the review corrections below; 181 before them). Distributed: 8
  targets up including 2 reconciliation replicas, 31 rules healthy, Prometheus effect counters equal the SQL counts (9
  invoices, 9 payments, 8 allocations) and notifications completed equal the processed markers (19) for a known workload with
  no restart in the window; every one of the 60 dashboard expressions executes and every metric name used exists; only the
  gateway and Grafana publish host ports, both on 127.0.0.1; provisioned dashboards cannot be overwritten through the API;
  the ledger audit and database guards pass afterwards.
- `python3 -I deploy/test/stacktest.py all` (regression of the stack without the overlay): exit 0, 345 checks, 0 failures,
  live database untouched, nothing left over.
- `PortableDeploymentFilesTest` has a new guard for the overlay (10 tests, pass).
- Browser check: Playwright Chromium screenshots of the three dashboards on a healthy stack and during a Kafka outage, read by
  eye (not committed, no automated visual regression).

**Problems found and fixed during the stage.**
1. The screenshot showed two real defects that the API-level tests did not: stat and legend panels used `lastNotNull`, so
   during the Kafka outage the legend still showed the pre-outage 0 instead of NaN (an unknown shown as zero), and tiles
   printed their query text. Fixed (`last`, value-only text), regenerated, re-screenshotted, and the full `monitortest all`
   re-run on the corrected dashboards.
2. The 5xx-share panel showed No data on a healthy API; it now reads 0 when requests were served and none failed, and stays a
   gap when there were no requests.
3. In the first full `./mvnw verify`, `RecoveryWorkerIT.theWorkerRecoversParkedNotificationsOnItsOwnAndStopsCleanly` failed
   once (`worker.total(RECOVERED)` was 0 where 3 was expected) although the database, allocations and the worker's own log all
   showed 3 recoveries. The test waited for the rows to read RECOVERED and then read a counter that is added when the pass
   ends (`RecoveryWorker.java`, after the item commits), a window of milliseconds. Production code was not changed in this
   stage and that ordering predates it; passed 3 of 3 reruns in isolation. The test now waits for the counter too (a test-only
   change). This is a pre-existing intermittent race, reported rather than hidden.

**Review corrections (2026-12-27), conditional approval.**
1. *Stale observations.* `ledgerflow_pipeline_observation_up` and `ledgerflow_kafka_lag_observation_up` describe the last attempt and
   can stay 1 while the guarded gauges have already turned NaN (data older than 3 intervals). `ApiPipelineObservationUnavailable` and
   `KafkaObservationUnavailable` now also fire when `age_seconds` exceeds the limit (45 s API; 50 s Kafka = 3 x 15 s + 5 s), when the age
   is NaN, or when the metrics are missing from a target that is up. The "Database observation" and "Kafka observation" tiles are
   tri-state: Observed, STALE, FAILED, Unknown. Promtool regression tests: stale with `up` 1 fires (and does not before the limit),
   exactly at the limit is fresh, a recovered observation clears, `up` 1 with NaN age fires, a target with no metrics fires, and the
   tile expressions give 1 / 2 / 0 / NaN as intended (`tests/tiles_test.yml`; NaN is asserted by selecting `x != x`, because promtool
   cannot compare NaN samples). A static test ties both limits to the real configuration (compose interval and timeout; the API
   observer's default interval). **Not tested live:** a stale-but-still-scraped observer cannot be produced without changing or
   freezing application code (pausing a container makes the scrape fail instead), so that case rests on the promtool tests.
2. *No data versus an observed zero.* "Workers not live", "Workers not ready" and "Targets down" now read `count(bad) or (count(all) * 0)`;
   "Alerts firing/pending" use `sum(prometheus_rule_group_rules) * 0`; none uses `or vector(0)` (a static test rejects it, except the 5xx
   share, which is 0 only when requests were served). A "Workers reporting" tile was added. Live: in the synchronous stack the worker tiles
   are No data, in the distributed stack they read observed zeros and 6 reporting workers, and during the Kafka outage the Kafka tile
   reads FAILED. The panel queries of every dashboard still execute.
3. *Replica discovery limit documented* (ADR-0028, `monitoring.md`, runbook): DNS discovery finds only existing replicas, so a role
   with none is detected (`WorkerRoleMissing`) but a single missing replica of several is not, because the desired count lives in
   `--scale`, not in anything Prometheus can see. No rule was added for it.
4. `RecoveryWorkerIT` timing correction approved as is. No Java changed in this round, so the full Maven suite was not repeated; its last
   full pass (22 min 50 s) stands.

**Not verified / limits.** Thresholds are starting values for a synthetic stack, not measured SLOs. Nothing notifies anyone.
Rule behaviour on the real stack was exercised for the Kafka-outage, API-outage, worker-restart and healthy cases only;
other alerts are covered by promtool unit tests on synthetic series. Browser checks were done on a desktop viewport only.
Full Maven verification: `./mvnw -B -o verify` BUILD SUCCESS in 22 min 50 s (all five modules; the first attempt failed on the test race above and, as the reactor stopped at the worker module, did not reach the API module, so it was repeated in full after the test fix).

### Stage 3D.0: service instrumentation and operational health (2026-12-25; review corrections 2026-12-26)
Decision record: [ADR-0027](decisions/0027-service-instrumentation-and-operational-health.md). Conditionally approved; the four corrections below are applied and verified, and the work is committed locally (not pushed).
Metric contract: [`metrics.md`](metrics.md). Runbook: [`runbooks/observability.md`](runbooks/observability.md). Nothing is
committed or pushed. The live database (`ledgerflow-postgres`) was not touched: every test ran in disposable
`ledgerflow-st-*` projects or Testcontainers, and each stack run verified the live container unchanged and no leftover
container, network or volume. No migration was added (the checksums of V1 to V10 are unchanged). No Grafana, Prometheus
or dashboard was installed, and no benchmark was run.

#### What was added
- **Workers** (relay, reconciliation worker, sweeper, recovery worker) and a new **read-only lag exporter** serve
  `/metrics`, `/health/live` and `/health/ready` on port 9400 of the internal `backend` network, from a small JDK
  `HttpServer` (three routes, read-only). Existing counters are bound as function counters; loops got heartbeat and timing
  hooks that are no-ops until installed.
- **API**: acknowledgement counters (`created` / `replayed` / `conflict`), a committed-effect counter, and a cached, bounded
  pipeline observer (outbox backlog capped at 10 000, oldest-due age, unresolved recovery state) sampled every 15 s.
- **Committed effects** are counted by a post-commit hook in the three persistence services, so "the API acknowledged",
  "a worker completed a notification" and "a financial effect committed" are three separate series.
- **Gateway**: a second, internal-only listener (9091, private ranges only, `GET /actuator/prometheus` only). The public
  listener is unchanged and still answers that path with 404. Compose publishes nothing new.
- **Health**: liveness is progress (every loop beats on idle rounds too), readiness adds start-up, shutdown and
  fresh dependency evidence. Container healthchecks use liveness, so an outage cannot cause restarts.

#### Verification
| Check | Result |
|---|---|
| `./mvnw -B -o verify` (Docker), after the corrections | BUILD SUCCESS, 19 min 0 s; 0 failures and 0 errors in every unit and integration phase, including `OpsHealthTest` (6), `LagMetricsTest` (5), `OpsRuntimeTest` (10), `CommittedEffectsTest` (3), `CommittedEffectsIT` (4), `OperationalStateIT` (4), `ParkedRecoveryIT` (19, with the new recovery-cap test) and `PortableDeploymentFilesTest` (9) |
| `python3 -I deploy/test/stacktest.py all`, after the corrections | exit 0; 5 scenarios pass (preflight, sync, distributed, **observability**, gates); 345 checks ok, 0 failed; live database untouched; no leftover resource. Report: [`deployment-results/3d0-stacktest-all.json`](deployment-results/3d0-stacktest-all.json) |
| `python3 -I deploy/test/uitest.py all` (regression, before the corrections; they changed no gateway or frontend file) | sync 65 passed, distributed 66 passed, 0 unexpected, 0 flaky. The skips (5 and 4) are the designed mode and mobile skips plus the 2 screenshot tests that run only with `--screens`; the Stage 3C record (67 and 68) was taken with screenshots on |

#### Metric accuracy against a known synthetic workload (observability scenario, 2 replicas, from the report)
| Measured by metrics | SQL | Result |
|---|---|---|
| Effect counters grew by invoice_issued 9, payment_received 9, allocation 8 (summed over API and workers) | 9 invoices, 9 payments, 8 allocations | exact |
| API acknowledgements: 9 invoices created, 9 payments created, 2 payments replayed | the workload's 2 replay/duplicate deliveries | exact |
| `notifications_total{completed}` over both replicas: 7 + 12 = 19 | 19 processed markers | exact |
| `outbox_rows_total{published}` summed | `PUBLISHED` outbox rows | exact |
| Outbox backlog gauge while the relay was stopped: 6, oldest due 14.7 s | 6 `PENDING` rows | exact count; the age is transaction-start based |
| Kafka offset distance while the workers were stopped: invoice 5, payment 6 | 5 and 6 published rows since the stop | equal in this controlled case (a proxy, see corrections) |
| After a worker restart: its `completed` counter was 0; a new workload (7 invoices, 7 payments, 6 allocations) counted exactly | the same SQL counts | exact |

Idle: 6 worker processes live and ready, consumers still polling (52 to 136 polls in 20 s across both replicas), 0
notifications counted. **Outages**: with Kafka stopped, every worker stayed live and the relay became not ready, lag was
`NaN` (not 0), the API still accepted an invoice (201), and no container restarted; with PostgreSQL stopped, workers
stayed live and became not ready, the API's pipeline gauges were `NaN`, no container restarted; everything recovered and
drained. Cardinality: no identifier-like label name, no UUID-valued label, and no tenant, reference, payload or credential
text in any process's exposition; at most 800 series per process (checked).

#### Review corrections (conditional approval, 2026-12-26)
| # | Correction | What changed | Tests |
|---|---|---|---|
| 1 | Committed-effect counters | Documented everywhere (`CommittedEffects`, `metrics.md` rule 1, ADR-0027 decision 1, runbook) as best-effort post-commit telemetry: a crash after the commit and before the increment, or before a scrape, loses the count; a restart resets it; a metric total may be lower than the database, never higher; money is never computed from it. The earlier "exact" wording is now qualified as "in a controlled run, no crash". | docs only (the existing SQL comparisons stand, under those conditions) |
| 2 | Readiness | A dependency never observed, failed, or last seen successful more than a bounded limit ago (3 probe intervals plus 10 s; the lag exporter 3 intervals plus its timeout) is not ready (`UNKNOWN`, `DOWN`, `STALE`). `ledgerflow_dependency_up` is `NaN` while unknown or stale. Liveness still ignores every dependency state. | `OpsHealthTest` (startup, stale, recovery from stale and from down, one stale among several, bounded limit, liveness independent of unknown, down and stale), `OpsRuntimeTest`, `LagMetricsTest` (stale becomes unready) |
| 3 | Bounded database observations | Every `OperationalState` count (outbox pending and each of the three recovery statuses) stops at a cap (10 000, configurable 1 to 1 000 000) with an explicit `*_capped` indicator (`ledgerflow_recovery_state_capped{status}` is new). Removed the claims of index-only scans, constant cost and zero overhead: no plan was inspected or timed under a large backlog. The observer now exports its own duration, `ledgerflow_pipeline_observation_seconds`. | `OperationalStateIT` (caps and flags, invalid caps, writes nothing), `ParkedRecoveryIT.operationalStateCountsUnresolvedRecoveryWithExplicitCaps` |
| 4 | Kafka lag | Renamed `ledgerflow_kafka_consumer_lag_records` to `ledgerflow_kafka_consumer_offset_distance` and described it as a backlog proxy, not a record count. A topic's distance is `NaN`, never a clamped 0, if any partition's committed offset is beyond the log end (regression), stamped for another incarnation, unstamped or halted; new gauges `partitions_unverified` and `partitions_offset_regressed`. | `LagMetricsTest` (trusted group, regression, other stamp, no stamp, halted, failed then restored, stale) and the stack scenario's outage check |

Not changed: financial logic, migrations, the live database, and anything for 3D.1.

#### Defects found by the tests and fixed
- The lag exporter and the API observer kept reporting the last good value after a failed observation (still inside the
  freshness window). They now report `NaN` as soon as the latest attempt fails, with the age gauge showing how stale.
- A metric label named `event` collided with the identifier-label rule; renamed `condition`.
- The lag exporter logged no clean-stop line, unlike every other service; added.
- A first cut of the pipeline observer counted parked notifications not yet enrolled with an anti-join that cannot be
  bounded without a new index. Removed rather than adding a migration.
- The review found the remaining unbounded count (recovery states), the not-ready-only-when-DOWN readiness rule and
  the clamped lag; see the corrections above.

#### Limitations
- Counters are per process and reset on restart (by design; use `rate`/`increase`). The cluster total is a sum.
- No global "payments awaiting reconciliation" gauge (no cheap, honest source without a new index); the sweeper's last pass
  and the Kafka lag stand in. The API's pipeline gauges describe the shared database, so with several API replicas take `max`.
- A 9091 request from any container on the compose networks is allowed (private ranges): fine for this local stack, not an
  authenticated boundary. Docker never restarts an unhealthy container, and nothing here adds an auto-healer.
- Metrics were exercised on the arm64 stack only; the amd64 emulated run was not repeated for this stage.
- Not done, on purpose: Prometheus, Grafana, dashboards and alert rules (Stage 3D.1); no benchmark.

### Stage 3C: operations console (2026-12-23; review corrections 2026-12-24), accepted
Decision record: [ADR-0026](decisions/0026-operations-console.md) (accepted). Architecture:
[`architecture.md`](architecture.md#stage-3c-the-operations-console-accepted). Committed locally, not pushed. The live
database (`ledgerflow-postgres`) was not touched: every browser and stack test ran in disposable `ledgerflow-st-*`
projects, and each run verified the live container unchanged and no leftover container, network or volume. No backend
code changed, so `./mvnw verify` was not rerun.

#### Verification (after the review corrections)
| Check | Result |
|---|---|
| `tsc -b` (strict) and `eslint .` | clean |
| Vitest | 29 passed (7 files: money, time, ids, API client, paging, refresh policy and backoff, unsafe numbers) |
| Production build | 453 kB JS (139 kB gzip), 25 kB CSS |
| Reproducible image | two `--no-cache` builds gave identical asset hashes (checked before the review corrections; the build recipe did not change) |
| Browser suite, synchronous stack | 67 passed, 0 failed, 0 flaky, 3 skipped (the skips are the distributed-only tests) |
| Browser suite, distributed stack | 68 passed, 0 failed, 0 flaky, 2 skipped (the skips are the synchronous-only tests), including the worker stop and start drain test |
| `stacktest.py all` | exit 0, 198 checks ok, no failure. It ran before the final reference-column CSS change; the gateway configuration and image recipe were not touched by that change, only the built assets |
| axe (WCAG 2 A/AA) | no violations on 9 screens, desktop and mobile |

The browser suite covers exact large amounts (up to 2^63-1 and 2^53+1), tenant isolation, filter and tenant changes
resetting pagination, journal drill-down through real timelines, empty, error, outage and stale states, polling that
never overlaps, pause, and asynchronous reconciliation. Expected figures come from SQL, not from the API.

#### Review corrections (conditional approval, 2026-12-24)
| # | Correction | What changed | Test |
|---|---|---|---|
| 1 | Freshness labels and pause | A view that does not refresh itself (a deeper list page, a journal) says "Not refreshed automatically" and why, never "Live". Pausing stops the interval, the window-focus refresh and the reconnect refresh. Every view has a Refresh button that works while paused. Journals and delivery lookups no longer refetch on focus. | `queries.test.tsx` (pause gates all three); e2e: paused page fires no request on visibility, focus, offline or online, and Refresh still fetches once; deep page and journal labels, no polling |
| 2 | Timeline polling | A timeline refreshes by itself only while one page is loaded (an infinite query re-reads every loaded page). With more pages loaded, automatic refresh is off, the header says so, and "Refresh from start" re-reads page one and drops the rest. The misleading comment in `queries.ts` is corrected. | e2e with two staged pages: no request after 13 s and a focus event; the refresh reads the first page only |
| 3 | Backoff | Consecutive failures, counted from the last success, not the lifetime `errorUpdateCount`. A success restores 10 s. Found while testing: a retry of a query that never had data reports `pending`, and the counter must not treat that as recovery. | `queries.test.tsx`: fail, fail, succeed (10 s), fail (20 s again), and the pending case |
| 4 | Evidence accuracy | "Show raw JSON" is now "Show parsed JSON" with a note that it is not the original bytes. Any number from 2^53, any fraction and any `*_minor` that arrives as a number is flagged in red, in the tree and in a summary. Lossless raw text was not attempted (it needs a custom JSON reader; amounts are strings). | `unsafe-numbers.test.ts`; e2e splices a literal 9007199254740993 into the response |
| 5 | Reference columns | A typical `source/reference` stays on one line in desktop tables; only a pair over 40 characters wraps, in a 36-character cell. Wrapping uses `break-word`, which does not shrink the column, so the table scrolls horizontally instead of squeezing a reference into `PAY-` / `A-0001`. Mobile cards still break anywhere. | screenshots; mobile overflow, card and touch-target tests unchanged and passing |
| 6 | Documentation | Failed-run cause recorded as unconfirmed (below). `architecture.md` has the console architecture. Screenshot inventory corrected (below). | n/a |
| 7 | Screenshots | JPEG at quality 80, long lists cut after the first screens, distributed mode keeps only four representative screens. 19 MB became 4.9 MB. The oversized-money fixtures stay in the tests; realistic business-looking data for presentation screenshots is deferred to Stage 3E. | n/a |

#### The failed distributed run: cause unconfirmed
During the first full verification, a combined `all` run took 30 minutes and failed 6 distributed tests (timeouts, and
one `docker` call that timed out). The laptop was on battery power at the time. Battery power or a host stall are
plausible explanations; **neither was established**, and no code cause was found. The same distributed suite, rerun
alone on AC power, passed 65 of 65 in 2.4 minutes, and the suites have since passed on every run (two more full runs).
I changed nothing in response to that failure, so this is not a fix. If it recurs, the first step is to capture
`docker` and host timings during the run.

#### Screenshot inventory (corrected)
`docs/ui-screenshots/sync/`: 10 desktop and 10 mobile JPEGs (overview, invoices, invoice detail, payments, payment
detail, exceptions with evidence, ledger home, ledger record, journal, operations). `docs/ui-screenshots/distributed/`:
4 desktop and 4 mobile JPEGs (overview, payment detail, exceptions, operations). An earlier note called the
distributed set desktop-only and listed 8 files; that was wrong. The data is the synthetic test workload, including
amounts up to 2^63-1, so the pictures are for review, not presentation.

Defects the tests found and fixed along the way: the dialog scroll lock violated the CSP (fixed with a per-request
nonce instead of `unsafe-inline`); returning to earlier filters resurrected a stale cursor (paging state is now reset,
with a regression test); unlabelled scrollable tables were not keyboard reachable; links inside text relied on colour
alone; dialog focus did not return to its button; mobile journal and evidence tables were clipped.

Known limitations: the tenant list comes from configuration (no tenant endpoint); search is exact match only; there is
no journal list; no time series, throughput or worker-health figures (the API has none); evidence numbers from 2^53 are
flagged, not recovered (the original digits are lost once the browser parses them); percent bars are floored display
proportions; a timeline with several pages is refreshed only on request; the Vite dev proxy has no CSP; Chromium only,
verified on arm64 macOS; selection of a tenant is scope, not authentication.

### Stage 3B: dashboard backend and product-facing API readiness (2026-12-22; review corrections 2026-12-23), accepted
Decision record: [ADR-0025](decisions/0025-dashboard-read-model-and-processing-status.md). API guide:
[`api/README.md`](api/README.md). Nothing committed or pushed; the frontend was not started in this stage (see Stage 3C). The live database was not
touched (no migration was added; V8 to V10 were not applied to it; all checks ran on disposable Testcontainers
databases).

#### Review corrections (conditional approval, 2026-12-23)
| # | Correction | What changed | Test |
|---|---|---|---|
| 1 | Cursor length | `Paging.scope` digests tenant, filters and order (SHA-256, length-prefixed); used by the payment list and timeline, invoice list and timeline | `PaymentReadApiIT.cursorsStayBoundedAndWorkWithLongTenantsAndEveryLongFilter`: 63-character (maximum) tenant, maximum-length source and references, every filter, `limit=1`, three matches walked by cursor (each once, newest first, cursors under 256 characters); the cursor is still refused for another order, timestamp or tenant |
| 2 | Retrying | `retrying` = pending with a recorded `last_error` (as `OutboxRepository.summary`); new `leased` | `aFirstPublicationAttemptIsLeasedNotRetryingAndOnlyARecordedFailureIsARetry`: initial claim (leased 1, retrying 0), failed release (retrying 1), re-claim, publication (all 0, published 1) |
| 3 | Parked | `parked` replaced by `parked_ever` (history), `unresolved` (alert) and `recovered`; `by_recovery` sums to `parked_ever` | Updated async and sync status tests, OpenAPI examples checked by `OpenApiExamplesIT` |
| 4 | Documentation | Bounded results versus unbounded scan cost, no shared snapshot across pages, large-tenant profiling as a Stage 4 task | ADR-0025, `api/README.md`, OpenAPI |

No production financial logic and no migration changed.

#### What was added (reused: summary, invoice list and timeline, payment status, exception queue)
| Endpoint | Purpose |
|---|---|
| `GET /v1/payments` | list with `reconciliation_state`, `status`, `source`, `payment_ref`, `invoice_source`, `invoice_ref`, `occurred_from/to`, `order`; keyset pages |
| `GET /v1/payments/{id}`, `/timeline` | counts and recorded history, one snapshot |
| `GET /v1/journals/{id}` | balanced lines, seal, compensation link |
| `GET /v1/processing/status` | backlog, outbox, processed markers, parked/recovery; `AVAILABLE` / `NOT_APPLICABLE` / `UNAVAILABLE` |
| `GET /v1/invoices?source=&external_ref=` | exact search (new filters on the existing list) |

Financial business logic is unchanged. No Flyway migration was added.

#### Tests written
`PaymentReadApiIT` (10), `ProcessingStatusSynchronousApiIT` (4), `ProcessingStatusAsynchronousApiIT` (6),
`OpenApiExamplesIT` (2), `JournalDetailQueryIT` (2), `ProcessingStatusControllerTest` (4), a worker default-group drift
test. They cover empty and populated tenants, every filter, both orders, cursor binding and strict parameters, amounts above
2^53, duplicate deliveries and conflicts, allocation and review entries, cross-tenant 404s, concurrent inserts during a
paged walk, concurrent writes during status reads (cross-block invariant `outbox.pending = 1 + backlog`), real
publication, real consumption, parking and recovery, and both processing modes.

#### Verification (actual runs)
First run (2026-12-22): BUILD SUCCESS in 24:03, 940 Java tests.
After the review corrections (2026-12-23): `./mvnw -B clean verify` BUILD SUCCESS in 22:39, 0 failures, 0 errors, 0
skipped. From the Maven XML reports: domain 118, events 46, persistence 438, worker 153, API 187 (+2: the long-cursor
regression and the outbox retry lifecycle test), **942** Java tests (911 before 3B). The Python tests (191) were not
touched or re-run; with them the total would be 1,133. `ApiSurfaceIT` confirms the OpenAPI document lists exactly the
implemented routes. Not run in 3B: `stacktest.py` (deployment unchanged). No migration; the live database was not touched.

#### Findings during the work
- Both an event-id reuse and a payment-reference reuse open a review item, so a payment with both shows two.
- The database refuses a `RECOVERED` recovery without a processed marker; the status test therefore processes the
  notification for real before completing the recovery.

### Stage 3A: portable deployment and infrastructure hardening (2026-12-21; review corrections 2026-12-22), accepted
Decision record: [ADR-0024](decisions/0024-portable-compose-deployment.md) (accepted after the verification below).
Guide: [`deployment.md`](deployment.md). Committed locally, not pushed. The frontend is not started.

#### Review corrections (conditional approval, 2026-12-22)
| # | Correction | What changed | Evidence (actual runs, 2026-12-22) |
|---|---|---|---|
| 1 | Development ports to 15432 / 19092 | Both were checked free first, then backed up (`pg_dumpall --globals-only`, `pg_dump -Fc`, Kafka volume record), then `docker compose -f infra/compose.yaml up -d --wait postgres` recreated the container on the same volume. Changed together: `.env.example`, `api/application.yaml`, the 5 worker defaults, their tests, `EventsInfrastructureTest`, the benchmark guard (`LIVE_PORTS` = 15432, 19092, 55432, 59092, with refusal tests), `DisposableDatabasesTest` (refuses 15432), runbooks, README, architecture, ADR-0003 amendment. Historical benchmark evidence unchanged | Before and after equal in every field: system identifier `7720893227907395627`; row counts (business tables 0, history 7); 3 roles and their attributes; memberships; 24 table and 323 column grants; ownership; 38 enabled triggers; history V1 to V7, so **V8 to V10 not applied**. Container `4f1d3616eff4` became `c5ff28b324b9`. Runtime login works, not superuser. Kafka on 19092: topic ids unchanged (`3uVpSoauT2Oz6h4PutGDOg`, `VbvlsGV1S1ODUkDt7v3hPA`), then stopped again as before. Nothing listens on 55432 or 59092 |
| 2 | Kafka provisioning enforces existing topics | `kafka-init` runs the new `TopicProvisioningMain`, which calls the existing `TopicProvisioner.ensure` for each topic: create if absent, then verify partitions, replicas and every `LedgerTopics` setting. It never alters a topic. The shell `--create --if-not-exists` is gone | `TopicProvisioningMainIT` 4/4 on real Kafka: creates and verifies, idempotent; a 4-partition topic is refused ("ledger.invoice.v1 has 4 partitions, contract says 8") and left at 4; `retention.ms=1000` is refused and left unchanged; no default bootstrap. Stack `gates`: both cases make `up` exit 1 and `kafka-init` exit 1 with that line, relay and worker stay `created`; after removing the topic, the stack starts in 4.6 s |
| 3 | Stack-test isolation and cleanup | Each compose call gets an explicit `--env-file` (so `deploy/.env` is not read) and a scrubbed environment. A preflight proves it. A scenario fails if `down -v` fails or leaves any container, network or volume of its project (by label and by name). The run refuses to start with, and fails with, any `ledgerflow-st-*` resource left | Preflight: plain compose read a poisoned `.env` (project `ledgerflow-poisoned`, port 1, tenants `poisoned`); with the test's env file: its own project, its port, default tenants. Every scenario logged "cleanup ... verified"; final `leftover_test_resources` empty |
| 4 | Gateway resilience; Host and Origin | A `netns` holder owns the namespace and the only port; gateway and API both join it. nginx refuses a foreign `Host` (421), a cross-origin `Origin` (403) and a cross-site `Sec-Fetch-Site` (403). The API stays on 127.0.0.1:8081 (`LoopbackGuard` unchanged) | Old design, tested first: gateway `docker restart`, `--force-recreate` and a following `up -d` all gave 502 until the API was restarted. New design: nginx exit (restart policy), `docker restart` gateway, `up -d --force-recreate --no-deps gateway`, `compose restart gateway` each back in 1.0 s; API `docker restart` 3.1 s. A holder `docker restart` drops requests (connection reset); the documented `up -d --wait --force-recreate --no-deps gateway api` restores them. 8081 closed from the backend network before and after. 12 Host and Origin cases as expected, including a cross-origin `POST /v1/invoices`: 403, 0 rows |
| 5 | Explicit migration URL | `DatabaseMigrationMain` requires `LEDGERFLOW_MIGRATION_URL`: no default and no fallback to `LEDGERFLOW_DB_URL` | `DatabaseMigrationMainTest.itRequiresAnExplicitMigrationUrl`: an empty environment, `LEDGERFLOW_DB_URL` only, a blank value, and user and password only all refuse |
| 6 | `LEDGERFLOW_JAVA_OPTS`; port wording | One `x-java` anchor passes it to every Java service in both files (the first pass never passed it). Port texts now say the defaults lie below Docker's automatic ranges, and that other programs or Windows reserved ranges can still hold them | `PortableDeploymentFilesTest.everyJavaServiceReceivesTheJavaOptions`. Stack `sync`: override `-XX:MaxRAMPercentage=55 ...` in api and migrate env and in the API JVM's `/proc/1/cmdline`. `distributed`: default in all 7 Java services, in every running JVM |
| 7 | Re-run everything | | below |

Regression after the corrections:
- `./mvnw -B clean verify`: BUILD SUCCESS in 21:55 min. Domain 118. Events 34 unit + 12 IT. Persistence 20 + 416.
  Worker 68 + 84. API 31 + 128. 0 failures, errors or skipped. Total **911** Java tests, verified from the Maven XML
  reports: domain 118, events 46, persistence 436, worker 152, API 159. With the 191 Python tests (benchmark harness 106,
  LedgerSim 85) the combined total is 1,102. (An earlier summary of this run said 861; that was an arithmetic slip.) The log contains none of 15432, 19092, 55432 or 59092.
- The run before it **failed**: 413 of 414 persistence ITs errored with "Could not connect to Ryuk at
  localhost:62862". Docker had published Ryuk on the wildcard 0.0.0.0:62862, an automatic port. The Claude Code CLI
  on the host was already listening on 127.0.0.1:62862 (`lsof`), and macOS allows both binds, so `localhost` reached
  the wrong process. This is the same collision class as 55432, with an automatic port LedgerFlow does not choose.
  The re-run, with nothing changed, passed. Recorded in ADR-0024.
- Python: benchmark harness 106 tests OK; LedgerSim 85 OK.
- Targeted: `PortableDeploymentFilesTest` 7 (updated for the new layout), `EventsInfrastructureTest` 4,
  `TopicProvisioningMainIT` 4, `DatabaseMigrationMainIT` 2, `DatabaseMigrationMainTest` 3.
- Stack test, native arm64 (Docker Desktop 29.8.0, Compose 5.5.1): `stacktest.py all` exit 0, 163 checks, 274 s
  (preflight, sync, distributed, gates). This was the second of two identical passing native runs (the first, 272 s,
  ran before the native images were rebuilt after the amd64 run).
  - Clean start: sync 14.6 s, distributed 14.6 s. Restart after stop: 13.6 s and 13.8 s. Restart after `down`/`up`
    (sync): 13.8 s.
  - Graceful stop: sync 4 containers in 0.4 s, distributed 12 in 1.5 s. Exits were 0 or 143 only; the holder exits
    143 with no log.
  - Replicas 3, then 1, 4 and 2: settled, disjoint groups. Markers per owner: 32/31/20, 43, 19/13/15/36, 18/25,
    equal to the first pass because the workload keys and range assignment are deterministic.
  - Every workload matched, and all 14 `LedgerAudit` checks were 0 in every phase.
  - The development database (`c5ff28b324b9`, 127.0.0.1:15432, 0 restarts) was the same before and after.
  - Report: [`deployment-results/3a-review-stacktest-macos-arm64-native.json`](deployment-results/3a-review-stacktest-macos-arm64-native.json).
- Stack test, linux/amd64 **under emulation** on the same Mac (images built with
  `DOCKER_DEFAULT_PLATFORM=linux/amd64`, Kafka pulled for amd64; every container's `uname -m` was `x86_64`): exit 0,
  163 checks, 720 s. Clean start: sync 25.4 s, distributed 46.8 s. Gateway recoveries 1.0 s, API restart 10.4 s,
  holder recovery command worked. `gates` passed. Same markers per owner. This is not a native amd64 host. Report:
  [`deployment-results/3a-review-stacktest-macos-amd64-emulated.json`](deployment-results/3a-review-stacktest-macos-amd64-emulated.json).
  Afterwards the native images were rebuilt and confirmed arm64.
- Still unverified: Windows hosts, Linux hosts, native amd64.

The first-pass results below are kept as recorded. They describe the design before these corrections: the API in
the gateway's namespace, and shell topic creation.

#### Done
- `deploy/compose.yaml` (synchronous, the default) and `deploy/compose.distributed.yaml` (Kafka, outbox relay,
  reconciliation workers × `LEDGERFLOW_RECON_REPLICAS`, recovery sweeper, recovery worker; API asynchronous). One
  command each. Separate project `ledgerflow-demo`, project-scoped volumes, no fixed container names.
- Images built locally from pinned multi-arch bases: `deploy/app/Dockerfile` (Temurin 25.0.5.1+2; Maven inside the
  build; user 10001; one image for API and workers), `deploy/postgres/Dockerfile` (bootstrap baked in),
  `deploy/gateway/Dockerfile` (nginx 1.30.9).
- Networking: internal `backend` network; no database or broker port; the gateway is the only host port (127.0.0.1,
  configurable). The API joins the gateway's network namespace and listens on 127.0.0.1:8081, so `LoopbackGuard` is
  unchanged. The gateway forwards `/v1/` and health only. The future frontend will be served by the same origin.
  Database access is opt-in through `deploy/compose.debug-ports.yaml`.
- One-shot gates: `migrate` (new `DatabaseMigrationMain`, validating Flyway as the migration role) and `kafka-init`.
  Dependents use `service_completed_successfully`. The API container has Flyway off and no migration-role password.
- Tests: `DatabaseMigrationMainTest` (2), `DatabaseMigrationMainIT` (2: same history and checksums as the reference
  path, idempotent, refuses a checksum mismatch and changes nothing), `PortableDeploymentFilesTest` (5: images equal
  the pinned ones, topic spec equals `LedgerTopics`, only loopback gateway port, gates, project-scoped volumes), and
  `deploy/test/stacktest.py` (isolated compose projects, see `deployment.md`).
- Docs: ADR-0024, `docs/deployment.md` (install, platforms, resources, configuration, troubleshooting, tests, the
  port proposal), README section, CLAUDE.md commands.

#### Found and fixed during the stage
- The Maven wrapper in the JDK image fell back to `.tar.gz` without `unzip` and then failed the pinned `.zip` SHA-256.
  Fixed by installing `unzip` in the build stage. Checksum validation stays on.
- `COPY --chmod=0644` gave the directory it created mode 0644, so `/ledgerflow/bootstrap.sql` was unreadable and the
  fresh volume's role bootstrap failed. On restart, the postgres entrypoint skipped initialisation, leaving a database
  without roles (ADR-0024 Limitations). Fixed by creating directories explicitly. The same latent issue in the app
  image was fixed the same way.
- The first replica check accepted a mid-rebalance snapshot: one member held 16 partitions and the others held none,
  but the sum was 16. It was replaced by a settled-group wait (every member owns partitions, disjoint, all 16,
  identical in two samples), an unchanged-assignment check over each drain, and per-replica work from markers.

#### Exit criteria and evidence, first pass (actual runs, 2026-12-21)
Host: macOS, Apple M3 arm64, Docker Desktop 29.8.0 (linux/arm64), Compose 5.5.1. Reports:
[`deployment-results/3a-stacktest-macos-arm64-native.json`](deployment-results/3a-stacktest-macos-arm64-native.json),
[`deployment-results/3a-stacktest-macos-amd64-emulated.json`](deployment-results/3a-stacktest-macos-amd64-emulated.json).

| Requirement | Result | Evidence |
|---|---|---|
| One-command startup | Pass | `up -d --wait` from clean (new project, new volumes, built images): synchronous 12.9 s, distributed 20.6 s (native) |
| ARM64 | Pass (native) | every container's `uname -m` = aarch64; `stacktest.py all`: exit 0, 114 checks |
| AMD64 | Pass under emulation only | images built with `DOCKER_DEFAULT_PLATFORM=linux/amd64` (Maven step ran: 33.2 s); every container's `uname -m` = x86_64, Kafka included; `stacktest.py all`: exit 0, 114 checks. Not a native amd64 host |
| macOS / Windows / Linux | macOS verified; Windows and Linux **not verified** | no such host available; intended support documented |
| Services containerised | Pass | api, migrate, outbox-relay, reconciliation-worker, recovery-sweeper, recovery-worker from one image; all ran in the distributed scenario |
| Internal networking, no DB/broker port | Pass | only `gateway` publishes, `127.0.0.1:<random port>`; `backend` `Internal: true`; from the backend network the gateway's port 8080 is open and the API's 8081 is closed; `/actuator/prometheus` returns 404 through the gateway |
| Configurable host ports | Pass | every run used a random `LEDGERFLOW_HTTP_PORT` in 20000 to 32000 |
| Migrations and topics before dependents | Pass | `migrate` exited 0 ("schema current: version 10 (10 migration(s) applied now, checksums validated)"); `kafka-init` exited 0; wrong migration password: `up` exit 1, `migrate` exit 1, API not started |
| Durability, checksums, roles, triggers | Pass | the benchmark's `require_guards`, unchanged, in both scenarios: fsync, synchronous_commit, full_page_writes, data_checksums on; 10 migrations, 0 failed; 54 triggers enabled; runtime role owns nothing, no forbidden privilege, not superuser, `session_replication_role` origin |
| Migration checksums | Pass | history equals the development database's for its 7 versions (read in a read-only transaction); `DatabaseMigrationMainIT` |
| Tenant isolation and financial invariants | Pass | every workload: replay and duplicate delivery gave one payment and one allocation each; a cross-tenant reference stayed `AWAITING_INVOICE` and the other tenant's invoice stayed unallocated; the 14 `LedgerAudit` checks were 0 after every phase; at most one marker per (group, event) |
| Graceful shutdown | Pass | `compose stop`: synchronous 3 containers in 0.3 s, distributed 11 in 1.6 s; exit 143 (JVM after its hooks) or 0 (PostgreSQL, nginx); no 137, no OOM, no "did not stop cleanly"; each container logged its own stop line (`Graceful shutdown complete`, `relay-… stopped: Stats[…]`, `database system is shut down`, Kafka `Graceful shutdown completed`, nginx `exit`) |
| Restart persistence | Pass | synchronous: `stop`/`start` and `down`/`up` kept `system_identifier` and every count; `migrate` re-ran as a no-op ("0 migration(s) applied now"). Distributed: after `stop` and `up`, the same rows and the same Kafka topic ids |
| Configurable worker replicas | Pass | `LEDGERFLOW_RECON_REPLICAS=3`, then `--scale` 1, 4, and 2 after the restart. Each phase reached a settled group with every member owning partitions; the assignment was unchanged across the drain; markers by owner: 3 replicas 32/31/20, 1 replica 43, 4 replicas 19/13/15/36, 2 replicas 18/25 |
| Live data untouched | Pass | `ledgerflow-postgres`: same id, start time (2026-12-19T06:08:59Z), 0 restarts, port 55432 before and after every run; no leftover `ledgerflow-st-*` project |
| Regression | Pass | `./mvnw -B clean verify`: BUILD SUCCESS in 17:54 min; domain 118; events 32 unit + 12 IT; persistence 20 unit + 416 IT; worker 67 unit + 80 IT; api 31 unit + 128 IT; 0 failures, errors or skipped. The build log contains no `55432` |

Observed memory, one `docker stats` sample after the 4-replica drain (native): 1,623 MiB across 11 containers. That is
Kafka 619, API 174, PostgreSQL 152, each worker 110 to 115, relay 94, sweeper 65, recovery worker 65, gateway 2.4.
This is one sample of a tiny workload, not sizing guidance. All timings above are from a single run; they are
not benchmarks.

#### Known issues and limitations (first pass; items 2 and 4 resolved by the review corrections)
- Windows and Linux hosts and native amd64 are unverified (see the table).
- The gateway-restart path (API without a namespace) is reasoned about, not tested. Workers have no container
  healthcheck (ADR-0024 Limitations).
- `infra/kafka-up.sh` is still needed for the development profile. The portable stack does not need it.
- The development database still listens on 55432 and holds V1 to V7. **A move to 15432/19092 is proposed,
  not applied** (`deployment.md`, "Proposed change to the development database"). Waiting for approval.

#### Review gate (first pass)
Stopped for review: nothing committed, nothing pushed, no live container changed. The review's corrections are in
the table at the top of this section.

## Stage 2: distributed workers (started 2026-12-19), complete (2026-12-21)

### 2H.1: paired synchronous-versus-distributed benchmark series (2026-12-21), conditionally approved; conditions applied

Run from approved commit `c801730` (clean tree for every trial). Conditionally approved on 2026-12-21; the review's
conditions are applied below and the stage is committed locally (not pushed). **Stage 2 is complete.** Report: [`benchmark-report-2h1.md`](benchmark-report-2h1.md). Raw results (26) and
runner logs: `docs/benchmark-results/2h1/`. Protocol: [`benchmark-protocol-2h1.md`](benchmark-protocol-2h1.md),
decision record [ADR-0023](decisions/0023-paired-synchronous-distributed-benchmark.md).

No production code, SQL, migration, database setting, live resource or benchmark methodology was changed. The live
`ledgerflow-postgres` and the unrelated containers kept running. Preflight: AC power, Low Power Mode 0, 101 GiB free,
clean tree, no leftovers; the whole series ran under `caffeinate -i -s -d` (plus one extra `caffeinate` I started and
then stopped by pid).

**Executed**: 26 trials, **all valid, none discarded or replaced**: 5 calibration, 12 official interleaved headline
trials (6 pairs, all `valid pair`), 9 replica trials (1 to 4 replicas at 300/s plus a synchronous reference, with 1 and
2 replicas repeated twice more under the protocol's repeat rule). Every integrity check of Phase E passed: cleanup
verified, no sleep or wake event, first autoanalyze before the window, sweeper audit clean, 16 Kafka partitions
verified, no parking, quarantine or retry. Afterwards the preflight was `ok`, with no benchmark container, volume or
JVM left.

**Review conditions applied**
- **Aggregates**, summed over all 26 result files and independently re-derived: 3,486,000 cumulative event deliveries,
  4,993,468 cumulative financial effects, 53,267 expected conflicts, 0 unexpected failures, 0 mismatches, 0 financial
  validation findings. These are totals across repeated synthetic workloads and 26 separate disposable databases, not one
  database or independent samples.
- **Headline verdicts:** 12 valid trials, 8 sustained, 4 not sustained (3 generator behind schedule, 1 with 59 arrivals
  shed in the warm-up). Validity (the measurement is trustworthy) is distinct from sustainable capacity.
- **Throughput was effectively equal at the two offered rates tested**; this says nothing about equal maximum capacity,
  which was not measured. The 300/s boundary includes warm-up shedding and generator limits.
- **Completion and publication latency remain transaction-start proxies,** not commit latency.

**What the measurements show** (medians of 3; details, ranges and limits in the report)
- **Committed throughput: no difference.** 286.5 versus 286.7 effects/s at 200/s and 358.2 versus 358.2 at 250/s.
- **HTTP acknowledgement:** distributed p50 lower at 200/s (3.98 versus 5.26 ms); no difference in the tail at 200/s;
  at 250/s no p50 difference and a worse distributed tail in the medians (p99 63 versus 23 ms), with overlapping ranges.
  In-window stalls occurred in 3 of 6 distributed headline trials and 0 of 6 synchronous ones; cause not measured.
- **Completion** (distributed, start-time proxy): median 316 to 511 ms, p99 572 to 5,936 ms. Drain after the last
  arrival 3.0 to 3.6 s versus 0.8 s.
- **Cost:** about 1.9 to 2.0 times the CPU, 2.4 times the memory and 1.7 times the database block writes; effects per
  core 318 versus 601 (200/s) and 257 versus 523 (250/s). About three quarters of the extra CPU is the database.
- **Replicas at 300/s:** the 2-CPU database is the shared limit (2.00 and 1.95 cores in the two diverged trials). 1
  replica gave three different outcomes in three trials; 2 replicas stayed bounded in 3 of 3 and 3 replicas in 1 of 1;
  4 replicas diverged in 1 of 1, upstream of Kafka (the outbox). The synchronous reference held 430 effects/s on 0.76
  database cores. No capacity ceiling was found for either system.

**Deviations (none changes the methodology; section 2 of the report)**: two failed launch attempts before any trial
(no resource created); calibration gap-fill (250/s pair, 200/s synchronous) because 300/s left no sustained lower bound;
`R_rep` = 300; repeats of 1 and 2 replicas only, so 3 and 4 replicas have one trial each; the synchronous Phase D
reference ran last; user desktop applications stayed open on the host.

**Limitations**: one host and one 2-CPU database; 3 trials per cell; every "not sustained" shed arrival fell in the
pre-autoanalyze warm-up (none in any window); in-window stalls unexplained; start-time latency proxies; RF 1 broker.

**Stage 4 follow-ups (all retained)**
- Tenant-qualified allocation-total trigger lookups (new append-only migration, ADR, before/after measurement); see the
  earlier Stage 4 task in the 1H.1 entry.
- Profile the PostgreSQL write overhead of the distributed path (about 2 times the database CPU, 1.7 times the block
  writes).
- Relay batching and concurrency tuning (the 4-replica backlog built up in the outbox).
- Worker and pool sizing against the 2-CPU database; find the cause of the in-window stalls.

**Not done (by instruction)**: any push, any code or SQL change, any benchmark rerun, Stage 3, any change to the live
database.

### 2H.0: paired synchronous-versus-distributed benchmark harness (2026-12-20; review corrections 2026-12-21), accepted

Built from approved commit b4144fa. Accepted at review on 2026-12-21 after the corrections below, and committed
locally on `main` (not pushed). Decision record:
[ADR-0023](decisions/0023-paired-synchronous-distributed-benchmark.md) (accepted). Protocol for the official series:
[`benchmark-protocol-2h1.md`](benchmark-protocol-2h1.md) (**not executed**).

No migration (V1 to V10 unchanged), production SQL, setting or dependency changed. The new main-source classes are
the read-only `ConsumerLagMonitor` operator tool and `reconciliation.CommitStamps`, a public read-only facade over the
consumer's existing stamp parser; no consumer code changed. No official benchmark was run, and no number below
is performance evidence. The live `ledgerflow-postgres`, `ledgerflow-kafka`, their volumes and the live consumer group
were not touched: their status and volumes were the same before and after every trial.

**Done**
- **`DistributedSystem`** (`benchmarks/ledgerbench/systems.py`): a second `SystemUnderTest` beside the unchanged
  `SyncSystem`, sharing the generator, verification, verdict and cleanup. Per trial it starts:
  - a disposable PostgreSQL and a disposable KRaft broker (`kafkabroker.py`, topic layout as `infra/compose.yaml`,
    verified after creation);
  - the asynchronous API with outbox notifications;
  - the production relay;
  - N production reconciliation workers (`--replicas`) in a new group `ledgerflow.bench.<run-id>`, with the load
    starting only after group stability (16 partitions, disjoint owners).

  Both jars are built from one tree, with their SHA-256s recorded.
- **Isolation, fail closed** (`isolation.py`):
  - live names, ports and groups, and other trials' groups, are refused;
  - each child's environment is rebuilt without inherited `LEDGERFLOW_*`, `SPRING_*`, `KAFKA_*`, `PG*` or JVM option
    variables, and each variable that would fall back to a live default is required;
  - every check runs before launch (the API's log is now opened only after it);
  - resources are removed only if their label matches the run;
  - `resources` and `cleanup` also find leftover trial JVMs, and only those.
- **Measurement:**
  - committed-state progress (`progress.py`): one SQL snapshot per second, the same statement for both systems,
    reporting effects, invoices, payments, allocations, outbox, markers, connections and the autoanalyze state, with
    window counts and bounds;
  - Kafka lag from `ConsumerLagMonitor`, an observer JVM;
  - whole-system CPU and memory (`sut_cpu_cores`, `sut_memory_bytes`);
  - latency proxies labelled as start-time figures;
  - drain to zero lag.
- **Correctness:**
  - asynchronous mode of `BenchmarkVerification`: order-independent validation, both audits, and the coverage block
    (outbox, markers, parking, quarantine, retries);
  - `distributed.classification` keeps duplicates, exceptions, retries, quarantine and parking apart;
  - the sweeper runs only as a post-drain audit that must find nothing, and is skipped on undrained trials.
- **Verdict rules:** components exited, parked or quarantined rows, coverage findings, unmeasured or non-zero final lag,
  unclean or missing audit, the steady-state requirement, host conditions and sleep events.
- **Pairing:** `ledgerbench pair` refuses any difference except the architecture.
- **Host:** `host_conditions` (AC power, Low Power Mode, sleep assertions, thermal state) at the start and end of a
  trial, and `sleep_events` from `pmset -g log`. A `benchmark` run refuses a host that does not meet the conditions.
- **Protocol:** `benchmarks/protocols/2h1-run.sh` (clean tree, no leftovers including JVMs, AC, Low Power Mode off,
  sleep prevention) and `docs/benchmark-protocol-2h1.md`:
  - a 150,000-event headline dataset;
  - 200 and 250/s;
  - a 150 s warm-up past autoanalyze, verified per trial;
  - 3 interleaved ABBA repetitions;
  - upward calibration from 300/s;
  - 1 to 4 replicas at the measured saturation rate.
- Harness 2.0.0, result schema v3.

**Smoke and negative trials** (1,000 events at 50/s, 4 s warm-up and 12 s window, `infrastructure-verification`; the
host was on AC with Low Power Mode **on**, so these are harness checks only):
- sync `20261220t183535-1ac3`: valid.
- distributed with 1 replica, `20261220t183625-5c29`: valid; 957 notifications, 957 markers, lag 0, audit clean.
- distributed with 2 replicas, `20261220t183801-e990`: valid; 8 and 8 partitions; broker removed.
- `stop-workers-before-drain` (`20261220t184014-a9d5`): invalid (undrained, 954 of 957 markers, lag 3, dashboards and
  Java findings).
- `extra-payment` on both systems: invalid (dashboard and Java findings, and 958 versus 957 notifications).
- `leak-volume` (`20261220t184352-45b6`): invalid with exit 2; `cleanup --yes` removed only that volume.

**Review corrections (2026-12-21)**, all applied (ADR-0023, "Review corrections"):
1. **Phase D dataset** is now `R_rep` × 480 events (150 s warm-up, 300 s window, 30 s tail), one dataset for every
   replica count and the synchronous reference. Before, Phase D reused the R × 300 calibration dataset with the
   headline schedule, which the harness would have refused.
2. **Host conditions** are enforced at the start (refused) and at the end (invalid) of each trial. `Sleep`, `Wake` and
   `DarkWake` all invalidate a trial. A parser defect was found and fixed: `Wake Requests` lines (scheduled future
   wakes, about 880 in this host's log) had matched as `Wake`.
3. **Pairing** compares 34 fields, refuses any missing or null field, and needs verified cleanup on both sides. The
   new fields are the drain timeout, load deadline, max shed, backoff, Java, Python and harness versions, database
   image id and applied limits, Docker CPUs, memory, version and architecture, and the pair key.
4. **Kafka drain.** One per-partition rule (`kafkacheck.py`), used by both the drain and the verdict, checks:
   - committed offset = log end;
   - a stamp naming the current topic id;
   - no halt marker;
   - legitimately empty partitions handled explicitly;
   - topic ids unchanged since creation.

   The lag monitor now reports topic ids, log-start offsets, stamps and halts. Kafka's base64 topic-id text is
   converted to the stamp form on both sides (a naive comparison would have called every stamp foreign).
5. **Observer.** Its round trip, database-side time (`server_ms`), gaps, boundary brackets, coverage, errors and busy
   fraction are recorded. A `benchmark` result requires usable samples. Invoices, payments and allocations are
   reported separately.
6. **The live port is unchanged.** The Ryuk collision is documented in ADR-0023 Limitations and `testing.md`; the
   infrastructure change is deferred to Stage 3.
7. **Stage 3 exit gate.** The portable-deployment requirement is added to the blueprint (section 9). It is not
   implemented.

Trials after the corrections (`infrastructure-verification`; the host was on **battery** with Low Power Mode on, so
these check the harness only):
- `20261221t021206-d67d`, distributed with 2 replicas: valid. All 16 partitions passed the Kafka rule, the stamped
  topic ids matched those recorded at creation, and the observer was usable. It was not sustained, because the
  generator fell behind on the battery-powered host; the end-of-trial host check recorded that.
- `20261221t021401-d4cd`, `stop-workers-before-drain`: invalid. The rule named the 5 partitions left one record
  behind (`ledger.invoice.v1` 3, 5, 6 and `ledger.payment.v1` 5, 7), matching the 5 outbox rows without a marker.
  The verdict text quotes only the first four problems; the result JSON lists all five.

**Tests**
- LedgerBench: 106 tests (54 in `test_distributed.py`, 14 of them added by the review), OK with
  `-W error::ResourceWarning`.
- LedgerSim: 85 tests, OK.
- `ConsumerLagMonitorTest` (6) and `ConsumerLagMonitorIT` (3) pass.
- Final, after the corrections: full `./mvnw -B -ntp clean verify` BUILD SUCCESS, 895 tests, 0 failures (27.7 min),
  with no Ryuk port collision; LedgerBench 106 and LedgerSim 85 Python tests OK. No benchmark container, volume or
  JVM was left, and the live resources were untouched.
- Full `./mvnw -B -ntp clean verify` before the corrections: BUILD SUCCESS, 891 tests, 0 failures (36.5 min).
  - An earlier run failed in the API module only (72 errors at container setup). Testcontainers' Ryuk reaper had been
    given the ephemeral host port 55432, which `ledgerflow-postgres` holds on 127.0.0.1, so Ryuk's handshake reached
    PostgreSQL.
  - PostgreSQL's log shows only `invalid length of startup packet` rejections: no session, read or write.
  - The re-run, unchanged, passed. This is a pre-existing hazard of a live service on a port inside Docker's
    ephemeral range, not a 2H.0 change; recorded for the owner.

**Not done (by instruction)**: the official 2H.1 series, any production SQL change, any install, any Stage 3
deployment change, any change to the live database port. Before 2H.1, the owner must connect AC power and switch off
Low Power Mode; the runner refuses until both hold.

### 2G: several independent worker processes in one consumer group (2026-12-20), accepted

Built from approved commit 95a3a02. **Uncommitted**, stopped at the review gate. Decision record:
[ADR-0022](decisions/0022-multi-replica-reconciliation-workers.md) (accepted). Runbook:
[`replica-scaling.md`](runbooks/replica-scaling.md).

No production code changed, no migration was added (V1 to V10 unchanged), no dependency was added. No benchmark was
run and no throughput or scaling claim is made: comparative measurement is Stage 2H, which has not begun. The live
`ledgerflow-postgres` was not touched: no build log contains `55432`, and no `ledgerflow-*` container was stopped or
modified.

**Done**
- **`ReplicaScalingIT`** (worker module, 7 tests). Independent worker JVMs (`ChildProcess`, `-Xmx256m`) run the
  production reconciliation worker through the passive test entry point `CrashWorkerMain`, which logs each handled
  delivery per replica. A production relay feeds them. Each configuration has a new disposable database and consumer
  group.
  - **1, 2, 3 and 4 replicas** on the identical seeded workload: 6 tenants, 449 notifications, 10 hot invoices
    (14 payments each, a third before their invoice, two repeated under new event ids), exact / partial / split /
    over-paid / over-subscribed invoices, orphan payments, repeated business payments. While the run is active,
    byte-identical duplicate Kafka deliveries are injected into their own partition, and copies of every third hot-invoice
    payment notification into a different partition of its topic (56 copies in each stable run).
  - **Membership and work are verified from several sources**: the broker's `describeConsumerGroups` (members,
    assignments), each worker's own `assigned [...]` line (equal to the broker's), each replica's delivery log and final
    counters (equal), and PostgreSQL. Every replica owns partitions and **completed work** (for example 165, 200 and
    84 of 449 with three replicas); every notification was completed by exactly one replica; markers = outbox rows.
  - **Membership change**: three replicas; one parked at its first offset commit (database work committed, nothing
    acknowledged) while work keeps arriving, killed with SIGKILL (exit 137 confirmed); the two survivors own all 16
    partitions 32.4 s later; everything the victim had completed comes back as `AlreadyComplete`; a replacement
    is assigned its partitions 2.6 s after it starts and completes work; every record of the victim's partitions is
    handled by someone else.
  - **Final validation in every run**: committed offsets (stamp unchanged, at the end of every log, every record
    marked), one marker per notification, nothing parked or quarantined, `LedgerValidation` for each tenant (exact
    totals from the workload alone), both ledger audits, and cross-database checks for tenant isolation, duplicated
    operations, one allocation per payment and over-allocation.
  - **The five runs end with one identical order-independent fingerprint** (`7bfdcac7b08450d6…`).
  - **The partition ceiling**: nine consumers with the production configuration on two topics of 8 partitions: eight
    own partitions, one is idle.
- **Test support** (test sources only): `CrashTestSupport` starts and removes its broker per test class, so a second
  experiment class cannot find it stopped; `CrashWorkload` gains hot invoices (the old generator is unchanged for
  `hot = 0`).
- **Docs**: ADR-0022 (capacity: connections, JVM memory, partition ceilings; local processes versus independent
  machines), the runbook, `testing.md`, `architecture.md`, README.

**Review clarifications** (documentation only; approved, no code or strategy change): a hot invoice occupies one partition in each topic, the scheduler limits one record per partition, so concurrency on one invoice is made safe by PostgreSQL locks and the financial invariants; `MAX_BUFFERED_RECORDS` is a count of retained records, and 4096 bytes is the valid-payload contract limit, not a memory bound; assignments are snapshots, not continuous-ownership guarantees.

**Findings.** No product defect. Observations worth knowing:
- With the default `RangeAssignor` and two topics of 8 partitions, an invoice's two notification topics are
  co-partitioned onto one member, so in the stable runs no hot invoice was handled by two replicas (0 of 10). Two
  replicas race on one invoice only around a rebalance or for a copy delivered through another partition. Correctness
  does not depend on this.
- No notification was reported `Completed` twice, so a true simultaneous overlap on a misrouted copy was **not**
  observed; the assertions allow it. That path is a reading of the code, not an observation.
- Rebalances are eager; takeover of a dead member's partitions took about the 30 s session timeout.

**Test-sensitivity check** (ADR-0022): M4, removing the processed-marker short circuit, makes `twoReplicas` fail
("completed once"). The file was restored byte for byte (`cmp`), and `git diff` shows no production change.

**Observations** (single runs, an Apple M3 laptop, not benchmarks)

| Replicas | Group stable after the first start | DB connections, peak sampled | Worker RSS after the drain |
|---|---|---|---|
| 1 | 1.4 s | 5 | 245 MiB |
| 2 | 1.8 s | 9 | 192 and 196 MiB |
| 3 | 5.1 s | 12 | 187 to 202 MiB |
| 4 | 5.5 s | 17 | 173 to 188 MiB |

**Verification** (JDK 25, Docker 29.8.0, Apple M3, under `caffeinate -i`)
- First targeted run of `ReplicaScalingIT`: 6 of 7 passed. The failure was a test error: the comparison test compared the
  number of injected duplicates between the membership-change run (which injects later) and the stable runs. Corrected.
- After the correction and the additions (misrouted copies, distribution assertion, connection breakdown): 7 of 7 in 170 s.
- `./mvnw -B -ntp clean verify -Dledgerflow.python.expected=3.14`: **BUILD SUCCESS**, 21:54 min. 886 tests: 0 failures,
  0 errors, 0 skipped. By module (surefire / failsafe): domain 118; events 27 / 12; persistence 20 / 416; worker 59 / 75
  (was 68); api 31 / 128. `CrashRecoveryIT` (6) passed with its broker now per class.
- LedgerSim: 85 tests, OK. LedgerBench: 52 tests, OK (`python3 -W error::ResourceWarning -m unittest discover -s ...`).
- No Java process remained after the runs; the only `ledgerflow-*` container is the live `ledgerflow-postgres`, untouched.

**Limitations** (ADR-0022)
- No performance claim; one run per configuration, 449 notifications, timings dominated by group joins and the 30 s
  session timeout.
- Single broker, one machine. Nothing was run across machines; the runbook's by-hand procedure was not executed.
- One crash window for the replica kill, with 2 completed and unacknowledged records. A kill during a rebalance, of two
  replicas at once or of the broker's coordinator is not produced.
- The simultaneous-overlap path on a misrouted copy is allowed by the assertions but was not observed.
- The comparison fingerprint covers only order-independent figures.
- `LedgerValidation` still mirrors `FinancialValidation` (ADR-0021's future task).

### 2F: crash recovery with real processes and deterministic barriers (2026-12-20), accepted

Built from approved commit 7f659b5. Provisionally approved, then corrected as the review required, and committed
locally (not pushed). Decision record: [ADR-0021](decisions/0021-process-crash-recovery-experiments.md) (accepted). It holds the failure matrix, the
measured observations and the limitations. Runbook: [`crash-recovery.md`](runbooks/crash-recovery.md).

The stage adds no migration (V1 to V10 unchanged) and changes no business logic. No benchmark was run. The live
`ledgerflow-postgres` was not touched: the build log contains no `55432`, and no `ledgerflow-*` container was stopped
or modified. Stage 2G has not begun.

**Done**
- **`CrashRecoveryIT`** (worker module, 6 experiments). It runs the relay, the reconciliation worker and the recovery
  worker as separate JVMs (`ChildProcess`) against a new disposable database per experiment, plus a broker of its own
  with a fixed loopback port so that it can be restarted.
  - Each crash window is reached through an existing fault hook, wrapped by a **test-only entry point**:
    `CrashRelayMain` (`PublisherFaults` `CLAIMED` / `ACKNOWLEDGED`), `CrashWorkerMain` (`beforeCommit`, plus a
    passive `afterRecord` delivery log) and `CrashRecoveryWorkerMain` (`ParkedRecovery.Faults.afterProcessing`).
  - At the window the child writes an atomic barrier file and parks. The test records the state, sends SIGKILL and
    confirms the death: exit 137 within 30 s, and no live pid. Replacements are the production mains, except where
    delivery evidence is needed (the passive worker).
  - Experiments:
    - S1: relay after its claim;
    - S2: relay after the Kafka acknowledgment;
    - S3: worker after the database commit, before the offset commit;
    - S4: recovery worker after the redrive, before `RECOVERED`;
    - S5: broker restart with its storage kept;
    - S6: PostgreSQL unreachable for the worker.

    The assertions of each are in ADR-0021's failure matrix.
  - Each experiment ends with:
    - outbox state, offsets (unchanged incarnation stamp, never backwards, at the end, every record below them
      marked), markers and recovery state;
    - the order-independent final validation (`LedgerValidation`, with the expectation from the seeded
      `CrashWorkload`);
    - both ledger audits.
- **One production change**, and it is narrow: a package-private overload
  `RecoveryWorker.start(Config, boolean, RecoveryFactory)`, through which the existing path builds `ParkedRecovery`.
  Production behaviour is unchanged. The fault hook stays package-private and is reached only through
  `ParkedRecoveryFaultHooks`, in the persistence test-jar. Production code has no crash switch.
- **Test support**: `TcpProxy.outage()` / `restore()` (cut every connection and refuse new ones), `OffsetStamps`,
  `CrashBarrier`, `DeliveryLog`.
- **Docs**: ADR-0021; the runbook; `testing.md` (suite row; the outdated limitation updated); `architecture.md`;
  README.

**Findings.** No product defect was found, so no product code was fixed. The first targeted run of `CrashRecoveryIT`
failed 2 of 6, both on errors in the new test:
- S4 poisoned the payment that the workload also delivers a second time, so two notifications were parked.
- S5's broker-readiness check expected three contract topics; there are two.

Both were corrected. The second targeted run and the full build passed all 6.

**Review corrections** (after the provisional approval)
- **S5**: a releasable barrier (`CrashWorkerMain … hold`, `duringRecord`) holds one invoice's notifications
  before processing. Before the stop, the test verifies that the held notification is in Kafka, has no marker and
  is unacknowledged. It then restarts the same broker with its storage kept, checks the notification is still
  unfinished, and releases the barrier. Both the held work and the work accepted during the downtime drain. Offsets
  are compared at three snapshots, with nothing claimed between them. Before the correction, everything published
  before the stop had already been processed in both earlier runs.
- **S6**: one and the same record (from the worker's log lines) must fail more often than its business budget
  (2) + 1 during the outage. It must stay unmarked and unacknowledged, never be parked or quarantined, and be
  processed after the restore.
- **S4**: besides the aggregate snapshot, `LedgerValidation.financialRows` compares every column of every
  financial row and marker of the tenant. In the run: 202 rows, all identical.
- **Test-sensitivity checks** (ADR-0021):
  - M1: acknowledging a failed record makes S6 fail;
  - M2: removing the processed-marker check makes S2 and S3 fail;
  - M3: removing `advanceTo`'s in-flight cap is **not detected**, because both callers already skip any partition
    that is not idle.

  Each file was restored byte for byte (`cmp` against a copy taken first, and no `git diff` against 7f659b5).
- **A flaky Stage 2E.1 test fixed (test only).** The first full build after the corrections failed 1 of 416
  persistence tests: `ParkedRecoveryIT.aSlowFirstNotificationNeverLetsAQueuedLeaseExpireUnderAnotherWorker`.
  Both of its items are enrolled due at the same `now()`, and the claim breaks the tie by `failed_record_id`, a
  random UUID (`gen_random_uuid()`). The test assumed that the first parked item is claimed first, which holds only
  about half the time. It now takes "first" to be whichever item worker A claimed. The assertions are otherwise
  unchanged. No product code changed: nothing requires claims to follow parking order. The fixed test passed 6
  targeted runs in a row.
- **Future task**: consolidate `LedgerValidation` and the api module's `FinancialValidation` into one shared
  test-support module. Not done in 2F.

**Measured recovery observations.** S1 to S3 come from the second targeted run (the first full build's figures in
brackets). S4 to S6 come from the third targeted run, after the corrections. These are single
observations, dominated by the configured leases and the 30 s session timeout. They are not performance figures.

| # | Observation |
|---|---|
| S1 | leases reclaimed 7.93 s after the kill [8.02 s] (lease 8 s); 30 rows, 30 markers, 1 copy each |
| S2 | X published twice (offsets 0 and 3 [1 and 5]), second `AlreadyComplete`, one marker; drained 7.47 s [7.43 s] after the kill |
| S3 | offsets still at the group's start after the kill; 8 marked-but-unacknowledged records, 8 redelivered as `AlreadyComplete`; first redelivery 28.8 s after the replacement started |
| S4 | lease taken over and `ALREADY_COMPLETE` recorded 5.95 s after the successor started (lease 6 s); aggregate snapshot and 202 financial rows identical |
| S5 | held `ledger.invoice.v1` partition 3 offset 6; at the stop 25 of 38 published, 23 marked (2 published and unfinished); that partition committed 6 before the stop, 6 after the restart, 8 at the end; broker down 43.3 s; drained 0.81 s after the release; held notification processed once (`Completed`); 0 duplicates, 0 identity changes |
| S6 | `ledger.invoice.v1` partition 5 offset 8 failed 4 times (budget 2), committed offset stayed at 8; 44 failed deliveries, 13 connections refused, a 24.3 s outage; offsets unmoved; nothing parked or quarantined; drained 2.80 s after the restore |

**Verification** (JDK 25, Docker 29.8.0, Apple M3, under `caffeinate -i`)
- Before the corrections: `./mvnw -B clean verify` **BUILD SUCCESS** (18:55 min, 879 tests, 0 failures).
- After the corrections:
  - `CrashRecoveryIT` targeted run: 6 of 6 passed (159.0 s).
  - The first full build failed 1 of 416 persistence tests, on the flaky `ParkedRecoveryIT` test described above.
  - After the test fix, `./mvnw -B clean verify`: **BUILD SUCCESS** in 19:11 min. 879 tests: 0 failures, 0 errors,
    0 skipped. By module (surefire / failsafe): domain 118; events 27 / 12; persistence 20 / 416; worker 59 / 68;
    api 31 / 128.
  - In that build, S4 compared 202 rows. S5 held `ledger.payment.v1` partition 3 offset 13 (committed: 13 before
    the stop, 13 after the restart, 19 at the end). In S6, `ledger.invoice.v1` partition 0 offset 3 failed 4 times
    (budget 2), and its committed offset stayed at 3.
- `python3 -W error::ResourceWarning -m unittest discover -s ledgersim/tests`: 85 tests, OK.
- `python3 -W error::ResourceWarning -m unittest discover -s benchmarks/tests`: 52 tests, OK.
- Sensitivity checks: M1 and M2 detected, M3 not (see above). Every mutated file was restored byte for byte, and no
  production file differs from 7f659b5 except `RecoveryWorker.java`. The build log contains no `55432`.
- Cleanup:
  - after each test, every child is killed and checked;
  - after the class, the experiments' broker is removed (asserted);
  - after the build, no Java process remained and Ryuk removed every Testcontainers container.

**Limitations** (ADR-0021)
- Single broker with no replication: no high-availability claim, and no protection against losing the broker's
  storage.
- One machine, one failure domain.
- S5's stop is not synchronised with records in flight.
- S6 cuts the worker's connections only; PostgreSQL itself is not crashed.
- One worker replica. Small workloads (30 to 38 notifications).
- `LedgerValidation` mirrors `FinancialValidation`'s rules in another module.
- The sensitivity checks cover three safeguards, and one of them (M3) could not be isolated.

### 2E.1: durable, bounded recovery of parked notifications (2026-12-20), accepted with review corrections

Built from approved commit 55f59ba. Provisionally approved at review subject to four corrections and a documentation
fix (below). They were made, and the stage is **committed locally, not pushed**. Decision record:
[ADR-0020](decisions/0020-parked-notification-recovery.md) (accepted). Runbook:
[`recovery-worker.md`](runbooks/recovery-worker.md).

The stage adds the append-only migration V10 and leaves V1 to V9 byte-identical (checksums pinned in `MigrationIT`).
V10 needed no change for the corrections, so its pin is the one submitted for review. The synchronous API is
unchanged. No benchmark was run, the live `ledgerflow-postgres` was not touched, and Stage 2F has not begun.

**Done**
- **V10** adds `consumer_recovery_state` (one row per parked notification) and `consumer_recovery_events` (an
  append-only history, one row per state version, written by trigger). The database enforces:
  - the state machine;
  - a completion backed by a processed-event marker;
  - redrive only from `MANUAL_REVIEW`, by an operator;
  - immutability of identity and history;
  - no `DELETE` or `TRUNCATE`.

  The runtime role may update only the lifecycle columns. V9 evidence is never changed.
- **Leased claims, one at a time.** Each pass claims up to `CLAIM_BATCH` items, one at a time and just before
  processing each, with `FOR UPDATE SKIP LOCKED`, unique tokens and expiry on the database clock. The lease is
  re-checked before processing starts. Every result write is fenced by the token. An expired lease is reclaimed, and
  a stale worker changes nothing (`LEASE_LOST`). A lease that expires *during* processing can overlap two attempts:
  wasted work, but one financial effect.
- **Redrive from stored bytes.** `NotificationProcessor.redrive` runs the same verification and services as a Kafka
  delivery, with no transaction held while processing. It skips only the "already parked" short circuit. A record that
  no longer verifies is rejected, never quarantined. Nothing is republished, no offset is moved, and no operation is
  created.
- **Completion** happens only on `Completed` or `AlreadyComplete`. A failed or uncertain completion write leaves the
  lease to expire, and the next claim records `ALREADY_COMPLETE`.
- **Budgets.** Business failures use a per-round budget with capped exponential backoff, then go to `MANUAL_REVIEW`.
  Rejections go to `MANUAL_REVIEW` at once and count one business attempt. Infrastructure failures never use the
  budget and have no limit: during an outage an item stays `SCHEDULED`, with no terminal state.
- **`RecoveryWorkerMain`**: no Kafka, one thread, a pool of at most 2, timeouts, and a bounded shutdown that stops
  claiming and releases an unstarted claim. It refuses a database without V10. A thread ending without a stop request
  (an `Error`, a bug, an unsolicited interrupt) makes the process exit 2.
- **`RecoveryAdmin`** (`list`, `show`, `redrive --round N`):
  - a strict loopback-only URL check; this guards against misconfiguration and is not authorization;
  - redrive at most once per round: a repeated, raced or delayed request is `STALE` and writes nothing;
  - prior history kept.
- **Guards.** Exact runtime grants (`RuntimeRoleIT`). LedgerBench forbids the V10 privileges and expects 54 triggers
  and 10 migrations.

**Review corrections** (ADR-0020, "Review corrections"; each regression test fails with its fix reverted, where noted)
1. Queued leases: batch claims replaced by just-in-time single claims plus a pre-processing lease check.
   `ParkedRecoveryIT.aSlowFirstNotificationNeverLetsAQueuedLeaseExpireUnderAnotherWorker` fails without the check
   (the slow worker processed work it no longer held).
2. Redrive idempotency across rounds: the redrive requires the expected `MANUAL_REVIEW` round, with a conditional
   update. A stale request returns `STALE` with no history row.
   `ParkedRecoveryIT.aRedriveAppliesAtMostOncePerRoundEvenWhenRepeatedRacedOrDelayed` covers a duplicate arriving after
   the next round was exhausted, then an intentional redrive raced by six operators.
3. Unexpected termination: an unsolicited interrupt is recorded as a failure.
   `RecoveryWorkerIT.anUnsolicitedInterruptIsAnUnexpectedTerminationAndTheSupervisorExitsNonZero` fails without it (the
   supervisor returned 0, not 2). A requested stop still returns 0.
4. Local operator safety: a strict URL shape and a parameter allowlist (`sslmode`, `gssEncMode`). Encoded and
   alternative host spellings, malformed authorities and routing options are refused.
5. ADR-0020's retry table now shows the `REJECTED` counters and states that infrastructure retries have no limit.

**Changed outside the new code**
- The owner `TRUNCATE` probe on `consumer_parked_notifications` in `ConsumerRetryParkingIT` uses `CASCADE`. The V10
  foreign key now stops a plain `TRUNCATE` before the immutability trigger can; with `CASCADE` the trigger still
  refuses it.
- `MigrationUpgradeIT`'s V9 test migrates to `target("9")`, and a V9→V10 test was added.

**Limitations** (ADR-0020): the operator command uses the runtime role (no operator role); fencing is by token, not
authorization; one group per worker; no metrics endpoint; no terminal state during an infrastructure outage.

**Follow-up (tooling, not part of this stage):** during 2E.1, `./mvnw ... install -DskipTests` was seen running the
failsafe integration tests anyway, and a module-only build then picked up a stale persistence jar from the local
repository. Nothing in `.mvn/` or the POMs explains it. It was not investigated. Reactor builds (`-am`) and full
`clean verify` runs are unaffected; every result below comes from them.

**Verification** (results below are from the runs in this session)
- `./mvnw -B clean verify` (Docker 29.8.0, PostgreSQL 18.7 Testcontainers), after the corrections: **BUILD
  SUCCESS**, 16:29 min, 873 tests, 0 failures, 0 errors, 0 skipped. By module (surefire / failsafe): domain 118;
  events 27 / 12; persistence 20 / 416; worker 59 / 62; api 31 / 128. Both ledger audits (`LedgerAudit`,
  `BusinessPostingAudit`) run inside the ITs and report no non-zero rows.
- `python3 -W error::ResourceWarning -m unittest discover -s ledgersim/tests`: 85 tests, OK.
- `python3 -W error::ResourceWarning -m unittest discover -s benchmarks/tests`: 52 tests, OK.
- Regression checks: with the pre-processing lease check removed,
  `aSlowFirstNotificationNeverLetsAQueuedLeaseExpireUnderAnotherWorker` fails. With the interrupt failure recording
  removed, `anUnsolicitedInterruptIsAnUnexpectedTerminationAndTheSupervisorExitsNonZero` fails (0 instead of 2).
  Both fixes were restored before the run above.
- Before review, one flaky test was found and fixed. `RecoveryWorkerIT.aWorkerStoppedMidFlight...` sometimes stopped
  the worker between its claim and its redrive, so the claim was released (the designed behaviour) and the test
  failed. The test now waits until the worker's backend is waiting on the held row lock (`pg_stat_activity`).

### 2E.0: durable failure tracking, bounded retries and parking (2026-12-20), accepted with review corrections

Built from approved commit 6b71cf5. Provisionally approved at review subject to six corrections (below); they were
made and the stage is **committed locally, not pushed**. Decision record:
[ADR-0019](decisions/0019-durable-retry-and-parking.md) (accepted). The work adds the append-only migration V9 and
leaves V1 to V8 byte-identical (checksums pinned in `MigrationIT`). The API is unchanged: reconciliation is still
synchronous by default. This stage builds no retry scheduler for parked notifications, no leases and no operator redrive
(2E.1); payments of parked notifications are recovered by the existing periodic recovery sweeper (2C.1).
It runs no benchmark and makes no performance claim. The live `ledgerflow-postgres` was not touched.

**Done**
- **Classification** (`FailureCategory`). Failures fall into four categories plus contract violations:

  | Kind | Category | Outcome |
  |---|---|---|
  | Environment: connection, timeout, lock, privilege, serialisation; SQLSTATE classes 08, 40, 53, 57, 58, codes 55P03, 42501, 3D000, 3F000; Spring transient types | `INFRASTRUCTURE` | never parked |
  | Record not visible | `RECORD_NOT_FOUND` | quarantined after its durable budget, as before |
  | Failure before verification, including a failed quarantine write | `VERIFICATION_FAILED` | never parked, never taken as complete |
  | Incomplete invoice wake-up | `WAKE_INCOMPLETE` | parked after its budget |
  | Refused or unexpected business processing | `PROCESSING_FAILED` | parked after its budget, never treated as corruption |
  | Contract violation | none | quarantined at once, unchanged |

- **V9 adds three tables**, insert-only for the runtime role and immutable for everyone:
  - `consumer_failed_records`: group, topic, topic id, partition and offset; raw key and value; the claimed event
    identity;
  - `consumer_retry_attempts`: contiguous attempt numbers, category, SQLSTATE, a fixed-template detail, the in-memory
    delivery attempt and the database time;
  - `consumer_parked_notifications`: one per record. Its trigger requires the stored attempt count, the last attempt's
    category, no processed-event marker, and a verified event identity.
- **Processing order.** Every failure of a parsed notification is recorded durably first. If that write fails, the
  original failure is thrown and nothing is acknowledged. Budgets count the stored attempts in the category, so they
  survive restarts and rebalances; infrastructure attempts never count towards a parking budget. Before parking, a
  notification that has completed meanwhile is returned as `AlreadyComplete`. `Parked` is returned, and acknowledged,
  only after the park row has committed. A redelivery with identical bytes is recognised before parsing and writes
  nothing. A different record at the same coordinates is a collision: exact bytes, null versus empty included, and the
  worker fails closed.
- **Worker.**
  - `Parked` is applied like any other handled result, so the 2D.0 and 2D.1 offset, ownership, backpressure and
    shutdown rules are unchanged.
  - Parking happens on database threads only.
  - A WARN line `parked ... acknowledged, NOT reconciled`, and a new counter `parked`.
  - New settings `LEDGERFLOW_RECON_WAKE_ATTEMPTS` (10) and `LEDGERFLOW_RECON_PROCESSING_ATTEMPTS` (5).
  - The worker refuses a database without V9.
- **Financial safety.** Parking writes no marker and changes no financial row. The payment keeps its durable state, and
  the recovery sweep reconciles it once the cause is gone.
- Docs:
  - ADR-0019;
  - pointer notes in ADR-0015 (the in-memory not-found counter is superseded) and ADR-0018;
  - the runbook: V9 prerequisite, settings, the `parked` stat, failure rows, inspection SQL;
  - architecture and testing.
- Tests updated for V9:
  - `MigrationUpgradeIT`: V8 is now migrated with an explicit target, and a new V8→V9 upgrade test;
  - `RuntimeRoleIT`: the three new tables;
  - `MigrationIT`: the V9 checksum;
  - `ProcessingModeStartupIT`: the latest version is now 9;
  - LedgerBench `test_infra`: 47 expected triggers, 9 migrations, and the V9 guard triggers by name.

**Tests added**
- `FailureCategoryTest` (4) covers the classification and budgets.
- `ConsumerSchedulingTest` (+1) shows that a `Parked` result is acknowledged and the later records proceed.
- `ConsumerRetryParkingIT` (10, PostgreSQL) covers:
  - retry exhaustion across restarts (a new processor for each attempt);
  - redelivery of a parked notification writing nothing;
  - the sweep recovering the payment with no marker and no second effect;
  - a notification completed after failing never being parked;
  - infrastructure never being parked;
  - failed evidence writes and failed parking transactions not being acknowledged;
  - not-found counted durably, then quarantined;
  - a parked wake-up;
  - coordinate collisions, with topic incarnations kept apart;
  - concurrent copies;
  - every V9 guard and immutability;
  - both audits.
- `ParkingIT` (5, PostgreSQL and Kafka) uses a test-only trigger that makes PostgreSQL refuse one payment's update. It
  covers:
  - the notification parked, and later records on the same partition reconciled and committed past;
  - redelivery after a rewind adding nothing;
  - the count surviving a worker restart and a rebalance;
  - a failing parking transaction blocking the partition until it succeeds;
  - a V8 database refused;
  - one financial effect per payment, and both audits.

**Verification at the first review (2026-12-20)**
- First full `./mvnw -B clean verify`: BUILD FAILURE in 15:50 min. Of 834 tests, 1 failed:
  `ProcessingModeStartupIT` still expected the latest migration to be V8. I updated that number to 9.
- Rerun of every test of the `api` module after the fix: BUILD SUCCESS, 0 failures. `BenchmarkVerification` was pulled
  in by the test pattern and skipped itself; no benchmark ran.
- Final full `./mvnw -B clean verify` before the review: BUILD SUCCESS in 15:56 min, 834 tests, 0 failures, 0 errors, 0 skipped
  (domain 118; events 27 + 12; persistence 19 + 394; worker 52 + 53; api 31 + 128, surefire + failsafe). This
  includes `ConsumerRetryParkingIT` (10), `ParkingIT` (5), `AsynchronousPipelineIT` (2) and every 2D.0/2D.1 worker
  IT. 813 at 2D.1 plus 21 new: `FailureCategoryTest` 4, `ConsumerSchedulingTest` +1, `ConsumerRetryParkingIT` 10,
  `ParkingIT` 5, and the `MigrationUpgradeIT` V9 upgrade test 1.
- Python: LedgerSim 85 tests OK. LedgerBench 47 tests OK, after the trigger-count update; before it, the count check
  failed at 38 versus 47.

**Review corrections**
1. **Failed-coordinate collisions.** Any failure history at the delivery's coordinates is now compared, byte for byte
   with null versus empty, before parsing, processing or quarantine. This is the same single lookup that recognises a
   parked redelivery (`ConsumerFailureRepository.findEvidence`). Before, coordinates that had failed but were not
   parked were compared only on another failure, so a different valid message could succeed there.
2. **Durable budgets only.** `RECORD_NOT_FOUND` uses the durable count of its own category, not
   `max(in-memory attempt, durable count)`. Two `ConsumerProcessingIT` cases had reached the budget through an
   in-memory attempt of 3; they now deliver three times, with the same assertions. One of them also shows that an
   in-memory attempt of 99 alone does not quarantine.
3. **Verification and quarantine failures.** A new category, `VERIFICATION_FAILED`, covers a failure that is not
   environmental and happens before the notification was verified: reading or comparing it, or writing its
   quarantine. Such a failure is never parked and never answered `AlreadyComplete` on its unverified event id. V9 now
   requires a verified event id for parking.
4. **Topic identity.** A `Parked` result requests the same identity recheck as a quarantine.
5. **Benchmark privilege guards.** The LedgerBench forbidden-privilege probe is generated from a checked list
   (`FORBIDDEN_PRIVILEGES`). It now covers `UPDATE`, `DELETE`, `TRUNCATE` and `TRIGGER` on the three V9 tables.
6. **Documentation.** The 2C.1 periodic sweeper is distinguished from the future parked-notification retry
   scheduler. Evidence exists only when its write succeeds. The marker check at parking time does not block a later
   genuine completion. A stale runbook line ("no scheduled sweeper yet") is corrected.

Regression tests for the corrections:
- `ConsumerRetryParkingIT`: three new tests, and updated V9 guard cases;
- `ReconciliationConsumerTest`: one new test;
- `FailureCategoryTest`: one new test;
- LedgerBench: three new tests.

Each correction was reverted once to confirm its test fails (ADR-0019 Verification):
- evidence compared only for parked records: the replacement-collision test failed;
- `max` restored: the durable not-found test and the `ConsumerProcessingIT` not-found test failed;
- verification ignored: the forged-notification test failed;
- identity recheck removed: the parked-identity test failed.

The generated privilege probe was run once against a throwaway `ledgerflow-probecheck` container (PostgreSQL 18.7,
no published port, V1 to V9 applied). It reported `[]`, and after three grants it reported exactly those three. The
container was removed. V9 was corrected and re-pinned; V1 to V8 are byte-identical to 6b71cf5.

**Verification after the corrections (2026-12-20)**
- Full `./mvnw -B clean verify`: BUILD SUCCESS in 15:51 min, 839 tests, 0 failures, 0 errors, 0 skipped (domain 118;
  events 27 + 12; persistence 20 + 397; worker 53 + 53; api 31 + 128, surefire + failsafe). That is 834 before the
  corrections plus 5 new tests: `FailureCategoryTest` +1, `ReconciliationConsumerTest` +1, `ConsumerRetryParkingIT`
  +3 (13 in all). It includes `ParkingIT` (5), `AsynchronousPipelineIT` (2) and every 2D.0/2D.1 worker IT.
- Python: LedgerSim 85 tests OK; LedgerBench 50 tests OK.

**Known limitations** (ADR-0019, "Consequences and limitations")
- An infrastructure failure, or a failure before verification, still blocks its partition indefinitely. This is
  deliberate.
- Parked notifications are not retried; their payments are recovered by the sweeper (retrying parked notifications
  is 2E.1).
- Parking is tracked per coordinates.
- Classification uses exception types and SQLSTATEs.
- Each delivery now makes one extra lookup. Its cost has not been measured.

### 2D.1: bounded partition scheduler (2026-12-20), accepted with review corrections

Built from approved commit a8a9533. Provisionally approved at review subject to three corrections (below); they were
made and the stage is **committed locally, not pushed**. Decision record:
[ADR-0018](decisions/0018-bounded-partition-scheduler.md) (accepted). No migration (V1 to V8 unchanged against
a8a9533), no API change (synchronous reconciliation stays the default), no retry parking (2E), no benchmark, no
performance claim. The live `ledgerflow-postgres` was not touched.

**Done**
- **Polling separated from database work.** Each consumer's poll thread is the only caller of its `KafkaConsumer`
  (apart from the thread-safe `wakeup()`); records run on a bounded executor of `processingThreads` (default 4) and
  complete through a queue that wakes the poll. Slow transactions and long invoice wake-ups no longer stop polling.
- **Scheduling.** At most one record in flight per partition (also across ownership periods of the same consumer),
  strict offset order within a partition, round-robin across partitions, backoff per partition.
- **Bounds.** Tasks ≤ `processingThreads`; records held ≤ `maxBufferedRecords` (default 500), with a per-partition
  pause at `maxPollRecords`; the pool is `concurrency × processingThreads` connections; the poll thread keeps polling
  while every partition is paused. Every blocking poll-thread request is bounded by `requestTimeout` (default 5 s) and
  metadata work by a per-iteration budget; the settings refuse a worst-case gap between polls above 150 s (half of
  `max.poll.interval.ms`).
- **Offsets.** The 2D.0 rules (topic-id stamp, halt, gaps, pending commits retried without new records) are kept. The
  watermark is also capped at the record in flight and the first buffered record. Completions carry the ownership
  epoch; one from a revoked or lost ownership is discarded (`staleCompletions`) and moves no offset. Commits stay
  synchronous, once a partition is quiescent or its handled prefix has waited 1 s.
- **Rebalance and stop.** Revocation waits up to `requestTimeout` for in-flight work, commits the handled prefix and
  abandons the rest (`abandoned`); loss commits nothing. Stop dispatches nothing new, waits up to `shutdownTimeout`,
  commits handled prefixes only, closes the client and the executor; the worker aborts blocked connections after its
  stop bound and throws if any consumer or database thread is still alive.
- New settings `LEDGERFLOW_RECON_PROCESSING_THREADS`, `..._MAX_BUFFERED_RECORDS`, `..._REQUEST_TIMEOUT_MS`; new
  counters `dispatched`, `staleCompletions`, `abandoned`, `pausedPolls`, `maxBuffered`, `maxInFlight`.
- Docs: ADR-0018; pointer notes in ADR-0015 and ADR-0017; runbook (configuration, how it runs, new log lines and
  failure rows, stop behaviour); architecture; testing.

**Review corrections**
- **Backpressure across rebalances.** Partitions assigned inside `poll()` started unpaused and could be fetched in
  that same poll, past the capacity check made before it. `onPartitionsAssigned` now re-applies the pause rules. A
  last-resort guard keeps no record beyond `maxBufferedRecords`: the rest of the fetch is sought back, the partition
  paused, and the records fetched again later. They are never acknowledged, never lost, and counted in `refetched`.
- **Commit-retry busy loop.** Once a commit-retry deadline had passed while the commit was not eligible (a record in
  flight before the 1 s commit interval, or an identity check blocked by in-flight work), the poll timeout stayed
  zero. The timeout now counts only deadlines still ahead, including the commit interval. Failed commits are still
  retried without new records.
- **What `maxBufferedRecords` bounds**: records the application retains (buffered plus in flight), not JVM memory,
  record sizes or the Kafka client's fetch buffers (ADR-0018 section 3, runbook).
- Tests: three deterministic `ConsumerSchedulingTest` cases:
  - reassignment at the bound;
  - a client that ignores pauses;
  - a due-but-blocked retry, with the mock honouring poll timeouts.

  Reverting each fix makes its test fail. After the corrections, the four consumer unit test classes passed 15
  consecutive runs.

**Verification after the corrections (2026-12-20)**
- `./mvnw -B clean verify`: BUILD SUCCESS in 15:57 min, 813 tests, 0 failures, 0 errors, 0 skipped (domain 118;
  events 27 + 12; persistence 15 + 383; worker 51 + 48; api 31 + 128, surefire + failsafe), including
  `ConsumerSchedulingTest` (12), `SchedulerIT` (4) and `AsynchronousPipelineIT` (2: final financial validation and
  both audits).
- Python: LedgerSim 85 tests OK, LedgerBench 47 tests OK (`-W error::ResourceWarning`).

**Verification at the first review gate (2026-12-20)**
- `./mvnw -B clean verify`: BUILD SUCCESS in 16:00 min, 810 tests, 0 failures, 0 errors, 0 skipped (domain 118;
  events 27 + 12; persistence 15 + 383; worker 48 + 48; api 31 + 128, surefire + failsafe). `AsynchronousPipelineIT`
  (2 tests, packaged worker processes on the new defaults, final financial validation and both audits) passed.
- Python: LedgerSim 85 tests OK, LedgerBench 47 tests OK (`-W error::ResourceWarning`).
- New: `ConsumerSchedulingTest` (9), `SchedulerIT` (4: blocked partition, a database call longer than
  `max.poll.interval.ms` with no rebalance, revocation in flight with a harmless late financial commit, bounded and
  replay-safe close while blocked in the database; ledger and business-posting audits after each), +2
  `PartitionProgressTest`, +2 `ConsumerSettingsTest`. The three consumer unit classes passed 15 consecutive runs.
- Mutation check: removing each scheduler safeguard (epoch check, cross-epoch single in-flight, global pause,
  per-partition pause, thread cap, quiescence rule for commits, gap advance while busy, acknowledging in-flight work
  at stop) makes at least one test fail. Two first survived and led to a new test (per-partition pause) and a fix
  (the `PartitionProgress` watermark was not capped at buffered and in-flight records; the caller's check alone
  enforced it).
- Test changes to existing tests: one `ReconciliationConsumerTest` assertion relaxed for pipelining (a commit of
  offset 1 under the old topic identity is allowed before the recreation is discovered; never trusted later); one
  `OffsetTrackingIT` precondition now waits, bounded, for the second transaction marker (it failed once reading the
  end offset too early: a race in the test).

**Not done / limits**
- No retry parking: a record that never succeeds still blocks its partition (2E).
- Nothing measured: throughput, latency, wake-up cost, effect of `processingThreads` on lock contention.
- Broker restart, and a process kill between a database commit and the offset commit, still untested.
- Concurrent partitions may shift which payment takes an over-subscribed invoice's residual; checked by invariant.

### 2D.0: reliable offsets, assignment ownership and topic-incarnation-aware quarantine (2026-12-20), accepted with review corrections

Built from approved commit b148a44. Conditionally approved at review subject to three corrections (below); they were
made and the stage is **committed locally, not pushed**. 2D.1 (bounded partition scheduler, per-partition backoff,
polling during slow database work, the wake-up bound) is recorded above. No retry parking, no distributed benchmark, no
benchmark run, no performance work. The consumer's execution model is unchanged: one thread, partitions in turn,
thread-wide backoff. Decision record: [ADR-0017](decisions/0017-reliable-offsets-ownership-and-topic-incarnations.md)
(accepted). The live `ledgerflow-postgres` was only read, read-only, around the test runs
(`default_transaction_read_only=on`: 7 successful migrations, highest V7) and was not migrated. V1 to V7 are
byte-identical (pinned).

**Done**
- **Offset tracking** (`PartitionProgress`, one per partition per ownership period): the watermark is the contiguous
  handled prefix. After every poll, empty ones included, it moves over offset gaps to the consumer's position (the
  loop seeks back to the first unhandled record whenever a partition stops early, so the position never runs ahead
  of unhandled work), and never past a failed record. Commits go out with `commitSync` for every partition beyond
  its last commit. A failed commit stays pending and is retried with backoff (`min(base × 2^(n-1), max)`) while the
  partition is owned, also without new records. Committed offsets never decrease within one intact topic
  incarnation; a recreated topic starts a new sequence.
- **Ownership**: on revocation, one bounded commit of the handled prefix, then the state is discarded. On loss,
  the state is discarded with no commit. A new assignment starts from fresh state (new epoch, retry counts at 1).
  Database work committed before a rebalance is redelivered and found complete. Markers, quarantine rows and the
  Stage 1 unique keys are unchanged.
- **Topic identity** (`TopicIdentity`, one `Admin` client per worker): the topic id is established on assignment.
  Commit metadata is `ledgerflow.v1 topic_id=<uuid>`. Without an established id, nothing is processed or committed.
  The id is verified again after a quarantine, a collision or an offset regression; if it changed, the state is
  discarded and the new incarnation is re-read from its beginning. `Delivery` carries the verified topic id.
- **V8** (append-only): `consumer_quarantine.topic_id`; unique per (group, topic, topic id, partition, offset);
  `CHECK (topic_id IS NOT NULL) NOT VALID` for new rows; reserved Kafka ids refused; V7 rows keep NULL, unique
  among themselves (partial index). No row changed, no grant changed. The worker refuses to start without V8.
- **Docs**: ADR-0017; ADR-0015 pointer; runbook (offsets, new log lines, safe topic recreation, offset-regression
  recovery); `architecture.md`, `testing.md`, `data-contracts.md`. LedgerBench's guard test pin updated from 7 to 8
  migrations; V8 adds no trigger, so 38 stays. A benchmark database must now be at V8 for the guard to pass.

**Review corrections**
1. **Verified start.** An ownership's start is set once, from the verified assignment: the trusted committed offset
   or the earliest retained offset, with an explicit seek. It is no longer inferred from the first record or the
   position after an empty poll, which left an ownership whose only offsets were gaps one offset behind for ever.
2. **Unstamped offsets are not trusted.** A committed offset without the incarnation stamp (2C.x, or by hand)
   replays from the earliest retained offset, like a stale stamp or none (`unstampedOffsets`, WARN). No operator
   override is offered. Upgrading a 2C.x group replays each partition once; every record is found complete.
3. **Same-incarnation regression halts.** A stamped offset beyond the log's end at assignment, or a record or
   position below the ownership's start or watermark with an unchanged topic id, pauses the partition and re-commits
   the group's offset unchanged with `... halted=offset-regression`, so every later owner stays halted, even after
   the log grows past it. Operator recovery in the runbook (stop, investigate, reset to earliest, restart: replay).
   Before the correction the worker re-handled and kept the higher committed offset, which could skip new records
   after a restart. Topics must still be recreated with workers stopped; online recreation is not claimed safe.

**Verification** (JDK 25, Docker Desktop, Apple M3 on battery under `caffeinate -i`; disposable Testcontainers
PostgreSQL 18.7 and Kafka 4.4.0)

| Check | Result |
|---|---|
| `./mvnw -B clean verify` (all modules, final code, after the review corrections) | BUILD SUCCESS in 15:33 min: domain 118; events 27 unit + 12 IT; persistence 15 unit + 383 IT; worker 35 unit + 44 IT; api 31 unit + 128 IT; 0 failures, 0 errors, 0 skipped |
| Before review | full build green in 14:43 min (worker 32 unit + 41 IT). One earlier run had failed only on `ProcessingModeStartupIT`, still expecting version 7; corrected |
| `ReconciliationConsumerTest` (13), `PartitionProgressTest` (4) | offsets, gaps, pending commits, ownership, identity; review corrections: only-skipped-offsets partition reaches zero lag from its verified start, unstamped offset replayed, same-incarnation regression halts (also after reassignment), stamped offset beyond the end halts at assignment. 15 consecutive clean runs after fixing a race in one new test (a record appended before its failure was scripted) |
| Mutation checks | as submitted: 8 safeguards each caught. Corrections: trusting unstamped offsets, no beyond-end check, no mid-ownership halt, ignoring the halt stamp: each caught |
| `OffsetStartIT` (3, own broker) | an ownership whose only offset is a real transaction marker reaches the end offset with nothing delivered; unstamped and stale-stamped offsets replay from the earliest offset; a beyond-end offset halts, stays halted across a restart after 12 records pass it, and the operator reset replays everything |
| `OffsetTrackingIT` (5), `TopicRecreationIT` (1), `ReconciliationWorkerIT` (10) | as before review; their group positioning now commits stamped offsets, as a worker would (unstamped ones are now replayed) |
| `ConsumerProcessingIT` (20), `MigrationUpgradeIT` (19), `MigrationIT` (8) | incarnation-aware quarantine; V7→V8 keeps V7 evidence with no invented topic id; V8 pinned |
| LedgerSim unit tests (`-W error::ResourceWarning`) | 85 OK |
| LedgerBench unit tests | 47 OK (migration-count pin 7 → 8) |
| Live `ledgerflow-postgres` (read-only session) | 7 successful migrations, highest V7: unchanged |

**Limits**
- Records carry no topic id. A topic recreated **while** a worker owns it can be handled under the old id until the
  next verification (quarantine, collision, regression, rebalance). Valid notifications are unaffected. An invalid
  record may be quarantined under the old id and again, correctly, on re-read; its bytes are never lost. A
  recreation *during* an assignment is tested only with `MockConsumer`; the real-broker test covers recreation with
  workers stopped plus a stale stamped offset.
- A real log truncation was not produced: the halt is tested with a committed offset beyond the end of the log
  (real broker) and a mid-ownership regression through `MockConsumer`. Records Kafka lost are not recovered.
- Records deleted by retention before they were handled are skipped by the reset to the earliest offset, as before.
- Not tested: a process kill between the database commit and the offset commit, a broker restart.
- One `describeTopics` per topic per assignment and per batch with a quarantine, plus three offset reads per
  assignment. Not measured.

### 2C.1: asynchronous acceptance and the periodic recovery sweeper (2026-12-19), accepted with review corrections

Built from approved commit 038462d. The asynchronous architecture was approved at review, subject to four corrections
(below). They were made, and the stage is **committed locally, not pushed**. 2D not started; no distributed benchmark.
No migration (V1 to V7 unchanged, `git status` clean under `db/migration`). Synchronous processing stays the default.
Decision record: [ADR-0016](decisions/0016-asynchronous-acceptance-and-recovery-sweeper.md) (accepted). Runbooks:
[`processing-modes.md`](runbooks/processing-modes.md) (starting and stopping API, relay, worker and sweeper
independently), [`recovery-sweeper.md`](runbooks/recovery-sweeper.md).

**Incident during this stage (live database).** An early version of `ProcessingModeStartupIT` passed its overrides as
Spring *default* properties, which `application.yaml` outranks. Two test contexts therefore started against the local
compose database (`127.0.0.1:55432`, the default URL), and Flyway applied **V6 and V7 to the live
`ledgerflow-postgres`** (Flyway log, 20:26:38 local time; it had been at V5). The database held no rows (all
business, outbox and consumer tables count 0, read-only check). Only those two migrations' schema objects and grants
were added; no data was written and no request was served. The test was fixed before any further run. It now uses
command-line arguments (highest precedence), an unreachable database, invalid credentials and Flyway disabled, and a
control test shows valid combinations start under the same settings. A rerun's log contains no `55432`, and the live
history stayed at 7 rows. Reverting the live database to V5 is the user's decision (it is destructive); nothing was
reverted. **Decision at review: the live database stays at V7.** Its volume is not deleted, reset, rebuilt or rolled
back.

**Read-only verification of the live database (review correction 1).** Every query ran in a session with
`default_transaction_read_only=on` (confirmed `on` in the output). `flyway_schema_history` has 7 rows, all
`success = t`: V1 `baseline` (installed by the admin role, as in Stage 1A), and V2 to V7 installed by
`ledgerflow_migrator`. Scripts and descriptions match the repository. Flyway checksums computed from the approved files
(CRC32 over each line, as Flyway computes them; the files are identical to commit 038462d) match all seven stored
checksums: V1 189266098, V2 -750000593, V3 -1738439536, V4 -992227413, V5 -332725770, V6 2102566050,
V7 -1713017898. All 12 tables other than the history hold **0 rows**: allocations, consumer_processed_events,
consumer_quarantine, invoices, journal_lines, journal_transactions, outbox, payment_ingest, payment_ingest_conflicts,
payments, reconciliation_exceptions and tenants. No financial data was written.

**Review corrections**
1. Live database verified read-only (above); the incident record is kept.
2. **Fail-closed database isolation guard** (`dev.ledgerflow.testsupport.DisposableDatabases`, shared via the
   persistence test-jar). It is an allow-list of the Testcontainers databases this JVM started and registered
   (loopback, exact mapped port), not a blocklist of 55432. It is enforced on every api application context
   (`DatabaseIsolationInitializer`, test `spring.factories`, on the effective URLs before any bean exists), on every
   subprocess (`ServiceProcess`, before launch), and in the persistence and worker URL helpers and the relay's
   fault-injection proxy. The unreachable sentinel is allowed only with Flyway disabled. Regression tests:
   `DisposableDatabasesTest` (6) and `DatabaseIsolationIT` (4: overridden runtime URL, overridden Flyway URL, missing
   URL, sentinel with Flyway on). With the initializer removed, all 4 `DatabaseIsolationIT` tests fail.
3. **Processing-mode validation before the context refreshes** (`ProcessingModeInitializer`, main
   `spring.factories`). It runs before any DataSource or Flyway exists. In
   `ProcessingModeStartupIT.aRejectedConfigurationNeverMigratesARealDatabaseWithFlywayEnabled`, a fresh, bootstrapped,
   disposable database with Flyway enabled still has 0 tables after four rejected configurations, while a valid
   configuration migrates its twin to V7. With the initializer removed, that test fails: the rejected configuration
   created tables before `ApiConfiguration` refused it.
4. **Wording**: ADR-0016, architecture, testing, both runbooks, README and the pipeline test now say that Kafka
   delivery stays at least once, and that what is exactly once is the financial effect and the one processed-event
   marker per (consumer group, event id).

**Done**
- **Processing modes**: `ProcessingMode` (`synchronous` default, `asynchronous`), strict parsing.
  `asynchronous` + `none` and unknown values refuse to start (`ProcessingModeInitializer`, before the context
  refreshes, so before Flyway; repeated in `ApiConfiguration` and the service constructors). `synchronous` + `outbox` remains the diagnostic mode.
- **Asynchronous API**: issuance commits invoice + journal + outbox row without the inline wake-up; ingestion commits
  delivery + receipt + outbox row without inline reconciliation. New `DEFERRED` status for `reconciliation` and
  `wake_up` (`more_pending` null). It means "this request did not reconcile", not "pending". Status codes, idempotency
  outcomes, conflict evidence, status URLs, money strings and post-commit lookup handling are unchanged. The API never
  talks to Kafka. OpenAPI updated.
- **Recovery sweep** (`RecoverySweep`, persistence, Kafka-free): bounded passes (tenant batch × page × rounds) over
  the existing cursor sweep; tenants listed with pending work (`PaymentRepository.findTenantsWithPendingWork`);
  round-robin pages; rotation; per-tenant cursors kept across passes; structured, redacted `PassReport` /
  `FailureReport`. It recovers PENDING_EVALUATION payments, and AWAITING_INVOICE payments whose invoice exists. It
  never touches the outbox and writes no markers.
- **Sweeper process** (`worker/…/sweeper`): `RecoverySweeper` (one thread; interval / backlog delay / doubling backoff;
  `pg_try_advisory_lock(int,int)` on a dedicated connection, evicted if the unlock is unconfirmed; bounded close;
  health), `SweeperSettings`, `SweeperStats`, `RecoverySweeperMain` (exit 0 / 1 / 2). It has no Kafka configuration.
- **LedgerSim**: `replay --processing asynchronous` (ingestion exact, DEFERRED required; `--verify` refused) and
  `verify --check async` (order-independent figures exact; RECONCILED + NEEDS_REVIEW sum, PENDING = 0, allocation
  bounds). `FakeApi` answers asynchronously on request.
- **Java oracle**: `FinancialValidation.validateFinalOrderIndependent` and `expectedAllocatedByInvoice` (per-invoice
  `min(amount, Σ payments naming it)` from the raw deliveries).
- **Docs**: ADR-0016, two runbooks, `architecture.md`, `testing.md`, README, `ledgersim/README.md`, OpenAPI, worker
  POM description, `application.yaml`. The LedgerBench guard needed no change (no migration, trigger or grant
  change); its 47 tests pass.

**Verification** (JDK 25, Docker Desktop, Apple M3; disposable Testcontainers PostgreSQL 18.7 and Kafka 4.4.0; run
under `caffeinate -i`)

| Check | Result |
|---|---|
| `./mvnw -B clean verify` (all modules, after the review corrections) | BUILD SUCCESS in 15:19 min: domain 118; events 27 unit + 12 IT; persistence 15 unit + 380 IT; worker 18 unit + 34 IT; api 31 unit + 128 IT; 0 failures, 0 errors, 0 skipped. The build log contains no `55432`; the live database was unchanged afterwards (7 history rows, every table 0 rows, read-only) |
| LedgerSim unit tests (`-W error::ResourceWarning`) | 85 OK (76 before; `test_async.py` adds 9) |
| LedgerBench unit tests | 47 OK |
| `ProcessingModeTest` (2), `ProcessingModeStartupIT` (4) | refused combinations and values; valid ones start with the same unreachable database; with Flyway enabled on a fresh disposable database, 4 refusals leave 0 tables and a valid configuration migrates to V7 |
| `DisposableDatabasesTest` (6), `DatabaseIsolationIT` (4) | the isolation guard refuses unregistered, missing and overridden URLs before any connection; the sentinel only with Flyway off |
| `AsynchronousProcessingIT` (5), `AsynchronousApiIT` (3) | DEFERRED at service and HTTP level; replays, duplicates, payment/event/invoice conflicts unchanged; 2^53+1 exact; post-commit lookup failures keep 202/201 and claim no state |
| `RecoverySweepIT` (6) | fairness (small tenant done in pass 1 beside a 60-payment tenant), rotation, 25 failing payments cannot starve 5 healthy ones, lost published notifications recovered with the outbox byte-identical, 4 sweepers racing 4 Kafka-path processors: allocated exactly 1000 |
| `RecoverySweeperIT` (7), `SweeperSettingsTest` (3) | no Kafka; idle cadence; skip while locked; whole-pass backoff (7 failed passes in ~2 s at 100 to 400 ms, not a spin); locked payment reported with SQLSTATE 57014 while 5 others reconcile; bounded close; unhealthy exit 2 |
| `FinancialValidationIT` (16) | the order-independent validation passes a correct ledger and reports all 12 introduced defects, a wrong per-invoice expectation and an under-applied payment |
| `AsynchronousPipelineIT` (2, 134 s) | 1500-event LedgerSim replay accepted with **no broker in existence** (the relay refused to start, exit 1): 0 mismatches, every payment PENDING_EVALUATION, 0 allocations, 0 published. Then relay SIGKILLed after 20 of 1437 notifications (35 in the pre-review run; the kill point depends on timing) and worker SIGKILLed after 6 markers; successors drained: 1437 rows published, exactly 1437 processed-event markers (one per event for the group; Kafka may redeliver after the kills, so this is not a delivery count), 0 quarantined. `verify --check async` 0 differences, order-independent validation clean for 3 tenants, both audits clean. A second full replay: snapshot unchanged, no new outbox row. Notifications deleted from Kafka after publication: 0 markers, payments waiting, recovered by the sweeper, outbox rows unchanged. Sweeper-then-worker: 8 `UNCHANGED` markers, allocations unchanged. Simultaneous race: each invoice exactly 900. Locked payment: reported once, the 9 others reconciled, then recovered |

Not measured: the cost of the sweeper queries on large tables (no new index), reconciliation latency in asynchronous
mode. No performance claim is made.

### 2C.0: Kafka reconciliation consumer and durable processing state (2026-12-19), accepted with review corrections

Built from approved commit 156c034. Architectural decisions approved at review; three scoped corrections were made
before the local commit (below). **Committed locally, not pushed.** 2C.1 not started.
The HTTP API is unchanged and still reconciles synchronously by default; no endpoint was switched to asynchronous
acceptance. No background sweeper, no advanced retry handling, no offset batching or partition scheduling, no
performance work, no benchmark run. V1 to V6 byte-identical (pinned). The live `ledgerflow-postgres` still reports
Flyway version 5 (one read-only query); Compose Kafka stayed stopped. Every test used disposable Testcontainers
PostgreSQL 18.7 and Kafka 4.4.0. Decision record: [ADR-0015](decisions/0015-reconciliation-consumer-and-processing-state.md)
(accepted). Runbook: [`runbooks/reconciliation-worker.md`](runbooks/reconciliation-worker.md).

**Done**
- **V7** (append-only): `consumer_processed_events` (PK consumer group + event id; tenant-scoped FKs; insert trigger:
  derived identity, stored record hash, `message_sha256` = SHA-256 of the V6 SQL-rebuilt wire bytes, payment delivery
  `PROCESSED`/`DUPLICATE_PAYMENT` with an evaluated payment, invoice with no payment still `AWAITING_INVOICE`, database
  time) and `consumer_quarantine` (unique coordinates per group, raw key/value bytes, 15 reasons, bounded detail,
  claimed unverified identity, database time). Both: no UPDATE/DELETE/TRUNCATE (triggers, not granted). Runtime role:
  SELECT, INSERT. Grant function replaced and re-applied.
- **`NotificationProcessor`** (persistence, Kafka-free): topic → type, strict parse, tenant-scoped record lookup with
  bounded not-visible retries, field-for-field comparison with the notification rebuilt from the stored row,
  eligibility, marker check, then the existing services. Never reads a financial value from the message.
- **`ReconciliationService.BeforeCommit`**: the only change to financial code. Runs inside the reconciliation
  transaction on every path, after all locks and writes (lock order reference → invoice → payment unchanged; the
  marker key is the last lock), retried with it. A payment's marker and its allocation/journals/review commit together.
- **Invoice wake-up**: bounded rounds of `reconcileAwaiting`; any failure or leftover → exception (no marker, no
  acknowledgment); marker only once nothing waits, enforced again by V7.
- **Worker** (`worker/…/reconciliation`): `ReconciliationWorker` (1 to 8 consumer threads, group
  `ledgerflow.reconciliation.v1`, both topics, `enable.auto.commit=false`, one bounded pool), `ReconciliationConsumer`
  (per partition in offset order; `commitSync` of the contiguous processed prefix; on failure seek back, stop the
  partition, doubling backoff; quarantine before acknowledgment; harmless commit failures), bounded shutdown that
  aborts DB connections and throws if a thread survives; `ConsumerSettings` (validated bounds), `WorkerStats`,
  `ReconciliationWorkerMain` (environment config; started with `PropertiesLauncher`, the jar's default entry point stays
  the relay). `LogSafety` and `DatabaseSettings.serverOptions` made public for reuse; behaviour unchanged.
- **Docs**: ADR-0015, runbook, `architecture.md`, `data-contracts.md` (consumer requirements now implemented, and how),
  `testing.md`, README, worker POM description. LedgerBench guard: expected triggers now derived as 38 (V7 adds 6),
  migrations 7, and the consumer tables' UPDATE/DELETE/TRUNCATE added to the forbidden runtime privileges.

**Verification** (JDK 25, Docker Desktop 29.8.0, Apple M3)

| Check | Result |
|---|---|
| `./mvnw -B clean verify` (all modules) | BUILD SUCCESS: domain 118; events 27 unit + 12 IT; **persistence 5 unit + 367 IT** (350 before); **worker 15 unit + 25 IT** (11 + 18 before); api 31 unit + 114 IT; 0 failures, 0 skipped |
| LedgerSim unit tests | 76 OK |
| LedgerBench unit tests | 47 OK (trigger count 38, migrations 7) |
| `ConsumerProcessingIT` (16, PostgreSQL) | marker commits with the reconciliation, redeliveries `AlreadyComplete`; crash at `HOOK_RAN` rolls back marker and allocation, then exactly one effect; duplicate business payment first: one allocation; two groups: own markers, one effect; invoice not marked after one incomplete round, V7 refuses the premature marker, redelivery completes; a waiting payment failing on every attempt keeps the invoice unmarked, then completes; 9 forgeries → `RECORD_MISMATCH`, raw bytes and coordinates stored, details name no values, financial snapshot unchanged; cross-tenant and nonexistent → retried, then `RECORD_NOT_FOUND`, same-offset redelivery not stored twice; `PAYMENT_CONFLICT` → `RECORD_NOT_ELIGIBLE` with the payment still pending; `EVENT_CONFLICT` id → `RECORD_NOT_FOUND`; 8 contract-violation cases; 8 concurrent copies → 1 allocation, 1 marker; 7 × 300 against 1000 plus the invoice notification, all concurrent → allocated exactly 1000, applied total 1000, 8 markers; V7 guards and immutability (runtime role and owner) |
| `ReconciliationWorkerIT` (7, PostgreSQL + Kafka) | relay + worker in the default group: 6 notifications, exact states and outcomes; invoice notification while payments cannot be updated: committed offset unchanged, no marker, then caught up with all three payments reconciled; revoked marker INSERT: offset unchanged and payment still `PENDING_EVALUATION`, no allocation (atomic), then `MATCHED`; revoked quarantine INSERT: offset unchanged, nothing stored, then one row with exact bytes and coordinates; keyless, non-object, 2 forged, cross-tenant and conflicting records: 6 quarantined and acknowledged, no allocation, genuine one then reconciled; seeds 20261219 and 42, shuffled creation and publication with duplicates over two tenants with identical references: exact allocations (1000, 700, 1000, 0), states, `{600, 400, 0}` for the over-subscribed invoice, 5 allocations per tenant, no cross-tenant link, duplicates observed, none quarantined; V6 database refused; close of a 3-thread worker < 8 s |
| Failure paths really ran | the worker log shows each injected failure as `not processed (attempt N); not acknowledged` (permission denied on both V7 tables, wake-up SQLState 42501, not-visible retries) followed by recovery |
| Audits | every test ends with `LedgerAudit` and `BusinessPostingAudit` clean |
| `MigrationUpgradeIT` V6 → V7 (new) | V6 database with records and notifications: every row and outbox row unchanged, no markers or quarantine invented, audits clean, grants correct; an old notification is processed afterwards. The V5 → V6 test now stops at target 6 |
| `MigrationIT`, `RuntimeRoleIT` | V7 pinned (`2fdf2ed3...`, as submitted); exact grant list includes both tables (SELECT, INSERT only) |
| Repeatability | `ConsumerProcessingIT` and `ReconciliationWorkerIT` passed in the full build and in two further runs |
| Worker jar | `PropertiesLauncher` with `-Dloader.main=…ReconciliationWorkerMain` against a closed port: exit 1 within ~1 s, one redacted line, the password not in the output |

**Review corrections** (ADR-0015 sections 6 and 7)
1. *Quarantine coordinate collisions fail closed.* On a `(group, topic, partition, offset)` conflict the stored key
   and value are compared byte for byte, nullness included; a different record throws
   `QuarantineRepository.CollisionException` (logged at ERROR with the coordinates and which side differs), is not
   acknowledged, and the stored row stays unchanged. Previously it would have been acknowledged as "already recorded".
2. *Safe quarantine details.* The detail is no longer parser text: the codec's messages quoted input (Jackson
   snippets, unknown field names), and an escaped NUL in a field name would have made the quarantine write itself fail
   (PostgreSQL `text` cannot hold NUL) and stalled the partition. Contract violations store a fixed template; other
   details use verified tokens only; `safeDetail` reduces to printable ASCII and bounds; V7 adds
   `consumer_quarantine_detail_printable` and a `TenantId`-format check on `claimed_tenant_id`. Raw bytes unchanged
   in `record_key`/`record_value`.
3. *Unexpected consumer-thread termination.* Consumers catch `Throwable`, close their client and report to the worker
   unless stopped; `failure()`, `isHealthy()`, `awaitFailureOrClose()`; `ReconciliationWorkerMain.supervise` closes the
   worker and the process exits with status 2 (1: could not start; 0: requested stop). `close()` is idempotent.
- V7 was corrected before approval: SHA-256 re-pinned to `11e9bcce743800435f824e85486a47053674e7074ecdb682f612d94044cd2d19`
  (was `2fdf2ed3...`, never committed or applied outside disposable test databases). V1 to V6 unchanged.
- Recorded as 2D requirements: topic-incarnation-aware quarantine identity; retrying failed offset commits when no
  new records arrive; bounding long invoice wake-ups against `max.poll.interval.ms`; safe rebalance handling,
  per-partition backoff and incarnation identity.

| Check after the corrections | Result |
|---|---|
| `./mvnw -B clean verify` | BUILD SUCCESS: domain 118; events 27 unit + 12 IT; **persistence 7 unit + 369 IT**; **worker 15 unit + 27 IT**; api 31 unit + 114 IT; 0 failures, 0 skipped |
| LedgerSim / LedgerBench | 76 OK / 47 OK |
| `ConsumerProcessingIT` (now 18) | six collision cases (value differs, key differs, null vs non-null both ways, empty vs null) throw, nothing stored or changed; identical bytes return the existing entry; twelve malformed records (raw and escaped NUL, ANSI escape, CR/LF, BEL/BS/DEL, invalid UTF-8, `password=`/`Bearer` strings; each with and without a key) get exactly the fixed detail, no secret text, raw bytes identical; the database refuses non-printable details and a malformed claimed tenant |
| `QuarantineDetailTest` (new, 2) | NUL/control/non-ASCII/surrogate pairs become `?`, bounded to 500, never empty |
| `ReconciliationWorkerIT` (now 9) | collision at pre-quarantined coordinates: retried, offset not committed, not counted as quarantined, row unchanged, worker healthy; injected `Error` on the first record: failure names that consumer, the other thread still alive, `supervise` returns 2 in < 8 s, all threads stopped, no session left in `pg_stat_activity`, record not acknowledged, a restarted worker reconciles it, audits clean; a requested close: no failure, status 0 |

**Problems found and fixed during 2C.0**
- One of my test expectations was wrong: a marker naming another tenant's invoice is refused by the V7 BEFORE INSERT
  trigger ("no such invoice in this tenant", 23514) before the foreign key is checked, not by the FK (23503). The guard
  was right; the test now expects the trigger.
- A compiler warning (`-Werror`): a try-with-resources worker unused in one test body; the test now asserts its stats.

**Known limitations** (see ADR-0015 "Consequences and limits")
- A record whose processing never succeeds blocks its partition, and the backoff delays its thread's other partitions.
  Never skipped silently. Parking, per-partition pausing and pipelining are 2D.
- The not-visible retry counter is in memory (resets on restart).
- A notification lost in Kafka (single broker) leaves its payment pending; the PostgreSQL sweep exists but is not
  scheduled. The background sweeper is later work.
- Not tested yet: killing the worker process between the database commit and the offset commit, broker restarts under
  the worker, several worker processes (2D/2E). The exit-status path is tested through `supervise` in-process; `main`
  only passes its result to `System.exit`.
- A quarantine collision stalls its partition until an operator acts (by design, fail closed).
- Quarantine has no replay or review workflow; markers and quarantine rows are kept forever.
- Marker overhead (one row + trigger rebuilding the payload) not measured; no performance claim.
- CI still never run remotely.

**Commands**
```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
./mvnw -B clean verify
python3 -W error::ResourceWarning -m unittest discover -s ledgersim/tests
python3 -W error::ResourceWarning -m unittest discover -s benchmarks/tests
```

Next: 2C.1 **not started**.

### 2B: transactional outbox and publisher leases (2026-12-19), accepted with review corrections

Built from approved commit 704c3e1. The review approved the architecture and the four proposed decisions (duplicate
deliveries announced; `worker/` module and `persistence` → `events`; relay as the runtime role; published rows kept),
subject to corrections, which are listed below and done. ADR-0014 is accepted. **Committed locally; not pushed.** No
consumer, no asynchronous API, no analytics, no performance tuning, no benchmark run. No live-database access except
read-only queries (the live `ledgerflow-postgres` still reports Flyway version 5; nothing migrated it). Kafka in
Compose was not started (it has been stopped since 2A). Every test used disposable Testcontainers PostgreSQL and Kafka,
plus a throwaway `ledgerflow-scratch-v6check` container (`--rm`, removed after each use) used to apply the migrations
with `psql` and check the SQL encoder against the golden vectors.
Decision record: [ADR-0014](decisions/0014-transactional-outbox-and-publisher-leases.md). Runbook:
[`runbooks/outbox-relay.md`](runbooks/outbox-relay.md).

**Done**
- **V6 `outbox`** (append-only; V1 to V5 byte-identical, pinned in `MigrationIT`, V6 pinned as submitted). It stores the
  deterministic event id (PK), tenant, the record (`invoice_id` or `payment_ingest_id`), record hash, `recorded_at`,
  topic, partition key, the exact payload bytes, status, attempts, next attempt time, lease token and expiry, last error,
  and the published partition and offset. Insert trigger: the row must describe its record exactly (identity recomputed
  in SQL by `ledger_event_id`, which reproduces the documented golden id `174eb5dd-...`; hash, time, key, topic, payload
  envelope and references; payment rows only for PROCESSED or DUPLICATE_PAYMENT; fresh state). Tenant-scoped FKs, one row
  per record. Lifecycle trigger: only claim, release and publish; PUBLISHED is terminal; content is immutable even for the
  owner; no DELETE or TRUNCATE. Runtime role: SELECT, INSERT and UPDATE of the 9 publication-state columns only.
  No backfill: existing records get no notification.
- **Atomic creation, opt-in.** `NotificationMode` (`NONE` default, `OUTBOX`) on `InvoiceIssuanceService`,
  `PaymentIngestionService`, `PaymentIntake`; API property `ledgerflow.notifications.mode` (`LEDGERFLOW_NOTIFICATIONS_MODE`,
  default `none`). The row is built from the stored record inside the existing transaction; a failure rolls everything
  back. New invoice: one `invoice.created`. New accepted or duplicate delivery: one `payment.received`. Replays and
  conflicts: none. Reconciliation is unchanged and still synchronous.
- **Relay (new module `worker/`).** `OutboxRepository.claim/markPublished/release` (one short statement each;
  `FOR UPDATE SKIP LOCKED`, `gen_random_uuid()` per row, database time; token-checked updates). `OutboxPublisher`
  (claim, send outside any transaction, mark only after an acknowledgment with an offset and a matching token, release
  with doubling backoff otherwise; never drops a row; bounded batch, producer memory, send time, shutdown; one thread),
  `PublisherSettings` (validated bounds), `OutboxRelay`/`OutboxRelayMain` (environment configuration, at most 2
  connections, refuses a database without V6 or missing topics; executable jar, `Start-Class` checked).
- **Dependencies.** `persistence` now depends on `events`; `worker` uses HikariCP 7.1.0 (managed by Spring Boot 4.2.1,
  already in the local repository). No version override.
- **Docs.** ADR-0014; runbook; `architecture.md`, `data-contracts.md`, `testing.md`, README updated. ADR-0014 states that a
  Kafka acknowledgment on the single broker is not permanent delivery and that recovering published-but-lost
  notifications is a later sweeper requirement.

**Review corrections (done)**
1. **Publication metadata.** The old CHECK used `published_partition >= 0 AND published_offset >= 0`, which a NULL
   passes. Now: PUBLISHED requires explicit non-null `published_at`, partition and offset and no lease; the partition is
   0 to 7 (the v1 topics' 8 partitions), the offset `>= 0`, `published_at >= created_at`; PENDING carries none. The
   repository and the publisher refuse out-of-range coordinates too. Raw-SQL negative tests for the runtime role and the
   owner, with triggers disabled as well (`OutboxLeaseIT`).
2. **Payload validation.** The trigger no longer compares selected JSON fields: V6 rebuilds the exact wire bytes in SQL
   (`ledger_event_payload`: canonical text, SHA-256 digest, fixed-order JSON) from the record and requires byte
   equality. This rejects duplicate keys, unknown and missing fields, wrong JSON types, other order, whitespace or
   escaping, trailing content, invalid UTF-8, and missing, wrong or self-consistently forged digests. The SQL encoder
   reproduces all four golden vectors byte for byte (unchanged), in any session time zone (`OutboxPayloadIT`, 6 tests).
3. **Bounded database operations.** `DatabaseSettings`: server `statement_timeout`, `lock_timeout`,
   `idle_in_transaction_session_timeout`, `client_connection_check_interval`; driver connect, login, socket and cancel
   timeouts and TCP keepalive; pool acquisition timeout; all configurable and validated. Shutdown: the publisher waits,
   interrupts and waits; the relay then aborts its in-use connections and waits again; `close` **throws** if the thread
   still runs (publisher and relay), and `OutboxRelayMain` logs that as an error. `OutboxRelayResilienceIT` (8 tests)
   proves it with a held row lock and a loopback TCP proxy that freezes or cuts connections.
4. **Logging.** Logback 1.6.8 as SLF4J provider plus `jul-to-slf4j` (managed by Spring Boot; no override). Relay logs and
   `last_error` use `LogSafety`: the root cause's first line (PgJDBC's `Detail:` line holds the failing row, payload
   included), credentials redacted, at most 240 characters. A failed start is one redacted line and exit code 1.
5. **Docs.** ADR-0014 accepted; it states that lease-token fencing is enforced by the repository's conditional updates,
   not by a database authorization boundary against SQL issued with the shared runtime role, and records narrower
   publisher permissions and published-row retention as later improvements. V6 was corrected in place (only ever applied
   to disposable databases) and re-pinned (`6da5457b...`); V1 to V5 unchanged.

**Verification** (JDK 25, Docker Desktop 29.8.0, Apple M3)

| Check | Result |
|---|---|
| `./mvnw -B clean verify` (all modules, after the corrections) | BUILD SUCCESS: domain 118; events 27 unit + 12 IT; **persistence 5 unit + 350 IT** (311 before 2B); **worker 11 unit + 18 IT** (new); **api 31 unit + 114 IT** (112 before 2B); 0 failures, 0 skipped |
| LedgerSim unit tests | 76 OK |
| LedgerBench unit tests | 47 OK (after the guard fix below) |
| `OutboxIT` (23) | one correct row per new invoice and per accepted/duplicate delivery (parsed with its stored key; rebuilt bytes identical; `recorded_at` = stored column); none for replays, conflicts or the default mode; three claim forms and keys; SQL identity = Java identity (20 random records x 2 types); crashes before and after the insert, a DB-refused hash, a DB-refused `recorded_at` and a revoked INSERT privilege all leave zero rows in every table; 8-thread races (same invoice, same delivery, 8 duplicate deliveries, conflicting deliveries); forged id, conflicting delivery, other tenant's record and mismatched payload refused; content/lifecycle/DELETE refused for the owner; mixed workload on a scratch database: both audits clean, rows = invoices + announced deliveries |
| `OutboxPayloadIT` (6) | SQL encoder = the 4 golden vectors byte for byte, also in `Pacific/Chatham`; 22 raw-SQL invoice forgeries refused for the runtime role and the owner, each with the expected reason; self-consistent forgeries (valid digest for other content, time or hash) refused; payment forgeries (swapped claim forms, missing `"source":null`, other transport id) refused; correct bytes accepted; the encoder refuses non-notification arguments |
| `OutboxLeaseIT` (9) | per-row tokens, database-time expiry, oldest first; a claimer skips rows another holds in an open transaction, and cannot take a committed live lease (direct UPDATE refused too); 8 concurrent claimers over 120 rows: disjoint, complete, all `attempts = 1`; expired lease reclaimed with a new token; stale token cannot publish or release; published is terminal; 25 failures keep the row; runtime DELETE/TRUNCATE/content updates denied; PUBLISHED without partition, offset or both, with a lease, partition 8 or -1, offset -1, without or with a chosen `published_at` refused (runtime role and owner), PENDING with coordinates refused, CHECK holds with triggers off, 7/0 accepted |
| `OutboxPublisherIT` (10, PostgreSQL + Kafka) | coordinates match Kafka (partition = `murmur2`); two concurrent publishers, 60 rows, each exactly once; unreachable broker: all pending with reason and backoff, then published (`attempts = 2`); crash after claim: nothing sent, published after expiry; crash after acknowledgment: 2 copies, identical key, bytes, partition and `event_id`; stale publisher paused after its ack cannot overwrite the new holder (row identical, report `lost = 1`); background loop drains and closes in < 5 s; shutdown with unreachable broker bounded (< 8 s) with every row still pending; relay from environment publishes; relay refuses a database without the outbox |
| `OutboxRelayResilienceIT` (8, PostgreSQL + Kafka) | sessions carry the configured server and driver timeouts (`pg_settings`, `getNetworkTimeout`) and the server cancels a longer statement; a lock wait ends at `lock_timeout` (< 5 s) and the row is published after its lease; shutdown during a lock wait with 60 s timeouts takes the abort path, returns in seconds, thread terminated, and the server cancels the abandoned wait; a frozen database: the socket timeout ends the call, the loop continues, shutdown terminates the thread; a cut connection is replaced and every row goes out; publisher and relay `close` throw while a thread ignores interrupts and succeed after it ends; captured logs and `last_error` contain no password, payload (text or hex), `payload_sha256` or `Detail:` |
| `LogSafetyTest` (5) | first line only (a `Detail:` line with the row is dropped), root cause used, 240-character cap, passwords/tokens/URL user info/SASL config redacted, `Config.toString` hides the password also inside the URL, database settings from the environment and their validation |
| Relay jar | packaged with Logback; against a closed port it exits 1 within a second with one redacted line, no password, no SLF4J fallback notice |
| `MigrationUpgradeIT` V5 → V6 | V5 database with records from the synchronous services: every row unchanged, 0 notifications, both audits clean; `OUTBOX` against V5 fails with nothing committed; old replays announce nothing; a new invoice and a new duplicate delivery are announced |
| `RuntimeRoleIT`, `MigrationIT` | grant list exact including the outbox columns; V1 to V6 checksums |
| `NotificationsDisabledApiIT`, `NotificationsEnabledApiIT` | default: no rows; opt-in: 3 rows for 1 invoice + 1 accepted + 1 duplicate (replays and conflicts none); responses and synchronous reconciliation unchanged |
| Repeatability | before the corrections, `OutboxIT`, `OutboxLeaseIT`, `OutboxPublisherIT` re-run twice more: all pass; the corrected worker ITs ran three times (two targeted runs and the full build): all pass |

**Problems found and fixed during 2B**
- V6 first failed with `syntax error at end of input`: PL/pgSQL ends an `IF` condition at the first `THEN`, so an
  unparenthesised `CASE WHEN ... THEN` inside `ELSIF` broke it. Found by applying the migrations with `psql` in a
  throwaway container; fixed with parentheses. (V6 was never applied anywhere persistent.)
- A test bug: the background-publisher test added "late" work with references already used, which correctly replayed
  and wrote no row. The test now adds a genuinely new invoice and waits for that row.
- LedgerBench's database guard hard-coded "exactly 5 applied migrations" and its test pinned 28 triggers; with V6 it would
  refuse any current database. The expected migration count is now derived from the migration files, like the triggers
  (32 now: V6 adds 4), and the guard's forbidden-privilege list includes outbox DELETE/TRUNCATE/TRIGGER. No benchmark was
  run; the 1H.1 baseline was measured at V5 and stays the reference.
- During the corrections: the relay first passed its driver timeouts to HikariCP as numbers. `java.util.Properties`
  ignores non-String values, so PgJDBC silently ran with **no** connect, login or socket timeout (`getNetworkTimeout()`
  was 0). The new `OutboxRelayResilienceIT` caught it (a frozen database was never cut off); they are now Strings.
- Also found while testing shutdown: an aborted client call can stay queued on the server behind its lock and run after
  the client has gone. Harmless here (only the holder's own acknowledged send can be marked), but the relay sessions
  now set `client_connection_check_interval`, and the test asserts the server cancels the wait.

**Known limitations**
- Lease tokens are fencing between well-behaved publishers, not an authorization boundary: any session of the shared
  runtime role can claim, release or publish rows with its own SQL. Later improvement: a narrower publisher role.
- PUBLISHED rows are kept forever. Later improvement: retention (its own ADR).
- At least once only: duplicates with identical bytes are expected. Publication order is not guaranteed, even per key.
- Single broker: an acknowledgment can still be lost (RF 1, no per-message fsync, retention). The outbox never re-sends a
  PUBLISHED row; the later sweeper must recover from PostgreSQL. Not built.
- No maximum attempts and no automatic quarantine of a permanently failing row; it is retried (at most every 60 s) and
  visible through `attempts`/`last_error`.
- Overhead of the extra insert and trigger is not measured (no performance claim). Stage 2H measures it.
- `OutboxRelayMain` ran as a separate process only for the failed-start smoke test; a full run is covered through
  `OutboxRelay.start` in tests. It was never run against the live database.
- CI has still never run remotely; the `maven` job will pick up `worker/` automatically (unverified).

**Commands**
```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
./mvnw -B clean verify
python3 -W error::ResourceWarning -m unittest discover -s ledgersim/tests
python3 -W error::ResourceWarning -m unittest discover -s benchmarks/tests
```

Next: 2C (reconciliation consumers); 2C.0 is above.

### 2A: Kafka foundation and event contracts (2026-12-19), approved with four corrections (applied)

Committed locally after the corrections; not pushed. No outbox, no change to ingestion or reconciliation, no migration (V1 to V5 untouched;
`persistence/` has no diff; the live database still reports Flyway version 5), no live-database write, no API change.
The synchronous baseline (`docs/benchmark-report-1h1.md`) is untouched and no benchmark was run. Decision record:
[ADR-0013](decisions/0013-kafka-and-event-contracts.md). Contracts: [`data-contracts.md`](data-contracts.md).

**Done**
- **Version check.** The Apache downloads page lists Kafka 4.4.0 (released 2026-10-22), 4.3.2 and 4.2.2 as supported.
  Spring Boot 4.2.1 manages `kafka-clients` 4.4.0 and `spring-kafka` 4.2.1, so the broker is **`apache/kafka:4.4.0`**.
  The manifest lists amd64 and arm64; the pulled image is arm64 (digest `sha256:833b867a...f777e0f`, 707 MB). KRaft combined
  broker+controller, no ZooKeeper. Apache's KRaft docs say combined mode is for development, not critical deployments.
- **Compose.** Profile `distributed`: `ledgerflow-kafka` (1 CPU, 1 GiB, heap 256 to 512 MiB, volume `ledgerflow-kafkadata`) and
  one-shot `ledgerflow-kafka-init`. Host port `127.0.0.1:59092` (free beforehand; `LEDGERFLOW_KAFKA_PORT` overrides), every
  published port loopback-only. The `postgres` service block is unchanged; starting Kafka left `ledgerflow-postgres` (same
  container id and start time, healthy). No other container was touched; Docker Desktop allocation unchanged.
  Measured idle: about 351 MiB resident, 1.8 % CPU. `kafka-init` exited 0 and is idempotent (re-run created nothing).
  Kafka was **stopped** after verification (`docker compose -f infra/compose.yaml --profile distributed stop kafka kafka-init`);
  its volume remains.
- **New module `events/`** (domain + kafka-clients + Jackson 3; no PostgreSQL, no financial code): `LedgerEvent`
  (`InvoiceCreated`, `PaymentReceived`), strict deterministic `EventCodec`, `PartitionKeys`, `LedgerTopics`,
  `KafkaClientConfigs`, `TopicProvisioner`. Messages are notifications of PostgreSQL records (ids, source-qualified
  references, `record.hash`), with no amounts or balances.
- **Reliability.** Topics `ledger.invoice.v1`, `ledger.payment.v1`: 8 partitions, RF 1, 7 days and 64 MiB per partition
  (about 1 GiB worst case), 16 MiB segments, 4096-byte messages, auto-create off. Producer `acks=all`, idempotent;
  consumer manual commit, `earliest`, classic protocol; future group `ledgerflow.reconciliation.v1`; acknowledgment
  contract, retention and replay documented. The documentation states plainly that one broker is not highly available.

**Verification** (JDK 25, Docker Desktop, Apple M3; every Kafka test uses a disposable Testcontainers broker)

| Check | Result |
|---|---|
| `./mvnw -B clean verify` (all modules) | BUILD SUCCESS: domain 118; persistence 5 unit + 311 IT; **events 21 unit + 12 IT**; api 31 unit + 112 IT; 0 failures, 0 skipped |
| LedgerSim unit tests | 76 OK |
| LedgerBench unit tests | 47 OK |
| Broker readiness, KRaft roles, auto-create off, topic spec, drift detection, size bound (`KafkaBrokerIT`) | 5 pass |
| Publish and receive both types; routing (120 keys x 3 sends from two producers: partition equals `murmur2`, one partition per key, per-key order kept, all 8 partitions used); consumer group split (two members, disjoint, no duplicates) and a second group reading everything; manual-ack redelivery; 7 invalid messages (6 distinct reasons, including a wrong key) rejected without blocking the valid message behind them (`EventTransportIT`) | 6 pass |
| Broker stop/start: messages, topic config and committed offsets persist; a producer open across the restart publishes again (`BrokerRestartIT`; the test asserts the container really restarted) | 1 pass (about 47 s) |
| Codec, rejection reasons, golden vectors, key and partition functions, client settings (`EventCodecTest`, `KafkaClientConfigsTest`) | 17 pass |
| Compose, `pom.xml` image and the Java topic spec cannot drift; docs examples parse (`EventsInfrastructureTest`) | 4 pass |

The golden event id and digest in `GoldenValues` and the two documented examples were computed with an independent Python
implementation of the canonical text, then compared with the Java output (they agree).

**Problems found and fixed during 2A**
- A flaky `UnknownTopicOrPartitionException` when describing a topic immediately after creating it (metadata lag). Fixed
  in `TopicProvisioner.verify` with a bounded 10 s retry; the full suite passed afterwards.
- A test bug (a valid event published under another event's key correctly failed `KEY_MISMATCH`), rewritten with payment
  events that genuinely share a key.

**Review corrections (all applied; ADR-0013 is now accepted)**
1. **Timestamp.** `occurred_at` is replaced by `recorded_at` = the persisted `invoices.created_at` / `payment_ingest.received_at`
   (microsecond precision). No commit time is claimed: both columns default to `now()`, the transaction start. A test rebuilds
   notifications from the same stored values and gets identical bytes; sub-microsecond input is rejected.
2. **Invoice references.** `PaymentReceived.invoice` is `InvoiceClaim`: absent (`null`), unqualified (`{"source":null,"ref":...}`,
   preserved, never guessed) or qualified. Only a qualified claim routes by the invoice key; the others use the stable
   payment key. Round-trip, partition-key (including a qualified source different from the payment's) and key-smuggling tests added.
3. **Topic layout and operations.** `TopicProvisioner.checkLayout` verifies the replica count of every partition (unit-tested
   with constructed descriptions, since one broker cannot produce a bad RF). Retention is documented as a deletion trigger,
   not a disk quota, in the ADR, README, Compose and `LedgerTopics`. `infra/kafka-up.sh` starts Kafka and fails unless
   `kafka-init` exited 0 (checked live, and with a stubbed failing `docker`, which exits 1).
4. **Consumer contract.** Permanently invalid messages must be durably quarantined in PostgreSQL before the offset is
   acknowledged; if that write fails, do not acknowledge. Future consumers must verify the record, tenant, hash, references
   and `recorded_at` against PostgreSQL and never treat `payload_sha256` as authentication. Recorded in ADR-0013 and
   `docs/data-contracts.md` ("Consumer requirements") for 2C to 2E; **nothing of that is implemented**.
Golden vectors and the four documented examples were recomputed with the independent Python implementation.

**Re-verification after the corrections** (`./mvnw -B clean verify`: BUILD SUCCESS; domain 118; persistence 5 + 311 IT;
**events 27 unit + 12 IT**; api 31 + 112 IT; 0 failures, 0 skipped. LedgerSim 76 OK, LedgerBench 47 OK). `persistence/` has no
diff (V1 to V5 untouched), no live-database access, Kafka stopped afterwards.

**Known limitations and open points** (original list; the first bullet's field set is now approved)
- Nothing publishes or consumes yet (2B outbox, 2C workers). The notification field set is a proposal; the owner should
  confirm it, in particular carrying `record.hash` and the claimed invoice reference on `payment.received`.
- Single broker, RF 1, PLAINTEXT, no ACLs: not highly available, not secure. Kafka does not fsync each message by default, so a
  power loss can lose recently acknowledged notifications; the outbox and sweeper (2B/2C) are what make that harmless.
- `payload_sha256` detects corruption, not forgery.
- 4.4.0 is the newest minor (about two months old); 4.3.2 is the supported fallback.
- `kafka-init` does not repair a hand-altered topic (`TopicProvisioner.verify` detects it).
- `docker compose up --wait` returns once `kafka-init` has started, not finished, and `docker wait` exits 0 regardless of the code; use `infra/kafka-up.sh`, which checks the status.
- CI has never run (no remote). The `maven` job picks up `events/` automatically and will pull `apache/kafka:4.4.0`
  (amd64 manifest exists) but this is unverified.
- Restart persistence is proven for a graceful stop/start of one broker with its filesystem kept, not for a kill or power loss.
- No Kafka throughput or latency was measured, and none is claimed.

**Commands**
```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
./mvnw -B clean verify
infra/kafka-up.sh
docker compose -f infra/compose.yaml --profile distributed stop kafka kafka-init
```

Next: 2B (transactional outbox and publisher leases). **Not started.**

## Stage 1: LedgerCore synchronous baseline (started 2026-12-18), complete (2026-12-19)

Stage 1 is complete: 1A to 1H.1 are approved and committed locally (nothing pushed). Exit criteria (blueprint section 9):
the duplicate, conflict, race, out-of-order and cross-tenant tests and the independent ledger audit (1A to 1G); the 10K
sample verified (1F, 1G); the benchmark baseline (1H.1). Stage 2 started with 2A (see above).

### Carried forward from Stage 1

- **Stage 4 task: tenant-qualified allocation trigger lookups.** `ledger_verify_invoice_allocation` and
  `ledger_verify_payment_allocation` (V2, called by the deferred triggers `allocations_verify_totals`,
  `invoices_verify_allocation_totals` and `payments_verify_allocation_totals`) query `allocations` by `invoice_id` /
  `payment_id` without `tenant_id`, so a fresh database scans the table sequentially until its first autoanalyze
  (`docs/benchmark-report-1h1.md`, section 5). Tenant-qualify them in a new append-only migration with an ADR (existing
  migrations unchanged), and measure before and after under the 1H.1 protocol.
- **Stage 2H requirement: a paired post-autoanalyze benchmark of the synchronous and distributed systems.** Same
  dataset and checksum, rates, warm-up, database limits, JVM and pool settings, host power state (AC, Low Power Mode
  off) and three interleaved trials for both. The warm-up must extend past the first autoanalyze of `allocations`, and
  each trial must verify this. 1H.1 (60 s warm-up) remains the reference for the transient. See
  `docs/benchmark-report-1h1.md`, section 8.


Subphases: 1A domain + persistence · 1B posting · 1C idempotency · 1D reconciliation ·
1E APIs · 1F LedgerSim · 1G test suite and audit · 1H baseline benchmark (1H.0 harness, 1H.1 baseline).

### 1H.1: synchronous baseline benchmark (2026-12-19), approved with documentation and runner corrections (applied)

Committed locally; not pushed. No production code, migration (V1 to V5 untouched), harness code, dependency, Docker
Compose or Docker Desktop change; no Kafka; k6 not installed. The live `ledgerflow-postgres` was never used. Every trial
had its own `ledgerflow-bench-<run-id>` database, verified removed. Every trial recorded the clean commit `7168d8d`
(`software_git.dirty = false`). All result files and documents were written after the last trial. Report:
`docs/benchmark-report-1h1.md`. Results: `docs/benchmark-results/1h1/` (29 trials: **28 valid**, 6 official and 22 exploratory, and **1 invalid**; `trials.json` lists every trial
with its power state, class, commit and dataset checksum).

| Item | Result |
|---|---|
| Calibration on AC (24k events, 20 s + 60 s) | 100/s sustained; **200/s sustained 3 of 3**; 250/s saturated 3 of 3; 300/s saturated |
| Calibration on battery (Low Power Mode on; superseded, kept as evidence) | 100/s and 150/s sustained 3 of 3; 200 to 300/s saturated |
| Official runs: 92,500 events, 60 s warm-up, 300 s window, 3 trials each, interleaved, AC | **200/s**: 3 of 3 sustained; completed 200.0/s in the window; p99 20.1 ms from send (19.0 to 21.0) and 23.6 ms from schedule (22.0 to 24.1); backlog max 3; drain 0.82 s. **250/s**: 2 sustained, 1 generator-limited (a 149 ms generator stall); 250.0/s; p99 104 ms from send, **3,970 ms from schedule (2,887 to 5,091)**, from a transient backlog of 844 to 1,405 |
| Correctness | all 28 valid trials: 0 dashboard differences, 0 Java findings, session settings confirmed, cleanup verified |
| The 1 invalid trial (exploratory, excluded from all figures) | `diag-250-full-observed`: the host idle-slept for 258 s on battery, and 5 HTTP 500 Hikari timeouts followed. The harness judged it INVALID; `LedgerAudit` was clean and the findings are the missing rows |

**Bottleneck found (not fixed).** The V2 deferred triggers `allocations_verify_totals`, `invoices_verify_allocation_totals`
and `payments_verify_allocation_totals` sum `allocations` by `invoice_id` / `payment_id` without `tenant_id`. Until
the first autoanalyze of a fresh database (84 to 98 s after the first arrival), these lookups are sequential scans:
45,964 scans read 160M tuples in one run. The `EXPLAIN` plan then switches to an index skip scan, and database CPU
falls by a factor of 4 to 6 (250/s: 1.93 to 2.07 cores, then 0.35). The 60 s warm-up ends inside this transient, which
is all of the 250/s tail latency and all of the calibration saturation, including 1H.0's 400/s rehearsal.
Steady-state throughput is at least 250 events/s under the tested conditions; the maximum capacity was not measured,
and no ceiling or higher rate is implied.

**Protocol decisions taken with the owner during the stage.** Datasets were sized to the schedule (250 x 370 s =
92,500), not 100K, because the original calibration projected that a 100K tail would overload the system. The official
runs used AC power with Low Power Mode off, under `caffeinate`, after the battery runs. `--max-run-s 1200` (a hang
bound only) was used for both configurations. The runner is `benchmarks/protocols/1h1-run.sh`.

**Review corrections (applied):** (1) steady-state throughput is described as at least 250 events/s, with the maximum
capacity unmeasured; (2) `benchmarks/protocols/1h1-run.sh` now checks for leftover benchmark **volumes** as well as
containers. It queries docker directly, by label and by name prefix, cross-checks `ledgerbench resources`, and fails
(exit 3, nothing started) if any inspection command fails. A new `--preflight` mode was tested against a failing
docker and an unlabelled leftover volume, without running a benchmark; (3) the 28 valid trials are separated from the
invalid one in the README and the report; (4) the trigger fix is recorded as a Stage 4 task, and (5) the paired
post-autoanalyze benchmark as a Stage 2H requirement (see "Carried forward" above). No benchmark was rerun. Still open:
a k6 cross-check (not installed). Benchmark
resources: `python3 -m ledgerbench resources` shows none, and only `ledgerflow-postgres` and the unrelated containers
remain.

### Next: Stage 2A (not started). Stopped before Stage 2A.

### 1H.0: synchronous benchmark infrastructure (2026-12-19), conditionally approved; corrections applied

Committed locally (not pushed). No production code, migration (V1 to V5 untouched), dependency or Docker Compose change; no
Kafka. The live `ledgerflow-postgres` was never used: every run had its own `ledgerflow-bench-<run-id>` container and
volume, verified removed afterwards (`docker ps -a` / `docker volume ls` show none). Design: ADR-0012 (decisions 1 to 8,
corrections 9 to 13); methodology, metrics, limitations: `docs/benchmarking.md`; usage: `benchmarks/README.md`.
k6 is not installed and was not installed (the Python harness is adequate for the initial baseline).

| Item | Result |
|---|---|
| Harness | `benchmarks/ledgerbench/`: open-loop constant-arrival-rate generator, keyed workers, bounded queues, shedding with catch-up, fixed-memory histograms, `SystemUnderTest` interface with a `SyncSystem` |
| Coordinated omission | latency from send and from scheduled arrival, generator lag, understatement factor |
| Metrics kept separate | delivery throughput (by cohort and by wall clock) vs financial work started (proxy); deliveries vs unique payments, duplicates, conflicts, allocations; reconciliation latency proxy in two groups; retries/failures/unknown; CPU, RSS, GC, locks, pg I/O and WAL; drain time; backlog |
| Correctness | dashboards, `FinancialValidation.validateFinal`, both audits, row counts, responses vs expected; invalid if any fails |

Review corrections (all four applied):

| Correction | What changed |
|---|---|
| 1. Guards | refuse unless data checksums, server and role/database/auto.conf durability settings, the 28 triggers (parsed from the migrations: table, name, function, kind, **enabled**), runtime-role restrictions (flags, ownership, memberships, 15 forbidden privileges) and a real runtime-role login (durability, `session_replication_role`, not superuser, cannot disable triggers) are right; the Java verifier re-checks the session over JDBC. 10 negative unit tests; 6 live faults refused (`--inject-guard-fault`) |
| 2. Terminology | database `created_at` is a transaction start: per-window financial throughput and reconciliation latency are `*_proxy`, with the basis in the result; cohort vs actually-sent/completed-in-window separated, latency is for the cohort; schema v2 |
| 3. Deadline | enforced while scheduling (sliced sleeps), queue drain and catch-up; no unbounded `Queue.join`; worker, client-creation and iterator exceptions abort the run, are reported and cannot hang it; tests for each, plus deadline exhaustion in all three phases |
| 4. Backlog and cleanup | backlog sampled every 0.25 s with window-boundary values, max, slope, growth; `sustained` needs a stable backlog (not just 98%); a failed or unverified cleanup makes the result invalid and `eligible_for_publication=false`; `publish` refuses ineligible results |

Evidence: the first 1H.0 results (schema v1) are kept unchanged in `docs/benchmark-results/1h0/`; schema v2 reruns are in
`1h0/v2-after-review/`: 1k smoke (valid, sustained), 10k at 400/s (valid, not sustained: backlog grew 0 to 883), 10k at
250/s (valid, not sustained because of a single 108 ms generator stall; backlog stable), the killed API (INVALID), six
refused guard faults. All are infrastructure verification, one trial each, one machine hosting generator, API and
database, run from a dirty tree on top of 505b718.

Tests after the corrections, no exclusions: LedgerSim 76 OK; benchmark 47 OK (was 24); `./mvnw -B -ntp clean verify -Dledgerflow.python.expected=3.14` BUILD SUCCESS in 5:44 min (the Java change is the session-settings check in `BenchmarkVerification`).

1H.1 followed (see above).

### 1G: test hardening, CI readiness and independent financial validation (2026-12-19), conditionally approved; corrections applied

Committed locally (not pushed). No migration or production code changed: V1 to V5 are untouched (`git status` shows
only tests, build files, docs and LedgerSim). The live `ledgerflow-postgres` was not used; every database in
these runs was a Testcontainers instance. No benchmarking, no Kafka. Design: ADR-0011. Testing guide:
`docs/testing.md`.

**What was done**
1. **CI** (`.github/workflows/ci.yml`): job `ledgersim-python` (76 tests, `-W error::ResourceWarning`) and job
   `maven` (`clean verify`, Docker/Testcontainers kept). Temurin 25 and Python 3.14, set once in `env`; both jobs check
   the interpreter version. Reports and the Python log are uploaded with `if: always()`. A missing Python
   now **fails** `LedgerSimFixtureIT` (it used to skip). Checked locally: with `python3` removed from `PATH` the test
   fails with an explanatory message, and `-Dledgerflow.python.expected=3.99` fails it too. **CI is configured but
   has not run remotely**; no remote exists. The YAML parses (Ruby `YAML.load_file`); `actionlint` is not installed,
   so the workflow has not been linted.
2. **Mockito agent**: explicit `-javaagent` for surefire and failsafe in `api`, via `maven-dependency-plugin:properties`,
   plus `-Xshare:off`. The full build log has no Mockito self-attach, dynamic-agent or class-data-sharing line
   (it had three before).
3. **Determinism**: `aLockTimeoutIsRetriedWithinTheBound` no longer depends on a fixed 7 s sleep; the grandchild-kill
   test polls instead of sleeping; `ScratchDatabase` drops itself if construction fails and the two `@AfterEach`
   hooks tolerate a failed set-up; surefire/failsafe forks are killed after 30 minutes. All existing assertions and
   database constraints are kept (one assertion added). Details and the one accepted timing check:
   `docs/testing.md`.
4. **Replay retry accounting** (`ledgersim/replay.py`, `cli.py`): every delivery is `first_attempt_success`,
   `expected_conflict`, `recovered_by_idempotent_retry`, `mismatch` or `genuine_failure` (the five add up to `sent`).
   Retries are identical resubmissions (`--retries`, `--retry-backoff`). A retried delivery may see the replay of its own
   first attempt, in that exact shape only, and is never counted as a new effect. Exhaustion is a genuine failure with an
   unknown outcome. The report lists each recovered delivery. The `classes` block is unchanged.
5. **Final financial validation**: `FinancialValidation` (a raw-SQL validator over one repeatable-read snapshot,
   compared with the dataset) plus the two existing audits, on both fixtures and both new fault tests;
   `FinancialValidationIT` shows each check can fail.

**Requirement → evidence**
| Requirement | Where it is shown |
|---|---|
| lost response after acceptance | Python `RetryAccountingTest` (one payment of every reconciliation outcome plus an invoice); `LedgerSimFixtureIT` through `FaultInjectingProxy`: responses dropped after the real API accepted the request |
| temporary 503s | Python test (two 503s then success: `success_after_retry`, no confirmed replay); real-system test (a 503 on every 13th POST, offset) |
| retry exhaustion | Python test (503 and lost-response variants, exhausted at 3 attempts) and zero-retry test; real-system test: exhausted after the first attempt committed, reported as a failure with `unknown_outcome` while the ledger equals the truth, and a later identical resubmission is a replay that changes nothing |
| a recovery is not a new effect | `classify` rejects a second `RECEIPT_POSTED`, another outcome or reconciliation, a replay shown by an ordinary delivery, and a first-time posting with a wrong applied amount (`test_the_replay_allowance_is_narrow`); the ledger equals the truth after the lossy replay |
| strict ground truth and audits kept | the fault tests run `--verify`, `BusinessPostingAudit`, `LedgerAudit`, `FinancialValidation` and raw row counts against the truth |
| no missing or duplicate effects, no cross-tenant allocation, no over-allocation or drift, accepted events accounted for, pending states explainable, exact balances, replays do not change totals | the table in `docs/testing.md`, with which checks need a drained workload |
| validator can fail | `FinancialValidationIT`: 12 introduced defects and a cross-tenant link, all reported (each rolled back) |

**Verification (actual results)**
- Python, from the repository root: `python3 -W error::ResourceWarning -m unittest discover -s ledgersim/tests`: **76 tests, OK**
  (68 before; +7 in `RetryAccountingTest`, +1 mismatch-after-retry; the `--retries` refusal extends an existing CLI test).
- `./mvnw -B -ntp clean verify -Dledgerflow.python.expected=3.14`, no exclusions: **BUILD SUCCESS**, 5:41 min (re-run after the review corrections).

| module | surefire (unit) | failsafe (integration) | failures / errors / skipped |
|---|---|---|---|
| domain | 118 | 0 | 0 |
| persistence | 5 | 311 | 0 |
| api | 31 | 112 | 0 |
| **Total** | **154** | **423** | **0** (577 tests) |

  The count was 560 after 1F; +17 are 15 in `FinancialValidationIT` (12 defect cases, a clean ledger, a cross-tenant link, and the
  in-flight versus drained flag) and 2 fault-injection tests in `LedgerSimFixtureIT`. No test was added for redundancy.

**Findings while building the validator** (kept honest)
- The first defect run showed the database refuses several defects even to a superuser with triggers off
  (`invoices_allocation_bounds`, `invoices_status_consistent`, `payments_status_consistent`,
  `payments_reconciled_fully_applied`). The tests drop the CHECK constraint inside the rolled-back transaction
  to prove the validator still sees the defect. That also shows the constraints are a second line of defence.
- No financial discrepancy was found: the new validator, both audits and the oracle agreed on every fixture.

**Limitations**
- CI has not run; the Python patch version is the `3.14` series, not 3.14.6, and the first run may need runner fixes.
  The Actions are pinned by major tag, not by commit SHA.
- Faults are injected at the HTTP layer only; no database or API process crash is simulated.
- The recovered-delivery list is capped at 200 entries (counts are exact).
- Only the 1,000 and 10,000 event datasets go through the API; 100K and larger belong to 1H.
- `python3` is now a build requirement for `./mvnw verify`.

**Review corrections (conditional approval, both applied)**
1. **In-flight versus final validation.** `FinancialValidation.validate(..., drained)` is split into `validateInFlight`
   (no dataset; ledger compared with the business records persisted now; `PENDING_EVALUATION` and an
   `AWAITING_INVOICE` payment whose invoice just committed are allowed) and `validateFinal` (in-flight plus every dataset
   figure and the strict drained rules). New test: a correct but incomplete workload passes in flight and fails final
   validation, then passes once the rest arrives. Each real integrity defect of the 12 is also detected in flight; the
   two transient states are asserted not to be defects in flight.
2. **Recovery labels.** "first commit on retry" was an unproven inference and is gone. Labels now state only what is
   established: `confirmed_replay`, `success_after_retry` (commit timing not established), `expected_rejection_after_retry`,
   `mismatch_after_retry`, `unknown_outcome`. New Python test: a wrong answer after a retry is `mismatch_after_retry`.
   ADR-0011 is finalised (accepted).

**Next: 1H (baseline benchmark), not started. Stopped at the 1G review gate.**

### 1F: LedgerSim, deterministic synthetic dataset generator and replay CLI (2026-12-19), approved with robustness corrections

Committed locally after the corrections below; not pushed. Python 3 standard library only, in `ledgersim/`.
Tested only with Python 3.14.6; no claim is made for other versions. No Kafka, ClickHouse,
frontend or optimisation. No migration or production Java change: V1 to V5 are unchanged, and the
only Java addition is the test `LedgerSimFixtureIT`. Design: ADR-0010. Usage: `ledgersim/README.md`.

**What was built**
- `generate`: a streaming, seeded generator of invoice and payment-event workloads of any size
  (`--events 100`, `1k`, `10k`, `100k`, `1m`, `10m`, ...):
  - nine scenario kinds and six injected anomaly kinds (see the ADR), with uniform or skewed tenants
  - out-of-order delivery through a bounded reorder buffer
  - exact event counts
  - four files per dataset: `events.jsonl`, `expected.jsonl`, `truth.json`, `manifest.json`
- An independent oracle (`oracle.py`): expected per-delivery outcomes and dashboard-shaped totals,
  computed from the documented rules with no LedgerFlow code or calls. Separately, order-independent
  invariants are derived from the scenario templates.
- `replay`: incremental replay through the REST API. It is a dry run unless given `--execute
  --target-is-disposable-database`, loopback only, with manifest checksums verified first, tenants
  required to exist and be empty, and a `sequential` mode and a `keyed` concurrent mode (scenario
  order preserved). Responses are classified `ok`, `expected_conflict`, `mismatch` or
  `unexpected_failure`. `--verify` and `verify` compare dashboards with the truth.
- `check` and `tenants` helpers. Datasets go under `ledgersim/out/`, which was already git-ignored;
  `__pycache__/` and `*.pyc` were added to `.gitignore`.

**Requirement → evidence**
| Requirement | Where it is shown |
|---|---|
| deterministic output; manifest checksums | `test_generate.DeterminismTest`: two runs give byte-identical files and manifest; seeds and workloads change the output; every file's SHA-256, size and line count match the manifest; tampering is refused; a golden checksum pins generator 1.0.0 |
| exact counts at 100 to 10M+ | `ShapeTest` for 1, 2, 3, 7, 100 and 1,001 events; datasets of 100K, 1M and 10M events generated (below) |
| every requested workload feature | `AnomalyTest` over a 20,000-event dataset: all nine scenario kinds and all six anomaly labels (each above its minimum); reference variants (missing, unqualified, qualified, several payments per invoice); payments delivered before their invoice, counted independently of the oracle |
| anomalies are separate from clean deliveries, and expectations are right | `AnomalyTest`: every injected delivery's expected status and outcome (for example `conflicting_event_id` → 409 EVENT_CONFLICT); a duplicate or conflict is always delivered after its original |
| actual API contract; stable ids; exact integers | `ShapeTest.requests_use_the_documented_api_contract`: field sets, patterns, `schema_version` 1, USD, no tenant in the body, integer amounts below 2^63; amounts above 2^53 present |
| tenant isolation; uniform and skewed distributions | `IsolationAndTruthTest`: a scenario never crosses tenants and no identifier appears in two tenants; uniform spread within 1.25x; skewed monotone, about 5x for 5 tenants |
| independent ground truth | `OracleTest` (hand-computed cases: exact, partial, overpaying installment, order dependence, woken-in-order, unmatched references, duplicates and conflicts, sums beyond int64); `oracle_totals_equal_the_order_independent_template_invariants` for three seeds and windows 0, 32 and 500 |
| delivery counts vs unique payments vs effects vs allocations | `delivery_counts_unique_payments_effects_and_allocations_are_distinct`: for 10,000 deliveries, 5,550 unique payments and 4,846 allocations in the 10K fixture (below) |
| bounded buffering and memory | `StreamingBoundsTest`: `peak_buffered_events <= window + 1` and open scenarios flat from 2K to 40K events; `MemoryBoundTest`: RSS for 500K events within 10 MiB of that for 50K; the 10M run below |
| safe replay | `test_cli`, `test_replay`: dry run by default; `--execute` alone refused; non-loopback hosts, other schemes and URL paths refused; a modified dataset refused; tenants must exist and be empty |
| expected 409s distinct from failures | `test_replay`: expected conflicts counted separately; a 500 and a 400 are failures; a 202 where a 409 is expected, or a wrong outcome, is a mismatch; a reconciliation FAILED after acceptance is a failure; transport errors retried; abort after too many problems |
| sequential order, and concurrency | the requests the stand-in server receives equal `events.jsonl` line for line; in keyed mode every scenario's requests keep their file order |
| real system, disposable database, both audits | `LedgerSimFixtureIT` (below) |

**Review corrections (all applied; generator now 1.0.1)**
1. **Dataset integrity and replay completeness.** One gate (`check_dataset`) now runs before `replay` and
   before standalone `verify`. It requires:
   - a well-formed manifest listing exactly `events.jsonl`, `expected.jsonl` and `truth.json`
   - each file present, with matching checksum, size and line count
   - equal event, events-file and expectation-file line counts
   - `seq` n on line n of both files
   - truth for every manifest tenant

   Anything else is refused with exit code 2 before any request. The streaming reader checks
   alignment again. A replay now reports `complete: true` only if every delivery was processed; an
   aborted or short run exits 1 even if no response mismatched.
   Tests: `DatasetIntegrityTest` (missing, extra and path-traversal manifest entries, a missing
   file, a truncated expectation file with a matching manifest, swapped sequence lines, 7 manifest
   corruptions including an injected tenant header, truth without a tenant, `verify` and
   `replay` refusing without connecting, short, gapped and foreign-tenant streams), and
   `ReplayCompletenessTest`.
2. **Amount configurations.** Invoices below 10 minor units cannot support partial payments and
   installments (for example `--min-amount 1` crashed with a division by zero). They are now
   refused with a clear message, and the scenario builder fails loudly. Tests: `AmountLimitsTest`
   (minimums 0, 1, 2, 5 and 9 refused; equal or inverted ranges and a maximum above 2^62
   refused; every scenario kind at invoice amount exactly 10; every kind at the 2^62 ceiling with
   all amounts "large"; oracle and invariants agree at both boundaries; the CLI refuses
   `--min-amount 5`).
3. **Zero-activity tenants.** Truth now lists every tenant, with explicit all-zero expectations for idle
   ones, and `verify` checks them. Tests: `ZeroActivityTenantTest` (40 skewed tenants and 120
   events leave most tenants idle; a leak into an idle tenant and an unreadable idle tenant are
   detected; a dataset from the old generator is refused).
4. **Subprocess timeout.** `LedgerSimFixtureIT` read the process's output to the end before waiting, so a
   hung process would block it forever. A new `BoundedProcess` writes output to a file and waits
   with a timeout, then kills the process and its descendants. `BoundedProcessTest`: a process
   that holds its output open and sleeps 60 s is killed within its 1 s bound (the call returned in
   under 15 s, and the process is gone), and a hung grandchild is killed too.
5. **Python version.** The documentation now says Python 3.14.6 is the only tested version. The earlier
   "3.9+" claim is removed.

The golden checksums of `events.jsonl` and `truth.json` for the pinned workload are unchanged; the
version bump is for the new idle-tenant truth entries and is recorded in the manifest.

**Follow-up requirements for 1G and 1H** (also in ADR-0010)
- Python tests must run in CI, mandatory: a missing `python3` must fail CI, not skip `LedgerSimFixtureIT`.
- Idempotent recovery must be reported separately from first-delivery success. A delivery that
  succeeded only on a retry after a transport error or 503 (its first attempt may have committed)
  must be counted and listed as "recovered by idempotent retry". Today only the aggregate
  `transport_retries` count exists.

**Verification (actual results, after the corrections)**
- Python: `python3 -W error::ResourceWarning -m unittest discover -s tests`: **68 tests, OK**, about 32 s
  (was 48; +20 correction tests).
- Maven: `./mvnw -B clean verify`, no exclusions: **BUILD SUCCESS**, 5:12 min.

| module | tests | failures / errors / skipped |
|---|---|---|
| domain | 118 | 0 |
| persistence unit | 5 | 0 |
| persistence integration | 311 | 0 |
| api unit | 31 (+3 `BoundedProcessTest`) | 0 |
| api integration | 95 (includes the 2 `LedgerSimFixtureIT`, which ran and passed with python3 present) | 0 |
| **Total** | **560** | **0** |

(The fixture and memory numbers below were produced with generator 1.0.0, before the corrections. Events and
expectations are unchanged for those workloads; the fixtures were re-run after the corrections and
passed again.)

**Fixtures through the real API and a disposable database** (`LedgerSimFixtureIT`; the container is
created by that test JVM; the live `ledgerflow-postgres` volume was not touched)

| | 1,000 events | 10,000 events |
|---|---|---|
| mode | sequential, exact delivery order | keyed, 8 workers, 5 skewed tenants |
| expected responses | 202: 583, 201: 394, 409: 16, 200: 7 | 202: 5,833, 201: 3,950, 409: 136, 200: 81 |
| unique invoices / payments | 394 / 550 | 3,950 / 5,550 |
| allocations; journals | 466; 1,410 | 4,846; 14,346 |
| payments matched on invoice arrival | 209 | 2,179 |
| open review items | 103 | 1,056 |
| invoiced total (minor units) | 10,235,976,362,064,653,989 | 88,217,402,810,303,869,403 |

(The totals include amounts above 2^53 and the 10K total exceeds the signed 64-bit range. Expected
counts come from the deterministic generator for the seeds in the test; the test asserts them all.)
- Every response matched its expectation: 0 mismatches, 0 unexpected failures, 0 aborts. The expected
  409s were counted as `expected_conflict`.
- The dashboard of every tenant matched `truth.json` in every figure (0 differences), the table
  counts matched, and for each tenant `BusinessPostingAudit` and then the whole-database
  `LedgerAudit` reported no violations.
- The 1,000-event dataset was submitted a second time, in full: rows in eight tables for the tenants
  were unchanged and nothing failed, and the dashboards still matched the truth.
- Sensitivity check: with one rule deliberately removed from the oracle (the EVENT_ID_CONFLICT review
  item), the 1,000-event test failed with 4 dashboard differences. The oracle was restored.

**Bounded memory on larger generated datasets** (generation only; seed 20261219, 50 skewed tenants;
RSS is the process's peak resident size, from the CLI and `/usr/bin/time -l`)

| events | scenarios | `events.jsonl` | `expected.jsonl` | wall time | peak RSS (CLI / time -l) | buffered / open scenarios |
|---|---|---|---|---|---|---|
| 100,000 | 42,567 | 32.0 MB | 10.5 MB | 2.2 s | 30.4 MiB / 31.9 MB | 27 / 17 |
| 1,000,000 | 425,535 | 322 MB | 106 MB | 21.8 s | 39.4 MiB / 41.3 MB | 29 / 18 |
| 10,000,000 | 4,255,262 | 3.24 GB | 1.07 GB | 219.8 s | 38.3 MiB / 40.2 MB | 29 / 18 |

Memory is flat across a 100x larger workload (the first jump is Python's allocator warming up); the
buffer bounds are the same at every size. `check` confirmed all three datasets against their
manifests. The 1M and 10M datasets were deleted afterwards (git-ignored, not committed). This is
generation time and memory only. It is not LedgerFlow throughput, and the replay times in the
tests are not benchmarks.

**Limitations**
- The oracle encodes the documented rules. A wrong rule would be shared by truth and system; the
  system test exposes disagreements but does not prove the rules right.
- Only the 1,000 and 10,000 event datasets were replayed through the API. 100K and larger datasets
  were generated and checked but not replayed; 1H will replay them under its own benchmark
  protocol.
- Keyed concurrency preserves per-scenario order. Other interleavings only have the order-independent
  invariants, and no replay mode generates cross-scenario races on one invoice.
- A conflicting delivery that arrives before its original is not generated.
- At most 4 payments per invoice, below the wake-up limit of 100 that the oracle does not model.
- USD only; no refunds, fees or fuzzy matching; no PaySim, TabFormer or AML adapters.
- `LedgerSimFixtureIT` needs `python3`; without it the test is skipped with a message.
- Generation is CPU-bound in pure Python and was not optimised.

**Next: 1G (test suite and audit), not started.**

### 1E.1: REST API over the financial engine (2026-12-19), approved with one correction

Committed locally after the review correction below; not pushed. No migration added: V1 to V5 are unchanged, and the runtime/migrator
role separation is kept (the API runs as `ledgerflow_runtime`). There are no review mutations,
refunds, Kafka, frontend or LedgerSim.

**Plan as executed**
1. Endpoints (`api/`):
   - `POST /v1/invoices`, `GET /v1/invoices`, `GET /v1/invoices/{id}`, `GET /v1/invoices/{id}/timeline`
   - `POST /v1/payment-events`, `GET /v1/payment-events/{id}`
   - `GET /v1/exceptions`, `GET /v1/dashboard/summary`

   Controllers call the existing services and queries only.
2. Persistence additions, with no change to financial behaviour:
   - `PaymentIntake.accept` returns a post-commit reconciliation failure as data.
   - `InvoiceIssuanceService.Result.wakeFailure` does the same for the wake-up.
   - keyset `page` methods on `InvoiceRepository` and `ReconciliationIssueRepository`
   - snapshot read models: `ReadSnapshot`, `DashboardQuery`, `InvoiceTimelineQuery`, `PaymentEventQuery`
   - `TransientFailures` is now public, so the API can classify errors.
3. Contract (ADR-0009, `docs/api/openapi.yaml`, `docs/api/README.md` with curl examples):
   - money as decimal strings; strict JSON; RFC 9457 errors
   - tenant header (not authentication); bounded keyset pagination
   - snapshot dashboard; loopback guard; 16 KiB body limit
   - opt-in tenant seeding (`ledgerflow.demo.seed-tenants`)

   ADR-0002's "bound amounts below 2^53" consequence is superseded.

**Requirement → evidence**
| Requirement | Where it is shown |
|---|---|
| 201 new / 200 identical replay / 409 conflict for invoices | `InvoiceApiIT`: create; replay with a string amount and with another offset; 4 conflict variants that change nothing |
| 202 for accepted or legitimate duplicates, 409 with durable evidence for conflicts | `PaymentEventApiIT`: accepted, replay, duplicate delivery, payment-ref conflict (stored delivery, evidence and review item; its replay gives the same 409), event-id conflict |
| immutable ingestion vs current reconciliation state | `PaymentEventApiIT`: an AWAITING payment later RECONCILED by invoice creation; the status GET keeps `ingestion` unchanged |
| reconciliation failure after durable acceptance is not shown as a rollback | `FailureReportingApiIT`: with UPDATE on `payments` revoked, the response is 202 with `reconciliation.status=FAILED`, and the delivery, payment and receipt journal are committed with no allocation. A replay reconciles once. A wake-up failure is reported with the 201. `PaymentIntakeAcceptIT` does the same at service level with fault hooks |
| validated DTOs, invalid inputs | `InvoiceApiIT` (28 invalid bodies, plus malformed, duplicate-key and trailing-token bodies), `PaymentEventApiIT` (13 invalid events, including `tenant_id` and unknown fields), `JsonContractTest` |
| tenant scoping | header missing, invalid or unknown → 400; another tenant's ids → 404 on every GET; lists, dashboard and timeline isolated; a cursor is refused under another tenant (`ListingApiIT`, `TimelineApiIT`) |
| deterministic cursor pagination, bounded sizes, filters | `ListingApiIT`: pages without gaps or repeats, including when rows are inserted between pages; status and reason filters across pages; cursor bound to endpoint, tenant and filters; limits 0, 201, `abc` and `1.5` refused; unknown or repeated parameters refused |
| exact money, no JS precision loss | `Long.MAX_VALUE` and 2^53+1 round-trip as strings; review evidence `*_minor` members are strings; fractions and exponents rejected, not rounded (`InvoiceApiIT`, `JsonContractTest`, `EvidenceRenderingTest`) |
| overflow-safe totals from one snapshot | `DashboardApiIT`: exact totals for mixed activity; 3 × `Long.MAX_VALUE` = `27670116110564327421`; under concurrent reconciliation, invoice allocated = payment applied = allocation total in every response |
| structured errors without leaks | 500 with `error_id` and no SQL, privilege, role or password text; 503 with `Retry-After` after real lock timeouts; 404, 405, 406, 413 (declared and chunked) and 415 as problem+json (`FailureReportingApiIT`, `ApiSurfaceIT`) |
| OpenAPI matches the implementation | `ApiSurfaceIT` compares the documented operations with Spring's handler mappings, and checks that each operation declares the tenant header and the 400/500/503 responses |
| localhost only | `LoopbackGuard` (unit-tested); `ApiSurfaceIT`: `server.address=127.0.0.1`, and a connection to the host's non-loopback IPv4 address is refused |
| explicit, non-destructive seeding | `DemoTenantSeederIT`: only the named tenants, no financial rows, idempotent; `ApiSurfaceIT`: no seeder and no tenants without the property |

**Verification (actual results)**
`./mvnw -B clean verify`, with no exclusions, run again after the review correction: **BUILD SUCCESS**, 3:01 min.
(The run before the correction had 551 tests, also with 0 failures.)

| module | tests | failures / errors / skipped |
|---|---|---|
| domain | 118 | 0 |
| persistence unit | 5 | 0 |
| persistence integration | 311 (+4 `PaymentIntakeAcceptIT`) | 0 |
| api unit | 28 (`JsonContractTest` 27, `EvidenceRenderingTest` 1) | 0 |
| api integration | 93 (`ApiHealthIT` 4, `InvoiceApiIT` 39, `PaymentEventApiIT` 21, `FailureReportingApiIT` 4, `ListingApiIT` 7, `DashboardApiIT` 4, `TimelineApiIT` 3, `ApiSurfaceIT` 5, `DemoTenantSeederIT` 2, `PostCommitLookupFailureApiIT` 4) | 0 |
| **Total** | **555** | **0** |

- Defects found and fixed during development:
  - Jackson coerced `"source": 42` to a string; textual coercion from numbers and booleans is
    now refused.
  - The OpenAPI file had an unquoted `{id}` in a flow mapping, so it was invalid YAML;
    `ApiSurfaceIT` found it.
- After that run, only documentation changed, plus a comment in `application.yaml`.
- The live `ledgerflow-postgres` container and volume were not touched. All tests use
  Testcontainers.

**Review correction: best-effort enrichment after a confirmed commit**
The review found that `PaymentEventController` and `InvoiceController` read the payment or
invoice again after a confirmed commit, so a failure of that read would have returned a 503 or
500 for an outcome that was already durable. Now:
- The reads are best effort and failures are caught. A failure is logged without its message.
- The 201, 200 or 202, the `Location` header and `status_url` are always returned.
- New response members say what is shown:
  - `invoice_state`: CURRENT or AS_OF_ISSUANCE (the snapshot the issuance saw, so wake-up
    allocations are not reflected)
  - `payment_state`: CURRENT or UNAVAILABLE (`payment` is null)
- Nothing is inferred. The failed-reconciliation `recovery` text no longer says the payment
  "stays PENDING_EVALUATION": a failed attempt does not prove that, so it says the state is not
  known from this attempt and points to `payment` or `status_url`.
- The OpenAPI document, `docs/api/README.md` and ADR-0009 state that a lost response or an
  uncertain commit is resolved by resubmitting the identical request.
- Evidence: `PostCommitLookupFailureApiIT` (4). Spring `@MockitoSpyBean` makes the repository
  lookup throw, and it checks:
  - the 202 with an accepted, matched ingestion and `payment_state=UNAVAILABLE`, with a working
    status URL that shows RECONCILED and the allocation
  - a failed reconciliation and a failed lookup together: 202 FAILED, no claim about the
    payment's state, then recovery by an idempotent replay
  - the 201 with `invoice_state=AS_OF_ISSUANCE` that shows OPEN while the wake-up had actually
    paid the invoice, and a 200 replay with the same marker
  - healthy responses marked CURRENT

**Known limitations**
- No authentication, TLS or rate limiting. The tenant header is demo selection only (ADR-0009).
- A rejected invoice conflict (409) leaves no durable evidence; payment conflicts do.
- The recovery sweep has no endpoint.
- The review queue is read-only.
- An unfiltered `GET /v1/exceptions` has no dedicated `(tenant, created_at, id)` index. That is
  acceptable at demo volume and should be measured in 1H.
- The timeline finds deliveries by the payment's source-qualified reference.
- The lock-timeout test waits about 15 s: three bounded attempts of 5 s.

**Next: review gate for 1E.1.**

### 1E.0: database enforcement of business journals and separate roles (2026-12-19), approved

Prerequisites for 1E only. No REST endpoints, no Kafka, no frontend. Committed locally after the
controlled upgrade of the local database below; not pushed.

**Plan as executed**
1. V5 migration. V1 to V4 are byte-for-byte unchanged; their pins in `MigrationIT` pass, and V5
   is pinned too. V5 adds:
   - deferred, per-row triggers: every invoice and every allocation must commit with its one exact
     journal, and every INVOICE_ISSUED or ALLOCATION journal with its record
   - an immediate matching check on allocations
   - a kind ⇔ key-space check on journals
   - no compensation of business journals: issuance, allocation and real payment receipts
   - upgrade safeguards
   - the runtime grant list, kept in `ledgerflow_apply_runtime_grants()`
2. Roles:
   - `bootstrap.sql`, run by the administrator: idempotent and repairing
   - `ledgerflow_migrator` owns the schema; `ledgerflow_runtime` holds the API's privileges only
   - the API's Flyway now has its own url, user and password
   - Compose: an init script for fresh volumes, and `infra/db/bootstrap-existing-volume.sh` (not
     run) for existing ones
   - `.env.example`, `infra/db/README.md`
3. Test infrastructure:
   - `PostgresTestSupport` runs the real bootstrap, migrates as the migrator, and gives every test
     the runtime role. `OWNER` and `ADMIN` exist only to prove guards hold for stronger sessions.
   - `assertViolation` checks the SQLState and the constraint field of the PostgreSQL error.
   - `RawLedger` writes complete raw records: the record together with its journal.
   - `ScratchDatabase.withV5ChecksDisabled` stages audit defects as the owner.
4. ADR-0008 (new). ADR-0007 updated.

**Review corrections applied (checkpoint review)**
- The 9 enforcement tests now assert SQLState `23514` and the constraint field, not the message.
  The rejection, rollback and nothing-committed assertions are kept.
- The positive allocation fixture now passes the business audit and the ledger audit with zero
  violations. It uses:
  - the issuance service, so the canonical invoice hash is valid
  - real 1C ingestion: canonical hashes, an accepted delivery and the receipt journal
  - correct RECONCILED states
- The compensation ban now also covers real payment receipts. The isolated V3 compensation tests
  still use generic journals outside the business key spaces, and still pass.
- The bootstrap now repairs an overprivileged runtime role (see RuntimeRoleIT below).
- Found and fixed: the bootstrap's "missing password" refusal exited 0, because psql's `\quit`
  takes no exit code. It is now an SQL error, so it exits 3.

**Requirement → evidence**
| Requirement | Where it is shown |
|---|---|
| exactly one correct issuance journal per invoice; correct accounts, sides, amounts and keys | `BusinessJournalEnforcementIT.Issuance`: either order commits; missing (also in autocommit), wrong amount, wrong accounts, swapped sides, split into 3 lines, wrong kind for the key, wrong key for the kind, orphaned, another tenant's invoice, second journal under a variant key → all rolled back, nothing committed |
| exactly one correct allocation journal per allocation | `BusinessJournalEnforcementIT.Allocations`: either order commits and passes both audits with zero violations; missing, wrong amount, wrong accounts, orphaned, malformed key, non-deterministic operation key → refused; counters rolled back too |
| allocation only against the payment's own source-qualified reference, same tenant | `BusinessJournalEnforcementIT.Matching`: another invoice, the same ref from another source, an unqualified ref, no ref, another tenant's invoice → refused at insert, raw SQL as the runtime role |
| business journals cannot be compensated; isolated V3 tests kept | `BusinessJournalEnforcementIT` (issuance, allocation, ingested receipt, unlinked receipt-key journal refused; a generic journal stays compensable); `PostingServiceIT.businessJournalsCannotBeCompensated`; `JournalIntegrityIT.Compensation` (unchanged rules, generic journals) |
| intermediate states allowed, committed state checked | the either-order tests above; the deferred checks are asserted as commit-time `TransactionSystemException` |
| upgrade safeguards; existing data never reset | `MigrationUpgradeIT` (16): V5 refused without the runtime role, for an invoice without a journal, for a wrong-amount journal, for an orphaned journal, and for an allocation the payment never referenced (schema, grants and data all stay at V4); compatible V4 data upgrades with every table handed to the migrator; a V1 volume like the live one is bootstrapped twice and migrated, with its data kept |
| existing guards preserved | all earlier suites pass as the runtime role. Immutability is now checked both ways: the runtime role is denied, and the table owner still hits the trigger (`SchemaConstraintsIT`, `JournalIntegrityIT`, `IngestionSchemaIT`). The V2/V3 unique keys are still shown with every trigger off |
| runtime role: not a superuser, owns nothing, exact grants | `RuntimeRoleIT.Identity`: attributes, no memberships, no owned objects, the exact column-level UPDATE list, no access to migration history, schema or database CREATE, TEMP or `session_replication_role` |
| no runtime DDL, trigger disabling, TRUNCATE or unauthorized mutation | `RuntimeRoleIT.Refusals`: 12 DDL forms, 7 trigger-disabling forms, TRUNCATE and DELETE on all 9 tables, 11 immutable-column updates, migration history and Flyway, privilege escalation (SET ROLE, ALTER ROLE, CREATE ROLE, GRANT, OWNER TO); each must fail with `42501` |
| valid business transactions commit as the runtime role | `RuntimeRoleIT.validBusinessTransactionsCommitAsTheRuntimeRole`, and every service suite (`InvoiceIssuanceIT`, `ReconciliationIT`, `PaymentIngestionIT`, concurrency, recovery, failure) now runs as the runtime role |
| bootstrap repeatable and repairing | `RuntimeRoleIT.Bootstrap`: an overprivileged role is restored to exactly the fresh privilege snapshot, and a further run changes nothing. The role had been given SUPERUSER and other attributes, memberships (one recorded under another grantor), role and per-database settings, a SET grant on `session_replication_role`, ALL on the database, schema and every table, PUBLIC grants on `flyway_schema_history` and `allocations`, default privileges, and a table it owned (kept and handed to the migrator). Also: refuses a non-superuser; refuses missing passwords with exit code 3 |
| Flyway separate from the runtime datasource | `ApiHealthIT` (4): the bootstrap runs, Flyway migrates as `ledgerflow_migrator` (`installed_by`), the pool is `ledgerflow_runtime`, which can neither read the history nor alter tables |

**Verification (actual results)**
`./mvnw -B clean verify`, with no exclusions: **BUILD SUCCESS**, 2:19 min.

| module | tests | failures / errors / skipped |
|---|---|---|
| domain | 118 | 0 |
| persistence unit | 5 | 0 |
| persistence integration | 307 (+28 `BusinessJournalEnforcementIT`, +15 `RuntimeRoleIT`, +7 `MigrationUpgradeIT`, +1 `PostingServiceIT`) | 0 |
| api | 4 | 0 |
| **Total** | **434** | **0** |

- The first full run had 1 error: `PostingServiceIT.concurrentDuplicateOperationKeysPostExactlyOnce`.
  It was a test-fixture race (8 threads inserting one shared invoice id) and has been fixed.
- After the fix, the concurrency suites, `PostingServiceIT` and `RuntimeRoleIT` were run 2 more
  times; both runs passed.
- The live `ledgerflow-pgdata` volume was not touched during development. It was upgraded only
  after approval (below).

**Controlled local database upgrade (2026-12-19, after approval)**
1. Target verified:
   - container `ledgerflow-postgres` (postgres:18.7-trixie, healthy, 127.0.0.1:55432)
   - its only mount is the volume `ledgerflow-pgdata` (Compose project `ledgerflow`)
   - no other container was touched; the container was not recreated
2. Backup taken before any change, into `backups/` (git-ignored):
   - `pre-1E0-20261219T105028Z-globals.sql` (roles, from `pg_dumpall --globals-only`), SHA-256
     `ac881427…27bc95`
   - `pre-1E0-20261219T105028Z-ledgerflow.dump` (`pg_dump -Fc`), SHA-256 `fac0814d…2c4b4`
   - verified with `pg_restore --list`: both tables and their data present
3. State before:
   - migration history: V1 only (checksum 189266098, installed by `ledgerflow`)
   - tenants: 0 rows
   - tables: `flyway_schema_history` and `tenants`, owned by the superuser `ledgerflow`
   - roles: only `ledgerflow`; no functions
4. `infra/db/bootstrap-existing-volume.sh` (local-only default credentials), exit 0:
   - `ledgerflow_migrator`: login, not a superuser
   - `ledgerflow_runtime`: login, not a superuser, NOINHERIT
   - both existing tables handed to the migrator; data unchanged
5. API started from the packaged jar:
   - Flyway validated 5 migrations and applied V2, V3, V4 and V5 in 73 ms ("now at version v5")
   - started in 1.4 s, with no ERROR or WARN in the log
6. Connections:
   - all 10 pool connections were `ledgerflow_runtime`
   - V2 to V5 are recorded as `installed_by = ledgerflow_migrator`; V1 stays `ledgerflow`, with
     its checksum unchanged
7. Checks:
   - `/actuator/health`: UP, db UP
   - the 10 tables and 26 functions in `public` are all owned by `ledgerflow_migrator`
   - neither role is a member of any other role
   - tenants still 0 rows, so the data is preserved
   - the runtime role has no DELETE, TRUNCATE, history access or schema CREATE, but has INSERT
   - as `ledgerflow_runtime`, `TRUNCATE tenants`, `ALTER TABLE invoices ...` and
     `SET session_replication_role` are all refused
   - the SHA-256 of V1 to V5 inside the running jar equals the pins in `MigrationIT`
8. API stopped gracefully; the pool closed (0 runtime sessions left).

**Known limitations**
- Recreating the container after the `compose.yaml` change keeps the volume.
- The V5 commit-time cost has not been measured (1H).
- Only USD exists, so the currency checks can only be exercised for equality.
- The compensation ban stays until a reversal workflow defines its effect on counters.

**Next: 1E.1 (not started).**

### 1D: deterministic invoice reconciliation and allocation (2026-12-19), approved with corrections

**Plan as executed**
1. Domain (no Spring):
   - `InvoiceSubmission`
   - `InvoiceCanonicalForm` v1, with `shasum` golden vectors
   - `CanonicalText`, the encoder now shared with the payment form; the 1C payment golden vectors
     are unchanged and pass
   - `ExactMatching`: pure decision rules
   - `ReconciliationOutcome.Unchanged`
   - `OperationKeys.review`
2. Persistence, with no migration (V1 to V4 untouched, no V5; reasons in ADR-0007):
   - `InvoiceIssuanceService`
   - `ReconciliationService`: `reconcile`, `reconcileAwaiting`, the bounded `sweep`
   - `PaymentIntake`
   - `ReferenceLocks`: advisory lock on the invoice identity
   - `ReconciliationFaults`: test-only hooks
   - `EvidenceJson`
   - `TransientFailures`: which failures may be retried
   - repository additions:
     - `InvoiceRepository.insertIfAbsent` and `lockByReference`
     - `PaymentRepository.findIdsAwaitingInvoice` and `findPendingWork`
     - `ReconciliationIssueRepository.openIfAbsent`
3. `BusinessPostingAudit`: 14 → 33 checks. Invoice and allocation journals, the invoice hash in
   SQL, counters and statuses, states and review items, cross-tenant links, and per-tenant
   AR / UNAPPLIED_RECEIPTS / CASH / REVENUE balances, all over `numeric`.
4. ADR-0007; architecture doc updated.

**Requirement → evidence**
| Requirement | Where it is shown |
|---|---|
| 1 idempotent, atomic issuance; canonical hash | `InvoiceIssuanceIT` (created + exact journal lines, identical retry ×3, retry of a partly paid invoice, 3 conflicting variants keep the original and write nothing, other tenant or source independent, crash before the journal rolls back, 16 concurrent identical → 1 CREATED, 12 concurrent conflicting → 1 version kept and 8 CONFLICT); `InvoiceCanonicalFormTest` (7: golden vectors, null due date, every field, length prefixes, stored vs submitted, versions, domain bounds) |
| 2 exact matching, every case | `ReconciliationIT` (exact, partial, multiple payments, overpayment with residual and evidence, payment against a paid invoice, missing reference, unqualified reference not guessed, other source not matched, identity unchanged); `ExactMatchingTest` (9) |
| 2 AWAITING_INVOICE; payment before invoice and the reverse | `ReconciliationIT.paymentBeforeInvoice…`, `invoiceBeforePayment…`, oldest-first wake-up |
| 3 one transaction, lock order, one allocation per pair, repetition has no effect | `ReconciliationRecoveryIT.aCrashMidAllocationRollsEverythingBack` at 5 points; `ReconciliationIT.repeatedReconciliation…` (footprint, including versions, unchanged); `ReconciliationConcurrencyIT` (12 workers on one payment → 1 allocation) |
| 3 missing-invoice race | `ReconciliationConcurrencyIT`: two deterministic interleavings (each side paused while it holds the lock; the other must block) and 25 racing rounds with no sweep |
| 3 bounded retries | `ReconciliationConcurrencyIT.aLockTimeoutIsRetriedWithinTheBound`: the lock is held for 7 s; the first attempt times out at 5 s and a retry succeeds |
| 3 multiple payments racing one invoice | 20 × 700 against 10,000: 14 full, one split 200 / 500, 5 untouched, 15 allocations and journals |
| 4 crash after ingestion; recovery | `ReconciliationRecoveryIT`: sweep or redelivery after a crash between transactions; crash before any invoice exists; crash after the invoice commits, recovered by the sweep or an issuance retry; bounded, oldest-first sweep in pages of 3; waiting with no invoice is not pending work |
| 4 rollback after partial allocation work | crash at LOCKS_HELD, ALLOCATION_INSERTED, COUNTERS_UPDATED, JOURNAL_POSTED and BEFORE_COMMIT: footprint, rows and versions unchanged, then the retry succeeds once; a review decision crash also rolls back |
| 5 independent audit; defects detected | `ReconciliationAuditIT` (21, a fresh database per test): clean baseline with every outcome, then 19 deliberate defects, each with an exact expected set; a duplicate allocation for a pair is refused even with triggers off; balances beyond `Long.MAX_VALUE` (3 × 4e18) audit clean, and +1 minor unit there is detected |
| 5 cross-tenant isolation | `ReconciliationIT.tenantsNeverMatchEachOther` and `anotherTenantsPaymentCannotBeReconciled`; the audit's cross-tenant check against a tampered link |
| 6 large deterministic fixture | `SyntheticReconciliationFixtureIT` (see below) |

**Large synthetic fixture.** Fixed seed, 3 tenants, 897 shuffled steps:
- 276 invoices and 568 business payments
- identical redeliveries, and duplicates under new event ids
- missing and unqualified references, and other-source references
- 43 crashes before matching and 14 before wake-up
- then one paged sweep

Result: 424 allocations, 112 review items, 84 payments still awaiting. Checks:
1. global audits clean
2. matches a Java model computed only from the plan: per-invoice allocated =
   min(amount, Σ payments naming it), exact sets of AWAITING / MISSING / UNQUALIFIED payments, one
   payment and journal per business record, and per-tenant UNAPPLIED_RECEIPTS
3. a second sequential run is identical payment by payment
4. an 8-thread run matches the order-independent results

**Mutation checks** (temporary edit, targeted suites, restored with SHA-256 verified)
| Mutation | Result |
|---|---|
| M1 no reference lock in matching | caught: both interleaving tests fail. The 25 racing rounds did **not** catch it on that run, so the deterministic tests are the real evidence |
| M2 no reference lock in issuance | caught: the same 2 tests fail |
| M3 early "already evaluated" check removed | **survived**, as expected: `ExactMatching` checks the state again on the locked row |
| M3b that authoritative state check removed | caught: `oneProcessingOfAPayment…` throws on re-evaluation |
| M4 allocate the whole payment instead of min | caught: `ExactMatchingTest`; with unit tests skipped, 1 failure and 6 errors across `ReconciliationIT` and `ReconciliationConcurrencyIT` |
| M5 no review item for a residual | caught: 4 `ReconciliationIT` failures, and the fixture's audit (`residuals_without_review`) |
| M6 every existing invoice identity treated as a replay | caught: 5 `InvoiceIssuanceIT` failures |
| M7 audit stops comparing payment counters | caught: 3 `ReconciliationAuditIT` failures |
| M8 audit stops checking that the matched invoice is the referenced one | caught: `detectsAGuessedMatch…` fails |

**Changes to earlier tests** (all because new checks now see more, none weakened)
- `BusinessPostingAuditIT`: 6 defect tests now also expect the new balance checks they trip.
  For example, a payment without a receipt also leaves CASH and UNAPPLIED_RECEIPTS off.
- `MigrationUpgradeIT`: the raw V3 invoice fixture now carries its canonical v1 hash, because
  the audit now checks invoice hashes. The test still requires both audits to be clean.
- `ReconciliationTypesTest`: the exhaustive switch includes `Unchanged`.
- `AllocationConcurrencyIT`: javadoc only (it no longer stands in for the 1D service).

**Checks run** (`./mvnw -B clean verify`)
Final run: BUILD SUCCESS, 1:57 min.
| Module | Tests | Failures |
|---|---|---|
| domain | 118 (+16: `ExactMatchingTest` 9, `InvoiceCanonicalFormTest` 7) | 0 |
| persistence unit | 2 (`TransientFailuresTest`) | 0 |
| persistence integration | 251. New: `ReconciliationIT` 18, `InvoiceIssuanceIT` 12, `ReconciliationConcurrencyIT` 8, `ReconciliationRecoveryIT` 13, `ReconciliationAuditIT` 21, `SyntheticReconciliationFixtureIT` 1. Unchanged counts: RepositoriesIT 10, SchemaConstraintsIT 28, AllocationConcurrencyIT 4, BusinessPostingAuditIT 14, PaymentIngestionConcurrencyIT 14, MigrationUpgradeIT 9, MigrationIT 8, PostingServiceIT 18, IngestionSchemaIT 17, PaymentIngestionIT 25, JournalIntegrityIT 31 | 0 |
| api | 3 | 0 |
| **Total** | **374** | **0** |

After every 1D test, the structural `LedgerAudit` (whole database) and the `BusinessPostingAudit`
(each tenant the test used) must report zero violations. Migrations: `git diff` of
`db/migration` is empty, and the pinned V1 to V4 SHA-256 values pass.

**Defect found and fixed during verification.** The new retry test showed that PostgreSQL's lock
timeout (SQLState `55P03`) reaches the code as Spring's `UncategorizedSQLException`, not as a
`ConcurrencyFailureException`. So the bounded retry never applied to lock timeouts.
`TransientFailures` now decides by SQLState (`55P03`, `40P01`, `40001`) as well as by exception
type, and both services use it. `TransientFailuresTest` covers the classification, including
non-retryable integrity violations.

**Flakiness.** `ReconciliationConcurrencyIT` and `InvoiceIssuanceIT` were run 5 more times after
the fix; all 5 passed. Before the fix, the retry test failed in all 3 runs that included it, as
described above. Mutation checks M1 to M8 ran before the retry fix; the fix does not touch the
code they mutate.

**Review decisions**
- Invoice conflicts return `CONFLICT` without a durable evidence row: approved for the MVP.
- Database-level journal enforcement becomes a 1E prerequisite (see "Next").

**Review corrections** (applied before commit)
1. **No sweep starvation.** `sweep(tenant, limit, cursor)` pages through a pass in the fixed order
   (occurred_at, tenant_id, id), strictly after the cursor the previous page returned
   (`BatchReport.next`, null at the end of the pass).
   - A failing payment is passed over in that pass and keeps its pending state.
   - It is tried again only in a new pass, so there is never a tight retry loop.
   - `sweep(tenant, limit)` is the first page.
2. **Structured failures.** `BatchReport.failures` lists `Failure` entries: tenant, payment,
   `FailureKind`, `retryable`, SQLState, exception type, message. The kinds are
   `RETRIES_EXHAUSTED` and `TRANSIENT_DATABASE_ERROR` (retryable), and `INTEGRITY_VIOLATION`,
   `INVARIANT_VIOLATION` and `UNEXPECTED` (not retryable). Classification is in `TransientFailures`.
3. **Conflicts never reconcile.** `PaymentIntake` reconciles only after ACCEPTED (new or replayed)
   and DUPLICATE_PAYMENT. PAYMENT_CONFLICT and EVENT_CONFLICT return no reconciliation outcome.
4. **Tests.** New `ReconciliationFailureIT` (5); `TransientFailuresTest` +3.
   - A permanently failing oldest payment, with page size 1: the 3 later payments are all
     reconciled in the same pass, the failure is attempted once per pass, it stays pending with no
     effect, and it is recovered once the defect is gone. Also: a failure in the middle of a page
     does not stop the rest of that page.
   - Retry exhaustion: another transaction holds an uncommitted journal under the allocation's key.
     The lock timeout is 300 ms here, through a package-private constructor; production stays at 5 s.
     Each of the 3 attempts writes the allocation row and both counters, then times out (55P03).
     Afterwards the footprint, versions, payment and invoice are unchanged, with no allocation,
     journal or review item. The sweep reports `RETRIES_EXHAUSTED` (retryable), and recovery then
     allocates exactly once.
   - Conflicting deliveries: the original payment is pending after a crash. A PAYMENT_CONFLICT, an
     EVENT_CONFLICT and their replays all return no reconciliation outcome and create no
     allocation. The sweep then matches the original for its own amount. A legitimate duplicate
     under a new event id may still recover the pending payment.
   - Test-only hooks: `ReconciliationFaults` gained `ATTEMPT_STARTED` and a payment-aware overload.
   - The fixture's recovery pass now pages with the cursor.
5. **ADR-0007 accepted.** It now records that replaying an issuance never duplicates the invoice
   or its journal, but may legitimately finish pending wake-up work. It also records the
   conflict-delivery rule, the cursor and the failure kinds.

**Mutation checks of the corrections** (temporary edit, restored, SHA-256 verified)
- N1 the sweep ignores the cursor → the starvation test fails (the pass never gets past the
  failing payment).
- N2 conflicts start reconciliation → the conflict test fails.
- N3 exhaustion classified as non-retryable → the exhaustion test fails.

**Final verification** (`./mvnw -B clean verify`: BUILD SUCCESS, 2:00 min)
| Module | Tests | Failures |
|---|---|---|
| domain | 118 | 0 |
| persistence unit | 5 | 0 |
| persistence integration | 256 (+5 `ReconciliationFailureIT`) | 0 |
| api | 3 | 0 |
| **Total** | **382** | **0** |

`ReconciliationFailureIT` and `ReconciliationConcurrencyIT` were run 3 more times; all 3 passed.
Migrations: `git diff` of `db/migration` is empty (V1 to V4 unchanged, no V5).

**Known limitations**
- Reconciliation runs synchronously after ingestion, in its own transaction. Stage 2 moves it onto
  workers.
- NEEDS_REVIEW is terminal in 1D. Resolving review items, refunds and manual allocation come later.
- Still open from earlier stages: the Mockito agent warning (1G), the local Compose database still
  at V1, and separate runtime and migration roles (a 1E prerequisite).
- No REST endpoint, frontend, Kafka, refund or performance work was added (scope).

**Next: 1E (not started). Prerequisite before any 1E work:**
- A new migration adding deferred, database-level enforcement of:
  - issuance journal completeness: every invoice has its exact INVOICE_ISSUED journal at commit
  - allocation journal completeness: every allocation has its exact ALLOCATION journal at commit
  - exact posting correctness: accounts, sides and amounts
  - matching integrity: an allocation links a payment only to the invoice its source-qualified
    reference names, in the same tenant
- The existing test fixtures are adapted without weakening any constraint.
- Then the separate runtime and migration roles, as already noted.

### 1C: transactional, idempotent payment ingestion (2026-12-19), approved with corrections

**Plan as executed**
1. Domain (no Spring):
   - `PaymentSubmission`: the validated incoming event.
   - `PaymentCanonicalForm`: versioned event hash and business hash. Explicit `~` for null,
     length-prefixed fields, UTC timestamps with six fractional digits, years 1970 to 9999.
   - `PaymentEvent`, reworked: it recomputes and verifies its hashes, and enforces the status,
     payment and journal rules.
   - `PaymentIngestConflict`, `ExceptionReason.EVENT_ID_CONFLICT`, `OperationKeys.ingestConflict`.
2. `V4__idempotent_payment_ingestion.sql` (V1 to V3 untouched):
   - upgrade safeguard
   - new `payment_ingest` columns: `schema_version`, `hash_version`, `business_hash`, `journal_id`
   - outcome-consistency CHECK
   - insert-as-RECEIVED trigger and resolve-once trigger, with checks against the payment and its
     receipt journal
   - no delete or truncate of ingest rows
   - one accepted delivery per payment
   - insert-only `payment_ingest_conflicts` table
   - review reason `EVENT_ID_CONFLICT`
3. `PaymentIngestionService`:
   - owns a READ COMMITTED transaction and refuses to run inside the caller's
   - claims the event key, then the payment key, each with `ON CONFLICT DO NOTHING`
   - posts through `PostingService`
   - commits conflicts as results; unexpected failures roll back the whole call
   - package-private fault hooks
   - supporting types: `IngestionResult`, `PaymentIngestConflictRepository`,
     `ReconciliationIssueRepository.openForIngestConflict`
4. `BusinessPostingAudit`: 14 SQL checks, whole database or one tenant, including a SQL
   re-implementation of canonical hash v1. ADR-0006; architecture doc updated.

**Checks run** (`./mvnw -B clean verify`: BUILD SUCCESS, 48.6 s)
| Module / suite | Tests | Covers (requirement no.) |
|---|---|---|
| domain | 102 | incl. new `PaymentCanonicalFormTest` (16): golden vectors computed independently with `shasum`, null handling, length prefixes, every business field, eventId and receipt time excluded, instants from other offsets hash equally, 1 µs changes the hash, nanoseconds rejected, range, versions (6). `PaymentTest` +2 for event and conflict rules |
| `PaymentIngestionIT` | 25 | acceptance (unapplied, pending, receipt journal lines and balances); identical replay of accepted, duplicate and conflicting deliveries (1); duplicate payment under new event ids (2); event-id and payment-ref conflicts, retry recorded once, every field difference, evidence committed (3); tenant and source isolation (5); crash at 4 acceptance points, duplicate and conflict paths, then replay succeeds (7, 8); orphan receipt journal aborts with no partial writes; shuffled mixed workload: 10 payments, 80 deliveries, exactly 10 receipts (9) |
| `PaymentIngestionConcurrencyIT` | 14 | 8 threads behind a barrier: identical, same payment under new ids, conflicting payload for one event id, conflicting fields for one payment ref (each repeated 3×), mixed, parallel distinct payments (4) |
| `IngestionSchemaIT` | 17 | raw SQL: insert only as RECEIVED, terminal rows immutable in every column, payload immutable before resolution, no delete or truncate, resolution must agree with the payment's hash, identity and journal, one accepted delivery per payment, evidence insert-only and must show a difference, new review reason |
| `BusinessPostingAuditIT` | 14 | a fresh database per test, dropped afterwards. Clean baseline with all four outcomes, then 12 deliberate defects. Each must raise exactly the expected checks: missing receipt, wrong accounts, wrong amount, orphaned receipt, extra receipt under a made-up key, tampered payment, delivery and evidence, reclassified duplicate and conflict, deleted review item, unresolved event. Also: a second accepted delivery is refused even with triggers off, and SQL and Java hashes agree on 4 edge cases (10) |
| `MigrationUpgradeIT` | 9 | see review corrections |
| Other persistence suites | 99 | `RepositoriesIT` 10, `SchemaConstraintsIT` 28, `AllocationConcurrencyIT` 4, `MigrationIT` 8 (V1 to V3 SHA-256 unchanged), `PostingServiceIT` 18, `JournalIntegrityIT` 31 |
| api `ApiHealthIT` | 3 | boots and migrates through V4 |
| **Total (before review corrections)** | **275** | **0 failures** |

After every ingestion test, the structural `LedgerAudit` (whole database) and the
`BusinessPostingAudit` (each tenant the test used) must report zero violations.

**Additional verification**
- Mutation checks, run on temporary edits and then restored (SHA-256 verified):
  - A: service treats every payment-ref collision as a duplicate → the V4 trigger rejects it;
    `PaymentIngestionIT` 1 failure and 5 errors.
  - B: as A, with the V4 hash check also removed → `PaymentIngestionIT` 5 failures and 1 error
    (outcome assertions and the audit).
  - C: Java existence check instead of `ON CONFLICT` on the event key → `PaymentIngestionConcurrencyIT`
    7 errors (`DuplicateKeyException`).
- Flakiness: `PaymentIngestionConcurrencyIT` ran 5 extra times; all 5 passed.

**Changes to earlier tests (adapting to V4, not weakening them)**
- `RepositoriesIT.paymentAndEventRoundTrip` now uses the new `PaymentEvent` and resolves as
  DUPLICATE_PAYMENT, because PROCESSED now requires a receipt journal. Acceptance is covered by
  `PaymentIngestionIT`.
- `SchemaConstraintsIT`: raw inserts gain the V4 columns. The two "resolved event" tests insert
  RECEIVED and then resolve by UPDATE, because V4 forbids inserting a resolved event. They now
  assert the V4 trigger's message, which fires before the V2 FK.
- `PaymentTest` event tests are rewritten for the new `PaymentEvent` signature.

**Review corrections (applied before commit; V4 was only ever applied to disposable test containers)**
1. V4 resolution trigger compares the immutable business fields null-safely (`IS NOT DISTINCT FROM`:
   invoice_source, invoice_ref, amount_minor, currency, occurred_at), in addition to the hashes.
   PROCESSED and DUPLICATE_PAYMENT need equal fields and an equal hash; CONFLICT needs both to differ.
2. PROCESSED requires the linked receipt journal to have exactly two lines: one CASH debit and one
   UNAPPLIED_RECEIPTS credit, each for the payment amount. It must also be in the payment's currency,
   sealed, and not a compensation.
3. The V4 upgrade safeguard also refuses pre-existing payments and payment receipt journals
   (kind PAYMENT_RECEIVED or a `payment-received/` key), which cannot have an ingestion history.
   `MigrationUpgradeIT` changes:
   - the V2 compatible-data test now targets V3
   - new tests: payments refused, receipt journal refused, receipt journal under another kind refused
   - V3 invoices and their journals upgrade to V4 with both audits clean
4. Raw SQL tests in `IngestionSchemaIT` (+5):
   - copied business hash with one changed field (amount, 1 µs, invoice_ref null to value and value
     to null, invoice_source value to null) is refused as a duplicate, as a conflict and as an
     accepted delivery
   - equal fields with different hashes are refused as both duplicate and conflict
   - balanced journals on wrong accounts are refused: wrong credit account, wrong debit account,
     swapped sides, split credit, split debit
   - a receipt journal for the wrong amount is refused
   - controls: a faithful copy and the exact journal are accepted

   `BusinessPostingAuditIT`: V4 now refuses the wrong-accounts defect, so the test asserts that
   refusal first, then links the journal with triggers off and checks that the audit still flags it.
5. ADR-0006 accepted. It records the approved decisions, and that Stage 2 revisits the transaction
   boundary and the unresolved-event threshold. V4 SHA-256
   `0f3c1b6c2dc2516cc350f0c17e60d3079cb04bc621f3a5cadbf36afa72202c41` is pinned in `MigrationIT`.
   V1 to V3 are unchanged byte for byte (`git diff` empty; pinned hashes pass).

**Mutation checks of the corrections** (temporary edits, then restored, SHA-256 verified)
- D: field comparison reduced to the hash only → 3 `IngestionSchemaIT` copied-hash tests fail.
- E: receipt line checks removed → 2 `IngestionSchemaIT` tests and
  `BusinessPostingAuditIT.detectsAReceiptJournalOnTheWrongAccounts` fail.

**Final verification** (`./mvnw -B clean verify`: BUILD SUCCESS, 53.3 s)
| Module | Tests | Failures |
|---|---|---|
| domain | 102 | 0 |
| persistence | 178 (RepositoriesIT 10, SchemaConstraintsIT 28, AllocationConcurrencyIT 4, BusinessPostingAuditIT 14, PaymentIngestionConcurrencyIT 14, MigrationUpgradeIT 9, MigrationIT 8, PostingServiceIT 18, IngestionSchemaIT 17, PaymentIngestionIT 25, JournalIntegrityIT 31) | 0 |
| api | 3 | 0 |
| **Total** | **283** | **0** |

**Approved decisions** (ADR-0006): grouped review items (one open per payment and reason),
canonical hash versioning (`payments.payload_hash` = business hash v1), a synchronous
unresolved-event audit, and the service owning its transaction.

**Stage 2 must revisit**
- The transaction boundary: async acceptance, then worker resolution, with the same guarantees.
- The `unresolved_ingest_events` check: change it to an age threshold.

**Known limitations**
- Superusers can still bypass triggers. `BusinessPostingAuditIT` shows that the audit detects such
  tampering, and that the unique indexes still hold.
- Still open from 1B: Mockito agent warning (1G), the local Compose database is still at V1, and
  separate runtime and migration roles are a 1E prerequisite.
- No REST endpoint, Kafka, matching or allocation was added (scope).

### 1B: double-entry posting engine (2026-12-18), approved with corrections

**Plan as executed**
1. Domain (no Spring): `OperationKeys`, `Postings` (three business journals plus exact-inverse
   compensation), `JournalTransaction.sameContentAs`, `JournalConflictException`.
2. `V3__journal_sealing.sql`: unsealed insert, validated seal, commit-time sealed check,
   insert-only lines, no mutation after sealing, compensation exact-inverse check.
3. `PostingService` (mandatory caller transaction, idempotent through `ON CONFLICT`, package-private
   `post` and `compensate`), `PostingResult`, row-locking `lockById` on invoices and payments, and
   `LedgerAudit` (14 independent SQL checks).
4. `MigrationIT` now also pins the V2 SHA-256 (committed in bcc76f6). ADR-0005.

**Checks run** (`./mvnw -B clean verify`: BUILD SUCCESS, 22.9 s, 184 tests, 0 failures)
| Suite | Tests | Covers |
|---|---|---|
| Domain unit tests | 84 | incl. `PostingsTest` (8): lines of all three operations, exact inverse, no compensating a compensation, key determinism and length limits |
| `JournalIntegrityIT` | 31 | Raw SQL bypass attempts on: sealing metadata, unsealed commit, empty, single-line, unbalanced, gapped and overflowing journals, sealing editing other columns, mutation and append after sealing, delete and truncate, keys and tenants, compensation (wrong amount, sides, account or line count; duplicate; of a compensation; unsealed original; cross-tenant) |
| `PostingServiceIT` | 18 | Correct entries and account balances, no transaction → refused, caller rollback, rollback after partial posting, crash between header and lines, identical repost, conflicting repost, concurrent duplicate keys (8 threads → 1 posted, 7 already posted), concurrent conflicting keys, compensation exact and idempotent, cross-tenant and duplicate compensation |
| `AllocationConcurrencyIT` | 4 | 20 payments racing for a 10,000-cent invoice: with locks, exactly 10 apply and the invoice is PAID; optimistic without locks and blind SQL increments both end with no over-allocation and no drift; retry has no second effect |
| `MigrationIT`, `SchemaConstraintsIT`, `RepositoriesIT` | 8, 26, 10 | as in 1A; 4 journal and 2 repository tests moved to the 1B suites because V3 now requires sealing |
| `ApiHealthIT` | 3 | unchanged |

Every 1B integration test also runs `LedgerAudit` afterwards and requires all 14 checks to be zero.

**Additional verification**
- Mutation check: I disabled the V3 balance check and the commit-time sealed check in a temporary
  copy. `unbalancedJournalIsRejected` and `unsealedJournalCannotCommit` failed as they should, and
  V3 was then restored byte for byte (hash verified).
- Flakiness: `AllocationConcurrencyIT` and `PostingServiceIT` ran 5 extra times; all 5 passed.

**Issues found and fixed during 1B**
- `-Werror` rejected a trailing space inside a SQL text block in `JournalRepository`.
- A partial `mvn install` left a stale `dev/ledgerflow` artifact in `~/.m2`. I removed it and now
  build only through the reactor (`-pl … -am`).

**Review corrections (applied before commit)**
1. `UNIQUE (tenant_id, payment_id, invoice_id)` on allocations in V3
   (`allocations_one_per_payment_invoice`). Raw-SQL test: a second allocation for the same pair
   under a different operation key is rejected; the same pair in another tenant is independent.
   The operation-key test now uses a different invoice so it isolates that one constraint.
2. V3 upgrade safeguard: refuses (schema left at V2) if V2 journals or lines exist, or if
   duplicate (payment, invoice) allocations exist. `MigrationUpgradeIT` runs 4 scenarios, each in
   its own disposable container. V1 and V2 are unchanged.
3. `LedgerAudit` scope documented as structural only (ADR-0005). Business-posting audits added
   to the 1C and 1D acceptance criteria below.
4. Shared database account documented (ADR-0003). Separate migration and runtime roles are
   scheduled as a 1E prerequisite below.
5. Final V3 SHA-256 `c03fa2217a31106bbb258adaeec691afbcca6f5b9ded1ac29f837a721dcfdd1a` pinned in `MigrationIT`.

**Final verification after corrections** (`./mvnw -B clean verify`: BUILD SUCCESS, 31.3 s)
| Module | Tests | Failures |
|---|---|---|
| domain | 84 | 0 |
| persistence | 103 (RepositoriesIT 10, SchemaConstraintsIT 28, AllocationConcurrencyIT 4, MigrationUpgradeIT 4, MigrationIT 8, PostingServiceIT 18, JournalIntegrityIT 31) | 0 |
| api | 3 | 0 |
| **Total** | **190** | **0** |

**Known limitations / open points for review**
- Compensation is internal only. No refund or allocation-reversal flow exists (by design, ADR-0005).
- The allocation logic in `AllocationConcurrencyIT` is a test harness. The production allocation
  service comes in 1D and must use the same lock order (invoice, then payment).
- PostgreSQL superusers can bypass triggers. The guarantees target application code.
- The Mockito dynamic-agent warning is still printed (scheduled for 1G).
- The local Compose database is still at V1. V2 and V3 are applied only in test containers.

### Acceptance criteria carried forward from the 1B review

**1C (idempotent ingestion) must also add, run after every relevant test and benchmark:**
- Missing journals: every payment has exactly one PAYMENT_RECEIVED journal, under key
  `payment-received/{source}/{ref}`.
- Incorrect amounts or accounts: that journal debits CASH and credits UNAPPLIED_RECEIPTS for
  exactly the payment amount.
- Orphaned journals: every PAYMENT_RECEIVED journal belongs to an existing payment.
- Duplicate and conflicting events produce no additional journal.

**1D (reconciliation and allocation) must also add:**
- Missing journals: every invoice has one INVOICE_ISSUED journal (AR debit, revenue credit,
  invoice amount), and every allocation has one ALLOCATION journal (unapplied-receipts debit,
  AR credit, allocation amount).
- Orphaned journals: no INVOICE_ISSUED or ALLOCATION journal without its business record.
- Incorrect invoice allocations: per invoice, allocated_minor = sum of its allocation rows =
  sum of ALLOCATION journal credits to AR for that invoice. AR balance per tenant = sum of invoice
  amounts − sum of allocations. UNAPPLIED_RECEIPTS balance = sum of payments' unapplied_minor.

**1E prerequisite (before exposing business APIs):**
- Separate database roles: a migration owner role and a restricted runtime role (no DDL, no
  TRUNCATE, no ownership). Tests prove the runtime role cannot disable triggers or mutate the ledger.

### 1A: domain model and persistence (2026-12-18), approved (commit bcc76f6)

**Plan as executed**
1. Immutable domain records with constructor-validated invariants.
2. Migration V2 (new; V1 untouched) with tenant-scoped composite FKs, CHECKs, unique identity and
   operation keys, deferred allocation-total triggers, and immutability triggers.
3. Insert/lookup JDBC repositories, all tenant-scoped.
4. Tests: domain unit tests; raw-SQL constraint tests that bypass Java; repository round trips;
   version-independent migration tests.

**Delivered**
- `domain`:
  - `common`: `TenantId`, `Identifiers`, `Ids` (UUIDv7), `PayloadHash`, `Timestamps`
  - `invoice`: `Invoice`, `InvoiceStatus`
  - `payment`: `Payment`, `PaymentEvent`, `PaymentStatus`, `PaymentEventStatus`, `ReconciliationState`
  - `ledger`: `JournalTransaction`, `JournalLine`, `EntrySide`, `JournalKind`, `AccountCode`, `Allocation`
  - `reconciliation`: sealed `ReconciliationOutcome`, `ReconciliationIssue`, `ExceptionReason`, `IssueStatus`
- `persistence`: `V2__ledger_core_schema.sql` and repositories for tenants, invoices, payments,
  payment events, allocations, journals and issues.
- ADR-0004 (core schema and integrity).

**Checks run** (`./mvnw -B clean verify`: BUILD SUCCESS, 19.6 s)
| Suite | Tests | Result |
|---|---|---|
| Domain unit tests | 70 | Pass |
| `MigrationIT`: all applied, none pending, contiguous versions, idempotent re-run, Flyway validate, V1 SHA-256 pinned | 8 | Pass |
| `SchemaConstraintsIT`: raw SQL against amounts, identity, tenant isolation, allocation bounds, immutability, journal structure, review queue | 28 | Pass |
| `RepositoriesIT`: round trips, tenant-scoped lookups, optimistic versions, single event resolution | 10 | Pass |
| `ApiHealthIT` (migration assertion now version-independent) | 3 | Pass |

**Issues found and fixed during 1A**
- My first V2 draft had one PL/pgSQL identity trigger shared by `invoices` and `payments`. It failed
  because PL/pgSQL resolves `NEW.payment_ref` even on invoice rows. I split it into one function per
  table. V2 had not been committed or applied to any persistent database, only to throwaway test containers.
- The old Stage 0 test asserted schema version "1"; replaced by version-independent checks.

**Review correction (conditional approval)**
- Source-qualified invoice references: new `InvoiceReference` (source + ref); `invoice_source`
  column on payments, payment_ingest and reconciliation_exceptions; unqualified references never
  auto-match (`UNQUALIFIED_REFERENCE`); `AMBIGUOUS_REFERENCE` removed; no bare-reference lookup.
  V2 was corrected in place (only ever applied to disposable test containers). V1 is unchanged and
  its SHA-256 is pinned by `MigrationIT`.
- Re-verified: `./mvnw -B clean verify`, 129 tests, 0 failures (domain 76, persistence 50, api 3).

**Known limitations / open points for review**
- Journal balance at commit and journal immutability are not yet enforced in the database; planned
  as V3 in 1B.
- V2 has not been applied to the local Compose database (`ledgerflow-postgres`, still at V1), so the
  schema can still change after review without resetting it.
- The Mockito dynamic-agent warning is still present (scheduled for 1G).

## Stage 0: bootstrap (2026-12-18), approved

### Review
- 2026-12-18: Stage 0 passed architectural review by the project owner.
- Correction applied before commit: ADR-0002 money range fixed to about ±9.22 × 10^18 cents
  (about ±9.22 × 10^16 USD).
- Post-review host check: JDK 23.0.2 (Oracle) and 24.0.1 (Temurin cask) remain installed next to
  JDK 25. No shell configuration files (`~/.zshrc`, `~/.zprofile`, `~/.bashrc`) were changed, and
  there is no `~/.m2/settings.xml` or `~/.mavenrc`. The only global side effects are the user-level
  JDK 25 folder and the Maven download cache in `~/.m2/repository`.

### Done
- Host inspected: Apple M3 arm64, 8 cores, 24 GiB RAM, about 116 GiB free disk. Docker 29.8.0 /
  Compose v5.5.1; Docker Desktop allocation 8 CPUs / 7.75 GiB. Nine unrelated containers running;
  none were stopped, modified or removed.
- Installed Temurin JDK 25.0.5.1+2 (user-level, SHA-256 verified). Maven Wrapper 3.3.4 pinned to
  Maven 3.10.3 with SHA-256.
- `git init` (branch `main`). Nothing committed.
- Scaffolded the Maven modules `domain`, `persistence`, `api`, plus Compose, CI, CLAUDE.md, README, ADRs 0001 to 0003.

### Exit criteria and evidence
| Criterion | Result | Evidence |
|---|---|---|
| Project builds | Pass | `./mvnw -B clean verify`: BUILD SUCCESS, 16.3 s |
| Clean test command | Pass | 21 tests, 0 failures: `MoneyTest` 14, `BaselineMigrationIT` 4, `ApiHealthIT` 3 |
| Local DB healthy | Pass | `ledgerflow-postgres` healthy on 127.0.0.1:55432; PostgreSQL 18.7 aarch64; data_checksums, fsync, synchronous_commit all `on` |
| API runs against local DB | Pass | Packaged jar: Flyway applied V1; `/actuator/health` UP (db UP); readiness 200; bound to 127.0.0.1:8080 only |
| Initial ADR with constraints | Pass | `docs/decisions/0001` (stack), `0002` (money), `0003` (infra/ports) |

### Commands
```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
./mvnw verify
docker compose -f infra/compose.yaml up -d --wait
```

### Known issues and limitations
- CI workflow is written but has **never run**: there is no remote. It runs on the first push to GitHub.
- The api integration tests print a JDK warning about Mockito/Byte Buddy loading an agent
  dynamically. It is harmless today, but future JDKs will block it. Fix in Stage 1 by configuring
  the Mockito agent explicitly in surefire/failsafe.
- `docs/benchmark-results/`, `runbooks/` and `product/` are not created yet (nothing to put in them).
- No LICENSE chosen yet.
- `ledgerflow-postgres` is left running (`restart: unless-stopped`). Stop it with
  `docker compose -f infra/compose.yaml down`.

### Next: Stage 1 (not started)
Domain invariants, migrations for invoices/payments/journals, synchronous APIs, exact matching,
LedgerSim v0, and the duplicate/race/cross-tenant integration test suite.
