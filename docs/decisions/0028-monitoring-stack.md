# ADR-0028: Optional monitoring stack (Prometheus, Grafana, dashboards, alert rules)

Date: 2026-12-26, amended 2026-12-27 (review corrections) · Status: accepted (Stage 3D.1, after the review corrections below; evidence in `docs/progress.md`)

## Context
ADR-0027 made every service export honest metrics and health on internal-only paths. Stage 3D.1 adds the tools that
read them: a time-series store, dashboards and alert rules. The constraints are the project's: local only and synthetic
data only, every host port on 127.0.0.1, the portable deployment must work without any of this, no new migration, no
change to financial logic, and a dashboard must never present an unobserved value as a healthy one.

## Decision
1. **An optional Compose overlay** (`deploy/compose.monitoring.yaml`, plus `compose.monitoring-distributed.yaml` for the
   distributed stack). `compose.yaml` and `compose.distributed.yaml` do not mention it and are unchanged apart from
   comments; a guard test (`PortableDeploymentFilesTest`) and `monitortest.py static` enforce that the overlay adds
   exactly two services, `prometheus` and `grafana`. Without the overlay nothing differs from Stage 3D.0.
2. **Prometheus v3.5.0 and Grafana 12.1.1**, pinned by version (digests recorded in `docs/progress.md`; never `latest`).
   Prometheus is on the internal `backend` network only and publishes **no port**; it has no admin API and no lifecycle
   endpoint, 2 days or 512 MB of retention, and a project-scoped named volume. Grafana needs a published port, so it is
   on `edge` and `backend` and publishes only `127.0.0.1:${LEDGERFLOW_GRAFANA_PORT:-13000}`; login is required (anonymous
   access, sign-up, analytics, update checks and Gravatar are off). The default admin password is a local-only demo value
   overridden by `LEDGERFLOW_GRAFANA_ADMIN_PASSWORD`.
3. **Discovery without configuration.** The API is scraped through the gateway's internal listener (`netns:9091`,
   ADR-0027). Workers are found by Docker DNS (`dns_sd_configs`, type A) on their service name, so every replica of
   `reconciliation-worker` is a target without editing anything. The synchronous stack uses `prometheus.yml` (API only);
   the distributed overlay switches Prometheus to `prometheus.distributed.yml`.
4. **Alert rules, no Alertmanager.** Rules are Prometheus rule files (`rules/api.yml`, `rules/pipeline.yml`); their state is
   visible in Grafana and in `ALERTS`. There is no Alertmanager because a local demo has no notification destination, and
   a router that sends nowhere would suggest protection that does not exist. The rules are unit-tested with `promtool`.
5. **Unknown is not zero, in every panel and rule.**
   - A NaN never satisfies `> x` or `== 0`, so each threshold alert has a sibling that fires on "not observed"
     (`!= 1` for 0 and NaN, `x != x` for NaN only). A scrape target that is down, absent, or a role with no target at all
     (`absent`-style rule) is its own alert.
   - Stat and state panels map NaN to **Unknown** and a missing series to **No data** (grey); value panels use `last`,
     never `lastNotNull`, so a stale value cannot stand in for the present; time series leave gaps (`spanNulls: false`).
     Both defects were found by looking at a screenshot of a Kafka outage and fixed.
   - **Stale is unknown too.** `*_observation_up` describes the *last attempt*: it stays 1 while an observer hangs or
     stops, although the gauges it guards have already turned NaN (data older than 3 intervals: 45 s for the API's database
     observer, 50 s for the Kafka exporter, 3 x interval + timeout). So `ApiPipelineObservationUnavailable` and
     `KafkaObservationUnavailable` fire on any of: last attempt failed or never ran (`up != 1`), data older than the limit
     (`age_seconds > limit`), age itself NaN, or the metrics missing from a target that is up. The dashboard health tiles
     use `up * (1 + (age > bool limit)) + 0 * age`: Observed (1), **STALE** (2), FAILED (0), Unknown (NaN). The limits are
     tied to the real settings by a static test, and are tied to the default intervals: change an interval, change the
     limit.
   - **No data is not an observed zero.** Count tiles no longer use `or vector(0)`: "Workers not live/ready" and "Targets
     down" are `count(bad) or (count(all) * 0)`, "Alerts firing/pending" use `sum(prometheus_rule_group_rules) * 0`. They
     read 0 only when the thing was observed and nothing is wrong, and *No data* when nothing reports (a synchronous
     stack has no workers). A "Workers reporting" tile shows how many are being observed.
   - A ratio such as the 5xx share is `0` only when requests were served and none failed; with no requests it is a gap.
6. **Counter resets.** Counters are only read through `rate()` / `increase()` and aggregated with `sum()`; a static test
   rejects any dashboard or rule that uses a counter without one. A restarted replica is a new `instance` series, and the
   old one goes stale. `increase()` over a range extrapolates, so the dashboards say "approx." wherever it is displayed
   and nothing compares it with SQL as an exact figure (the exact comparison is made in the tests, over a window with no
   restart, as in Stage 3D.0). Alerts on counters use `increase()` windows, so a restart cannot create a false burst (a
   promtool test covers it) and does not hide a real one after it (another does).
7. **Capped observations are floors.** Outbox and recovery counts stop at 10 000. Panels show them next to a "capped"
   indicator, and alerts fire for the cap itself. Thresholds below the cap still work because a floor above a threshold
   is above the threshold.
8. **Generated dashboards.** Three dashboards (Overview, Workers, API and JVM) are written by
   `deploy/monitoring/tools/make_dashboards.py` and committed as JSON; the test fails when the committed JSON differs
   from the generator. They are provisioned from files, marked not editable, and refuse overwriting through the API.
   Only metrics from `docs/metrics.md` are used (a test compares names, and a live test requires each to exist in
   Prometheus). No panel computes money.
9. **No application change.** No service, migration, benchmark or financial logic was touched in this stage.

## Known limit: DNS discovery cannot see an individual missing replica
Workers are found by resolving their service name, which returns only the replicas that currently exist. A role with
**no** replica is detected (`WorkerRoleMissing`), and a replica that exists but cannot be scraped is `WorkerTargetDown`.
But if one of two `reconciliation-worker` replicas dies and compose does not bring it back (or it was never started), the
remaining replica is the only target: nothing in Prometheus knows a second one was *expected*, so no alert fires and the
`Workers reporting` tile simply reads one lower. Detecting that needs a **desired replica count**, which lives in the
operator's compose command (`--scale`, `LEDGERFLOW_RECON_REPLICAS`) and not in anything Prometheus can see; adding it as a
rule would be a number that can silently disagree with the stack, so none is added. Mitigations that exist: the
reporting-workers tile and partitions-per-replica panel, `docker compose ps`, and the consumer-group assignment (a
missing member shows as its partitions being owned by fewer members). A restarting replica is re-found after its address
changes (15 s DNS refresh); until then its old target is gone rather than down.

## Alternatives rejected
- **Alertmanager now**: no receiver exists; routing to nowhere is a false assurance. Adding one later needs only an
  `alerting:` block and a service.
- **Publishing Prometheus**: nothing needs it from the host; Grafana reaches it internally. One loopback port is the
  smaller surface.
- **Static scrape target lists for replicas**: breaks silently when scaled. DNS discovery follows the compose file.
- **Hand-edited dashboard JSON**: unreviewable diffs and drift; the generator keeps the semantics (unknown mappings, rate
  windows) in one place.
- **A hard-coded expected replica count in the rules**: it would drift from the real `--scale` and give a false alarm or
  false comfort; see the known limit.
- **Making dashboards editable**: edits would live only in a volume and silently diverge from the repository.

## Consequences
- Local resource cost: two more containers (limit 512 MB each) and about 1.4 GB of images. Retention is bounded.
- Thresholds are starting values for a synthetic local stack, not SLOs.
- Prometheus data is volatile demo data (a named volume, removed by `down -v`); the metrics are not an audit trail.
- With no Alertmanager, nothing notifies anyone: someone has to look.
- Staleness limits assume the default observer intervals (a test checks the Kafka one against compose and the API one against
  the code default); an overridden interval needs the rule and tile edited.
- A single missing worker replica is not detected (see the known limit).
- If a worker role is added, `prometheus.distributed.yml`, the role list in `WorkerRoleMissing` and the dashboards need it.
