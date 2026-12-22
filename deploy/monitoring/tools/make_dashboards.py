"""Generates the Grafana dashboards (Stage 3D.1, ADR-0028). Standard library only.

    python3 -I deploy/monitoring/tools/make_dashboards.py          # rewrites deploy/monitoring/grafana/dashboards/*.json
    python3 -I deploy/monitoring/tools/make_dashboards.py --check  # exit 1 if the committed JSON differs (monitortest.py)

Rules every panel follows (docs/monitoring.md):
  * Unknown is not zero. A value that is NaN or has no series shows as "Unknown" / "No data" in grey, never as 0 or green.
    Time series leave a gap for NaN. State timelines have an explicit grey "Unknown" state.
  * Counters are read only through rate() / increase(), which handle process restarts, and are aggregated with sum().
    Raw counter values are never plotted or summed. increase() over a range extrapolates: shown to whole numbers, as
    approximations.
  * Capped counts (outbox pending, recovery states) are shown next to a "Capped" indicator: when it is 1 the figure is a
    floor ("at least").
  * Offset distance is a backlog proxy, not a record count. Outbox ages start at the writing transaction's start.
  * Committed-effect counters are best-effort telemetry; PostgreSQL is the record. Nothing here is money.
"""
import json
import sys
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "grafana" / "dashboards"
DS = {"type": "prometheus", "uid": "ledgerflow-prometheus"}
UNKNOWN = [
    {"type": "special", "options": {"match": "nan", "result": {"text": "Unknown", "color": "gray", "index": 90}}},
    {"type": "special", "options": {"match": "null", "result": {"text": "No data", "color": "gray", "index": 91}}},
]


def target(expr, legend="", ref="A", instant=False, fmt=None):
    t = {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": ref, "range": not instant, "instant": instant}
    if fmt:
        t["format"] = fmt
    return t


class Board:
    def __init__(self, uid, title, description, tags):
        self.uid, self.title, self.description, self.tags = uid, title, description, tags
        self.panels, self.x, self.y, self.rowh, self.id = [], 0, 0, 0, 0

    def _place(self, w, h):
        if self.x + w > 24:
            self.x, self.y, self.rowh = 0, self.y + self.rowh, 0
        pos = {"x": self.x, "y": self.y, "w": w, "h": h}
        self.x += w
        self.rowh = max(self.rowh, h)
        return pos

    def row(self, title):
        self.x, self.y, self.rowh = 0, self.y + self.rowh, 0
        self.id += 1
        self.panels.append({"id": self.id, "type": "row", "title": title, "collapsed": False,
                            "gridPos": {"x": 0, "y": self.y, "w": 24, "h": 1}, "panels": []})
        self.y += 1

    def _add(self, p, w, h):
        self.id += 1
        p.update({"id": self.id, "datasource": DS, "gridPos": self._place(w, h)})
        self.panels.append(p)

    def stat(self, title, expr, desc, w=4, h=4, unit="short", decimals=0, steps=None, mappings=None, legend=""):
        steps = steps or [{"color": "green", "value": None}]
        self._add({"type": "stat", "title": title, "description": desc, "targets": [target(expr, legend, instant=True)],
                   "options": {"reduceOptions": {"calcs": ["last"], "values": False}, "colorMode": "background",
                               "graphMode": "none", "textMode": "value_and_name" if legend else "value"},
                   "fieldConfig": {"defaults": {"unit": unit, "decimals": decimals, "mappings": (mappings or []) + UNKNOWN,
                                                "thresholds": {"mode": "absolute", "steps": steps}}, "overrides": []}}, w, h)

    def series(self, title, targets, desc, unit="short", w=12, h=8, stack=False, minimum=None, maximum=None):
        custom = {"drawStyle": "line", "lineWidth": 1, "fillOpacity": 10, "spanNulls": False, "showPoints": "never",
                  "stacking": {"mode": "normal" if stack else "none"}}
        defaults = {"unit": unit, "custom": custom, "mappings": []}
        if minimum is not None:
            defaults["min"] = minimum
        if maximum is not None:
            defaults["max"] = maximum
        self._add({"type": "timeseries", "title": title, "description": desc, "targets": targets,
                   "options": {"legend": {"displayMode": "table", "placement": "bottom", "calcs": ["last"]},
                               "tooltip": {"mode": "multi", "sort": "desc"}},
                   "fieldConfig": {"defaults": defaults, "overrides": []}}, w, h)

    def states(self, title, expr, legend, desc, good, bad, w=12, h=7):
        """A state timeline: 1 = good, 0 = bad, NaN = Unknown (grey): never drawn as a healthy value."""
        maps = [{"type": "value", "options": {"1": {"text": good, "color": "green", "index": 0},
                                              "0": {"text": bad, "color": "red", "index": 1}}}] + UNKNOWN
        self._add({"type": "state-timeline", "title": title, "description": desc, "targets": [target(expr, legend)],
                   "options": {"mergeValues": True, "showValue": "auto", "legend": {"showLegend": False}},
                   "fieldConfig": {"defaults": {"mappings": maps, "color": {"mode": "fixed", "fixedColor": "gray"},
                                                "thresholds": {"mode": "absolute", "steps": [{"color": "gray", "value": None}]},
                                                "custom": {"fillOpacity": 70}}, "overrides": []}}, w, h)

    def table(self, title, expr, desc, w=24, h=8, hide=()):
        self._add({"type": "table", "title": title, "description": desc, "targets": [target(expr, instant=True, fmt="table")],
                   "options": {"showHeader": True},
                   "transformations": [{"id": "organize", "options": {"excludeByName": {c: True for c in ("Time", "Value", "__name__", *hide)}}}],
                   "fieldConfig": {"defaults": {"custom": {"align": "auto"}}, "overrides": []}}, w, h)

    def text(self, content, w=24, h=4):
        self._add({"type": "text", "title": "How to read this dashboard", "options": {"mode": "markdown", "content": content}}, w, h)
        self.panels[-1].pop("datasource")

    def build(self):
        return {"uid": self.uid, "title": self.title, "description": self.description, "tags": ["ledgerflow", *self.tags],
                "schemaVersion": 41, "version": 1, "editable": False, "graphTooltip": 1, "refresh": "15s",
                "time": {"from": "now-30m", "to": "now"}, "timezone": "browser", "templating": {"list": []},
                "annotations": {"list": []}, "links": [
                    {"title": "Overview", "type": "link", "url": "/d/ledgerflow-overview"},
                    {"title": "Workers", "type": "link", "url": "/d/ledgerflow-workers"},
                    {"title": "API and JVM", "type": "link", "url": "/d/ledgerflow-api"}],
                "panels": self.panels}


RATE = "[$__rate_interval]"
# Health tiles: up * (1 + stale) is 1 (observed), 2 (stale: up still reads 1), 0 (failed); NaN stays NaN, and the "+ 0 * age"
# makes an up of 1 with a NaN age unknown rather than observed. The limits are 3 x the observer interval (API: 15 s ->
# 45 s; Kafka exporter: 3 x 15 s + 5 s timeout -> 50 s), see the alert rules. deploy/monitoring/prometheus/tests/tiles_test.yml
# tests these exact strings and monitortest.py checks they are the ones in the dashboards.
DB_OBSERVATION = ("ledgerflow_pipeline_observation_up * (1 + (ledgerflow_pipeline_observation_age_seconds > bool 45)) "
                  "+ 0 * ledgerflow_pipeline_observation_age_seconds")
KAFKA_OBSERVATION = ("ledgerflow_kafka_lag_observation_up * (1 + (ledgerflow_kafka_lag_observation_age_seconds > bool 50)) "
                     "+ 0 * ledgerflow_kafka_lag_observation_age_seconds")
OBS_MAP = [{"type": "value", "options": {"1": {"text": "Observed", "color": "green", "index": 0},
                                         "2": {"text": "STALE", "color": "orange", "index": 1},
                                         "0": {"text": "FAILED", "color": "red", "index": 2}}}]
RED_IF_POSITIVE = [{"color": "green", "value": None}, {"color": "red", "value": 1}]
GREY = [{"color": "gray", "value": None}]


def overview():
    b = Board("ledgerflow-overview", "LedgerFlow / Overview", "Is the pipeline observed, healthy and keeping up?", ["overview"])
    b.text("**Grey means unknown, not zero.** A figure that cannot be observed is shown as *Unknown* or *No data*, and a "
           "lapse in observation is its own alert. **Counters** are read with `rate()`/`increase()` (restart-safe), and "
           "`increase` over a range is an extrapolated approximation. **Capped** counts stop at 10 000 and are floors when "
           "the *Capped* panel says so. **Offset distance** is a backlog proxy, not a record count. **Outbox age** starts at "
           "the writing transaction's start, so it is not latency. Committed-effect counters are best-effort telemetry: "
           "PostgreSQL is the record. No panel shows money.")
    b.row("Is it observed and healthy?")
    b.stat("Targets up", 'sum(up)', "Scrape targets that answered. Prometheus itself counts as one.", w=3, steps=GREY)
    b.stat("Targets down", 'count(up == 0) or (count(up) * 0)',
           "Targets that did not answer: their figures are unknown, not zero. 0 means every known target answered; "
           "No data means no target is known at all.", w=3, steps=RED_IF_POSITIVE)
    b.stat("Alerts firing", 'count(ALERTS{alertstate="firing"}) or (sum(prometheus_rule_group_rules) * 0)',
           "Alert rules in state firing. 0 only while rules are loaded; No data if no rule group is loaded (then nothing is "
           "being evaluated).", w=3, steps=RED_IF_POSITIVE)
    b.stat("Alerts pending", 'count(ALERTS{alertstate="pending"}) or (sum(prometheus_rule_group_rules) * 0)',
           "Conditions true but not yet for their `for` duration. No data if no rule group is loaded.", w=3,
           steps=[{"color": "green", "value": None}, {"color": "yellow", "value": 1}])
    b.stat("Workers reporting", 'count(ledgerflow_health_live)',
           "Worker processes whose health is being scraped right now. Only reporting workers can be counted: a worker that "
           "is down, or a replica DNS discovery never found, is absent, not zero. Compare with the number you expect. "
           "No data in a synchronous stack, which has no workers.", w=4, steps=GREY)
    b.stat("Workers not live", 'count(ledgerflow_health_live == 0) or (count(ledgerflow_health_live) * 0)',
           "Of the reporting workers, those whose loops stopped beating or whose thread died: restart them. 0 is an observed "
           "zero (workers report and all are live); No data means no worker reports.", w=4, steps=RED_IF_POSITIVE)
    b.stat("Workers not ready", 'count(ledgerflow_health_ready == 0) or (count(ledgerflow_health_ready) * 0)',
           "Of the reporting workers, those live but with a dependency down, unobserved or stale: retrying, do not restart. "
           "0 is an observed zero; No data means no worker reports.", w=4,
           steps=[{"color": "green", "value": None}, {"color": "yellow", "value": 1}])
    b.table("Active alerts", 'ALERTS{alertstate=~"firing|pending"}',
            "Firing and pending alerts (rule files: deploy/monitoring/prometheus/rules). Empty means none are active, "
            "not that every source is observed: see the Unknown panels.", h=10, hide=("alertstate_",))
    b.states("Workers: live", 'ledgerflow_health_live', "{{job}} {{instance}}",
             "1 = making progress. A dependency outage never makes a worker not live.", "Live", "NOT LIVE")
    b.states("Workers: ready", 'ledgerflow_health_ready', "{{job}} {{instance}}",
             "1 = live, started, not stopping, and every dependency freshly observed up.", "Ready", "Not ready")
    b.row("Intake: acknowledged, completed, committed (three different things)")
    b.series("API acknowledgements per second", [target('sum by (kind, outcome) (rate(ledgerflow_api_acknowledgements_total' + RATE + '))', "{{kind}} {{outcome}}")],
             "Requests the API recorded durably and answered. NOT reconciled and NOT notified: in distributed mode the allocation happens later.", unit="reqps")
    b.series("Notifications completed per second (workers)", [target('sum by (result) (rate(ledgerflow_notifications_total' + RATE + '))', "{{result}}")],
             "Handler returns by reconciliation workers. A redelivery or a no-match completes without a financial effect; parked has none.", unit="ops")
    b.series("Committed effects per second", [target('sum by (effect) (rate(ledgerflow_financial_effects_committed_total' + RATE + '))', "{{effect}}")],
             "Effects whose transaction committed, summed over every process. Best-effort telemetry (a crash can lose a count, a restart resets it): PostgreSQL is the record.", unit="ops")
    b.stat("Committed in range (approx.)", 'sum by (effect) (increase(ledgerflow_financial_effects_committed_total[$__range]))',
           "increase() over the selected range, restart-safe but extrapolated, so approximate. Never compare it to SQL as an exact figure.",
           w=6, steps=GREY, legend="{{effect}}")
    b.row("Backlog (capped counts are floors)")
    b.stat("Outbox pending rows", 'ledgerflow_outbox_pending_rows', "Rows waiting to be published. Counted up to 10 000: see Capped.", steps=[{"color": "green", "value": None}, {"color": "yellow", "value": 1000}])
    b.stat("Outbox count capped?", 'ledgerflow_outbox_pending_capped', "1 = the count stopped at its cap; the true backlog is AT LEAST the pending figure.",
           mappings=[{"type": "value", "options": {"0": {"text": "No", "color": "green", "index": 0}, "1": {"text": "CAPPED: at least", "color": "red", "index": 1}}}])
    b.stat("Oldest due outbox row", 'ledgerflow_outbox_oldest_due_seconds', "Seconds since the earliest pending row became due. Starts at the writing transaction's start, so it over-states: not latency.",
           unit="s", decimals=1, steps=[{"color": "green", "value": None}, {"color": "yellow", "value": 60}, {"color": "red", "value": 300}])
    b.stat("Database observation", DB_OBSERVATION,
           "Whether the API's view of the outbox and recovery state is current. Observed = last attempt succeeded and is "
           "younger than 45 s; STALE = last attempt succeeded but is older (the up flag alone still says 1); FAILED = last "
           "attempt failed; Unknown = never observed. While not Observed every figure from it is Unknown.",
           mappings=OBS_MAP)
    b.stat("Recovery: manual review", 'ledgerflow_recovery_state_rows{status="manual_review"}', "Parked notifications that need an operator. Counted up to 10 000.", steps=[{"color": "green", "value": None}, {"color": "red", "value": 1}])
    b.stat("Recovery: scheduled", 'ledgerflow_recovery_state_rows{status="scheduled"}', "Parked notifications waiting for a recovery attempt.", steps=[{"color": "green", "value": None}, {"color": "yellow", "value": 100}])
    b.stat("Recovery counts capped?", 'max(ledgerflow_recovery_state_capped)', "1 = some recovery count stopped at its cap (a floor).",
           mappings=[{"type": "value", "options": {"0": {"text": "No", "color": "green", "index": 0}, "1": {"text": "CAPPED: at least", "color": "red", "index": 1}}}])
    b.series("Outbox pending rows and oldest due age", [target('ledgerflow_outbox_pending_rows', "pending rows (floor if capped)"),
                                                          target('ledgerflow_outbox_oldest_due_seconds', "oldest due, s (transaction-start based)", ref="B")],
             "Gaps are Unknown (the database observation failed), never zero.")
    b.series("Kafka offset distance by topic (backlog proxy)", [target('ledgerflow_kafka_consumer_offset_distance', "{{topic}}")],
             "Log-end offset minus committed offset: offsets, not records. A gap means Unknown: unobserved, stale, or a committed offset that cannot be trusted. It is never a clamped zero.")
    b.stat("Offsets trusted?", 'ledgerflow_kafka_partitions_unverified', "Partitions whose committed offset cannot be trusted (regression, other incarnation, unstamped, halted). Any > 0 makes the topic's distance Unknown.",
           w=6, steps=RED_IF_POSITIVE)
    b.stat("Kafka observation", KAFKA_OBSERVATION,
           "Whether the offset observation is current: Observed (succeeded, younger than 50 s), STALE (succeeded but older; "
           "the up flag alone still says 1), FAILED, or Unknown (never observed).", w=6, mappings=OBS_MAP)
    return b.build()


def workers():
    b = Board("ledgerflow-workers", "LedgerFlow / Workers", "Per-role health, progress and dependencies of the distributed pipeline.", ["workers"])
    b.text("Replicas are separate series (`instance`); a restarted replica starts a new series, so counters are always "
           "read with `rate()`/`increase()` and aggregated. Roles that are not running (a synchronous stack) show *No data*.")
    b.row("Health and dependencies")
    b.states("Dependencies: postgres / kafka", 'ledgerflow_dependency_up', "{{job}} {{instance}} {{dependency}}",
             "Up only if the latest probe succeeded recently. Grey = never observed or stale, which also makes the worker not ready.", "Up", "DOWN")
    b.series("Loop heartbeat age (seconds)", [target('ledgerflow_loop_heartbeat_age_seconds', "{{job}} {{instance}} {{loop}}")],
             "Time since each loop last went round (idle rounds count). Liveness fails only past the loop's own limit (its longest sleep plus a grace).", unit="s")
    b.series("Dependency probe duration, p95", [target('histogram_quantile(0.95, sum by (le, job, dependency) (rate(ledgerflow_dependency_probe_seconds_bucket' + RATE + ')))', "{{job}} {{dependency}}")],
             "One SELECT 1 / one cluster description. Fixed histogram buckets: coarse.", unit="s")
    b.series("Database pool utilisation (0 to 1)", [target('ledgerflow_db_pool_utilization_ratio', "{{job}} {{instance}}")],
             "Connections in use / pool maximum, per worker.", unit="percentunit", minimum=0, maximum=1)
    b.series("Database pool: threads waiting for a connection", [target('ledgerflow_db_pool_connections{state="waiting"}', "{{job}} {{instance}}")],
             "Above zero for long means the pool is too small or queries are slow.")
    b.row("Outbox relay")
    b.series("Rows per second by result", [target('sum by (result) (rate(ledgerflow_outbox_rows_total' + RATE + '))', "{{result}}")],
             "published = Kafka acknowledged AND recorded. retried = rescheduled. lease_lost = another publisher held it. unrecorded = published but not recorded: a duplicate may follow, never a loss.", unit="ops")
    b.series("Round duration, p95 (by outcome)", [target('histogram_quantile(0.95, sum by (le, outcome) (rate(ledgerflow_outbox_round_seconds_bucket' + RATE + ')))', "{{outcome}}")],
             "Claim to last bookkeeping: publish latency, not delivery to a consumer.", unit="s")
    b.series("Failed rounds (increase over 5m)", [target('sum(increase(ledgerflow_outbox_round_failures_total[5m]))', "claim failed")], "Rounds whose claim failed as a whole.")
    b.row("Reconciliation workers")
    b.series("Notifications per second by result", [target('sum by (result) (rate(ledgerflow_notifications_total' + RATE + '))', "{{result}}")],
             "completed / already_complete / quarantined / parked. None of these alone proves a financial effect.", unit="ops")
    b.series("Handler duration, p95 (by result)", [target('histogram_quantile(0.95, sum by (le, result) (rate(ledgerflow_notification_processing_seconds_bucket' + RATE + ')))', "{{result}}")],
             "One handler call including its commit; excludes time buffered before dispatch and the API's work: not end-to-end latency.", unit="s")
    b.series("Handler failures (increase over 5m)", [target('sum(increase(ledgerflow_notification_failures_total[5m]))', "handler threw")], "Each is retried, none acknowledged.")
    b.series("Partitions owned per replica", [target('ledgerflow_consumer_partitions_assigned', "{{instance}}")],
             "Where the 16 partitions are. A surplus replica owns 0: normal.")
    b.series("Polls and backpressure (per second)", [target('sum(rate(ledgerflow_consumer_polls_total' + RATE + '))', "polls"),
                                                       target('sum(rate(ledgerflow_consumer_paused_polls_total' + RATE + '))', "polls with every partition paused", ref="B")],
             "Idle consumers keep polling. Paused polls mean the memory bound is holding records back.", unit="ops")
    b.series("Offset commits per second", [target('sum by (result) (rate(ledgerflow_consumer_commits_total' + RATE + '))', "{{result}}")], "", unit="ops")
    b.row("Recovery sweeper and recovery worker")
    b.series("Sweep passes per second by outcome", [target('sum by (outcome) (rate(ledgerflow_sweeper_passes_total' + RATE + '))', "{{outcome}}")],
             "skipped_locked is normal with replicated sweepers.", unit="ops")
    b.series("Payments per second handled by sweeps", [target('sum by (result) (rate(ledgerflow_sweeper_payments_total' + RATE + '))', "{{result}}")], "", unit="ops")
    b.stat("Last sweep stopped with work left?", 'max(ledgerflow_sweeper_last_pass_more_work)', "1 = the last pass hit its limits with payments still to evaluate (a bounded observation, not a count). Unknown before the first pass.",
           w=6, mappings=[{"type": "value", "options": {"0": {"text": "No", "color": "green", "index": 0}, "1": {"text": "More work", "color": "yellow", "index": 1}}}])
    b.series("Parked notifications handled by recovery (increase over 15m)", [target('sum by (outcome) (increase(ledgerflow_recovery_items_total[15m]))', "{{outcome}}")],
             "exhausted and rejected move to manual review and need an operator.", w=18)
    b.row("Kafka offset exporter")
    b.series("Observation duration, p95", [target('histogram_quantile(0.95, sum by (le, outcome) (rate(ledgerflow_kafka_lag_observation_seconds_bucket' + RATE + ')))', "{{outcome}}")],
             "Four read-only admin calls per observation.", unit="s")
    b.series("Observation age (seconds)", [target('ledgerflow_kafka_lag_observation_age_seconds', "age of the last good observation")], "Beyond three intervals the offset figures turn Unknown.", unit="s")
    return b.build()


def api():
    b = Board("ledgerflow-api", "LedgerFlow / API and JVM", "Request, pool and runtime figures of the API and the workers.", ["api", "jvm"])
    b.text("`http_server_requests` uses route templates (never identifiers) as `uri`. Latency is shown as the average and the "
           "per-interval maximum: the API does not export a request-duration histogram, so there is no honest percentile here.")
    b.row("API requests")
    b.series("Requests per second by status", [target('sum by (status) (rate(http_server_requests_seconds_count{job="api"}' + RATE + '))', "{{status}}")], "", unit="reqps")
    b.series("5xx share of requests", [target('(sum(rate(http_server_requests_seconds_count{job="api",status=~"5.."}' + RATE + ')) or vector(0)) / sum(rate(http_server_requests_seconds_count{job="api"}' + RATE + '))', "5xx share")],
             "0 means requests were served and none failed. A gap means there were no requests in the window: unknown, not a healthy zero.", unit="percentunit", minimum=0)
    b.series("Average request time by route", [target('sum by (uri) (rate(http_server_requests_seconds_sum{job="api"}' + RATE + ')) / sum by (uri) (rate(http_server_requests_seconds_count{job="api"}' + RATE + '))', "{{uri}}")],
             "Route templates only.", unit="s")
    b.series("Slowest request in the interval, by route", [target('max by (uri) (http_server_requests_seconds_max{job="api"})', "{{uri}}")], "", unit="s")
    b.row("API database pool")
    b.series("Connections", [target('hikaricp_connections_active{job="api"}', "active"), target('hikaricp_connections_idle{job="api"}', "idle", ref="B"),
                              target('hikaricp_connections_pending{job="api"}', "waiting", ref="C"), target('hikaricp_connections_max{job="api"}', "max", ref="D")],
             "Waiting above zero for long means saturation.")
    b.series("Time to get a connection (average)", [target('rate(hikaricp_connections_acquire_seconds_sum{job="api"}' + RATE + ') / rate(hikaricp_connections_acquire_seconds_count{job="api"}' + RATE + ')', "acquire")], "", unit="s")
    b.row("JVM and process (API and workers)")
    b.series("Heap used", [target('sum by (job, instance) (jvm_memory_used_bytes{area="heap"})', "{{job}} {{instance}}")], "", unit="bytes")
    b.series("Process CPU usage", [target('process_cpu_usage', "{{job}} {{instance}}")], "", unit="percentunit", minimum=0)
    b.series("GC pause time per second", [target('sum by (job, instance) (rate(jvm_gc_pause_seconds_sum' + RATE + '))', "{{job}} {{instance}}")], "", unit="s")
    b.series("Live threads", [target('jvm_threads_live_threads', "{{job}} {{instance}}")], "")
    b.series("Uptime (restarts show as drops)", [target('process_uptime_seconds', "{{job}} {{instance}}")], "A drop is a restart of that process: its counters restart from zero.", unit="s")
    return b.build()


BOARDS = {"overview.json": overview, "workers.json": workers, "api.json": api}


def main():
    check = "--check" in sys.argv
    bad = []
    for name, fn in BOARDS.items():
        text = json.dumps(fn(), indent=2, sort_keys=True) + "\n"
        path = OUT / name
        if check:
            if not path.exists() or path.read_text() != text:
                bad.append(name)
        else:
            OUT.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
    if bad:
        print("dashboards out of date: " + ", ".join(bad))
        sys.exit(1)


if __name__ == "__main__":
    main()
