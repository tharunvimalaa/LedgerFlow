"""LedgerFlow monitoring tests (Stage 3D.1, ADR-0028). Python standard library only.

    python3 -I deploy/test/monitortest.py [static|sync|distributed|all] [--keep] [--out FILE]

static       no stack: promtool checks the configs and unit-tests every alert rule (unknown vs zero, capped values,
             counter resets); the dashboards are in sync with their generator and only use contract metrics, with
             counters read only through rate()/increase(); the optional overlays are valid compose files and the base
             files do not mention monitoring.
sync         a disposable synchronous stack WITH the monitoring overlay.
distributed  a disposable distributed stack with the monitoring overlays: every replica scraped, rules healthy and quiet,
             metrics equal to SQL for a known workload, a worker restart (counter reset), Kafka and API outages shown as
             unknown (never zero) with the alerts reaching pending, and recovery.

Isolation is the same as stacktest.py: its own `ledgerflow-st-*` compose projects, an explicit env file, verified cleanup,
and a check that the development database container was not touched. Images must exist (compose build; the monitoring
images are pulled by compose or `docker pull`).
"""

import argparse
import base64
import json
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import stacktest as st  # noqa: E402

ROOT = st.ROOT
DEPLOY = ROOT / "deploy"
MON = DEPLOY / "monitoring"
MONITORING = DEPLOY / "compose.monitoring.yaml"
MONITORING_D = DEPLOY / "compose.monitoring-distributed.yaml"
PROM_IMAGE = "prom/prometheus:v3.5.0"
GRAFANA_IMAGE = "grafana/grafana:12.1.1"
GRAFANA_USER, GRAFANA_PASSWORD = "admin", "ledgerflow-local-only"
REPORT = {"scenarios": {}}
check, evidence, Failure = st.check, st.evidence, st.Failure


# ---- static ---------------------------------------------------------------------------------------------------------

def promtool(*args):
    name = "ledgerflow-st-promtool-%s" % st.secrets.token_hex(3)
    p = subprocess.run(["docker", "run", "--rm", "--name", name, "-v", "%s:/etc/prometheus:ro" % (MON / "prometheus"),
                        "--entrypoint", "promtool", PROM_IMAGE, *args], capture_output=True, text=True, timeout=300)
    return p.returncode, p.stdout + p.stderr


def metric_names(expr):
    return set(re.findall(r"\bledgerflow_[a-z0-9_]+", expr))


def exprs_of_rules():
    """(file, alert name, expression) for every alert rule: a small line-based reader of our own rule layout."""
    out = []
    for f in sorted((MON / "prometheus" / "rules").glob("*.yml")):
        lines = f.read_text().splitlines()
        alert, i = None, 0
        while i < len(lines):
            line = lines[i]
            m = re.match(r"\s*- alert:\s*(\S+)", line)
            if m:
                alert = m.group(1)
            m = re.match(r"(\s*)expr:\s*(.*)$", line)
            if m:
                indent, rest = len(m.group(1)), m.group(2)
                if rest.strip() == "|":
                    block = []
                    i += 1
                    while i < len(lines) and (not lines[i].strip() or len(lines[i]) - len(lines[i].lstrip()) > indent):
                        block.append(lines[i].strip())
                        i += 1
                    out.append((f.name, alert, " ".join(block)))
                    continue
                out.append((f.name, alert, rest.strip()))
            i += 1
    return out


def exprs_of_dashboards():
    out = []
    for f in sorted((MON / "grafana" / "dashboards").glob("*.json")):
        d = json.loads(f.read_text())
        for p in d["panels"]:
            for t in p.get("targets", []):
                out.append((f.name, p["title"], t["expr"]))
    return out


def tile_expr(title):
    found = [e for _, t, e in exprs_of_dashboards() if t == title]
    check(len(found) == 1, "dashboard has exactly one panel titled %r" % title, found)
    return found[0]


def check_counters_only_through_rate(label, expr):
    for m in re.finditer(r"\b(ledgerflow_[a-z0-9_]+_total|http_server_requests_seconds_(?:count|sum))\b", expr):
        before = expr[:m.start()].rstrip()
        check(before.endswith(("rate(", "increase(")), "%s: counter %s is read through rate()/increase()" % (label, m.group(1)), expr)


def scenario_static(_keep):
    sc = "static"
    for cfg in ("prometheus.yml", "prometheus.distributed.yml"):
        code, out = promtool("check", "config", "/etc/prometheus/" + cfg)
        check(code == 0, "promtool check config %s" % cfg, out)
    code, out = promtool("check", "rules", "/etc/prometheus/rules/api.yml", "/etc/prometheus/rules/pipeline.yml")
    check(code == 0, "promtool check rules", out)
    for t in ("api_test.yml", "pipeline_test.yml"):
        name = "ledgerflow-st-promtool-%s" % st.secrets.token_hex(3)
        p = subprocess.run(["docker", "run", "--rm", "--name", name, "-v", "%s:/w:ro" % (MON / "prometheus"), "-w", "/w/tests",
                            "--entrypoint", "promtool", PROM_IMAGE, "test", "rules", t], capture_output=True, text=True, timeout=300)
        check(p.returncode == 0 and "SUCCESS" in p.stdout + p.stderr, "promtool unit tests of the alert rules: %s" % t, p.stdout + p.stderr)
    rules = exprs_of_rules()
    check(len(rules) >= 30, "alert rules found (%d)" % len(rules))
    contract = (ROOT / "docs" / "metrics.md").read_text()

    def in_contract(name):
        """The contract lists families as `ledgerflow_x_total`, `..._y_total`: accept a full name or a `...` suffix form."""
        base = re.sub(r"_(bucket|sum|count|max)$", "", name)
        for n in (name, base):
            if n in contract:
                return True
            parts = n.split("_")
            for k in range(1, len(parts)):
                if "..." + "_" + "_".join(parts[k:]) in contract:
                    return True
        return False
    used = set()
    for f, name, e in rules:
        used |= metric_names(e)
        check_counters_only_through_rate("rule %s" % name, e)
    dash = exprs_of_dashboards()
    for f, title, e in dash:
        used |= metric_names(e)
        check_counters_only_through_rate("dashboard %s / %s" % (f, title), e)
    unknown = sorted(n for n in used if not in_contract(n))
    check(not unknown, "every ledgerflow_* metric used by a rule or dashboard is in docs/metrics.md (%d metrics)" % len(used), unknown)
    evidence("static", "metrics_used", sorted(used))
    r = subprocess.run([sys.executable, "-I", str(MON / "tools" / "make_dashboards.py"), "--check"], capture_output=True, text=True)
    check(r.returncode == 0, "committed dashboards equal their generator's output", r.stdout + r.stderr)
    uids = set()
    for f in (MON / "grafana" / "dashboards").glob("*.json"):
        d = json.loads(f.read_text())
        check(d["uid"] not in uids and d.get("editable") is False, "%s: unique uid, not editable" % f.name)
        uids.add(d["uid"])
        for p in d["panels"]:
            if p["type"] in ("stat", "state-timeline"):
                maps = p["fieldConfig"]["defaults"]["mappings"]
                check(any(m["type"] == "special" and m["options"]["match"] == "nan" for m in maps),
                      "%s / %s: NaN is shown as Unknown, not as a value" % (f.name, p["title"]))
            if p["type"] == "timeseries":
                check(p["fieldConfig"]["defaults"]["custom"]["spanNulls"] is False, "%s / %s: gaps are not bridged" % (f.name, p["title"]))
    # Unknown versus zero, staleness and replica semantics of the corrections (3D.1 review).
    tiles_text = (MON / "prometheus" / "tests" / "tiles_test.yml").read_text()
    for title in ("Database observation", "Kafka observation", "Targets down", "Alerts firing", "Alerts pending", "Workers reporting",
                  "Workers not live", "Workers not ready"):
        check(tile_expr(title) in tiles_text, "the %r tile expression is the one promtool tests (tiles_test.yml)" % title)
    for f, title, e in dash:
        check("vector(0)" not in e or title == "5xx share of requests",
              "%s / %s: no `or vector(0)` that would turn missing data into a healthy zero" % (f, title), e)
    compose = (DEPLOY / "compose.distributed.yaml").read_text()
    interval = int(re.search(r'LEDGERFLOW_LAG_INTERVAL_MS:\s*"(\d+)"', compose).group(1)) / 1000
    timeout = int(re.search(r'LEDGERFLOW_LAG_TIMEOUT_MS:\s*"(\d+)"', compose).group(1)) / 1000
    kafka_limit = int(3 * interval + timeout)
    api_interval = int(re.search(r'observe-interval:(\d+)s', (ROOT / "api" / "src" / "main" / "java" / "dev" / "ledgerflow" / "api" / "ops" / "PipelineObserver.java").read_text()).group(1))
    api_limit = 3 * api_interval
    rules_text = {f: (MON / "prometheus" / "rules" / f).read_text() for f in ("api.yml", "pipeline.yml")}
    check("observation_age_seconds > %d\n" % api_limit in rules_text["api.yml"] and "bool %d)" % api_limit in tile_expr("Database observation"),
          "the API staleness limit (%d s = 3 x the observer interval) is what the alert and the tile use" % api_limit)
    check("observation_age_seconds > %d\n" % kafka_limit in rules_text["pipeline.yml"] and "bool %d)" % kafka_limit in tile_expr("Kafka observation"),
          "the Kafka staleness limit (%d s = 3 x interval + timeout in compose.distributed.yaml) is what the alert and the tile use" % kafka_limit)
    # The optional overlay: base files never mention monitoring; the overlays are valid; the service set is additive.
    for f in ("compose.yaml", "compose.distributed.yaml"):
        code = "\n".join(l for l in (DEPLOY / f).read_text().lower().splitlines() if not l.lstrip().startswith("#"))
        check("prometheus" not in code.replace("/actuator/prometheus", "") and "grafana" not in code,
              "%s configures nothing of the monitoring stack (comments aside)" % f)

    def services(files):
        env = st.write_env_file({"LEDGERFLOW_HTTP_PORT": "18999", "LEDGERFLOW_GRAFANA_PORT": "13999"})
        cmd = ["docker", "compose", "--env-file", str(env), "-p", "ledgerflow-st-cfg"]
        for x in files:
            cmd += ["-f", str(x)]
        out = st.run(cmd + ["config", "--services"], env=st.scrubbed_environment()).stdout.split()
        return set(out)
    base, mon = services([st.BASE]), services([st.BASE, MONITORING])
    dbase, dmon = services([st.BASE, st.DISTRIBUTED]), services([st.BASE, st.DISTRIBUTED, MONITORING, MONITORING_D])
    check(mon - base == {"prometheus", "grafana"} and dmon - dbase == {"prometheus", "grafana"} and base < mon,
          "the overlay only adds prometheus and grafana", (sorted(mon - base), sorted(dmon - dbase)))
    evidence(sc, "services", {"base": sorted(base), "with_monitoring": sorted(mon)})


# ---- live helpers ---------------------------------------------------------------------------------------------------

class Grafana:
    def __init__(self, port):
        self.port = port
        self.auth = "Basic " + base64.b64encode(("%s:%s" % (GRAFANA_USER, GRAFANA_PASSWORD)).encode()).decode()

    def get(self, path, auth=True, timeout=30):
        req = urllib.request.Request("http://127.0.0.1:%d%s" % (self.port, path))
        if auth:
            req.add_header("Authorization", self.auth)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, json.loads(r.read() or b"null")
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw or b"null")
            except ValueError:
                return e.code, raw.decode(errors="replace")

    def post(self, path, payload, timeout=30):
        req = urllib.request.Request("http://127.0.0.1:%d%s" % (self.port, path), data=json.dumps(payload).encode(), method="POST")
        req.add_header("Authorization", self.auth)
        req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, json.loads(r.read() or b"null")
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw or b"null")
            except ValueError:
                return e.code, raw.decode(errors="replace")

    def prom(self, path, **params):
        q = urllib.parse.urlencode(params)
        status, body = self.get("/api/datasources/proxy/uid/ledgerflow-prometheus/api/v1/%s%s" % (path, "?" + q if q else ""))
        if status != 200 or not isinstance(body, dict) or body.get("status") != "success":
            raise Failure("prometheus %s %s -> %s %s" % (path, params, status, str(body)[:300]))
        return body["data"]

    def query(self, expr):
        return self.prom("query", query=expr)["result"]

    def value(self, expr):
        """Sum of the result's values (floats incl. NaN); None if the result is empty (no series)."""
        res = self.query(expr)
        if not res:
            return None
        return sum(float(r["value"][1]) for r in res)


def mon_stack(name, files, replicas=None):
    port = st.free_port()
    extra = {"LEDGERFLOW_GRAFANA_PORT": str(port)}
    if replicas:
        extra["LEDGERFLOW_RECON_REPLICAS"] = str(replicas)
    stack = st.Stack(name, files, extra)
    return stack, Grafana(port)


def check_exposure(stack, grafana):
    published = {}
    for c in stack.ps():
        ports = stack.inspect(c["Name"])["NetworkSettings"]["Ports"] or {}
        bindings = [b for v in ports.values() if v for b in v]
        if bindings:
            published[c["Service"]] = sorted({"%s:%s" % (b["HostIp"], b["HostPort"]) for b in bindings})
    check(published == {"netns": ["127.0.0.1:%d" % stack.port], "grafana": ["127.0.0.1:%d" % grafana.port]},
          "only the gateway and Grafana publish a host port, both on 127.0.0.1; Prometheus publishes none", published)
    net = json.loads(st.run(["docker", "network", "inspect", stack.project + "_backend"]).stdout)[0]
    prom = stack.inspect(stack.containers("prometheus")[0])["NetworkSettings"]["Networks"]
    check(list(prom) == [stack.project + "_backend"] and net["Internal"] is True,
          "Prometheus is only on the internal backend network", list(prom))


def check_grafana(stack, grafana, sc):
    status, body = grafana.get("/api/health", auth=False)
    check(status == 200 and body.get("database") == "ok", "Grafana healthy", (status, body))
    check(grafana.get("/api/dashboards/home", auth=False)[0] in (401, 403), "Grafana refuses anonymous access")
    check(grafana.get("/api/search", auth=False)[0] == 401, "dashboards need a login")
    status, ds = grafana.get("/api/datasources")
    check(status == 200 and [d["uid"] for d in ds] == ["ledgerflow-prometheus"] and ds[0]["readOnly"] is True,
          "the Prometheus data source is provisioned and read-only", ds)
    status, health = grafana.get("/api/datasources/uid/ledgerflow-prometheus/health")
    check(status == 200 and health["status"] == "OK", "Grafana reaches Prometheus", health)
    status, found = grafana.get("/api/search?type=dash-db")
    check(status == 200 and sorted(d["uid"] for d in found) == ["ledgerflow-api", "ledgerflow-overview", "ledgerflow-workers"],
          "the three dashboards are provisioned", found)
    for d in found:
        status, full = grafana.get("/api/dashboards/uid/" + d["uid"])
        check(full["meta"]["provisioned"] is True and full["dashboard"].get("editable") is False,
              "%s is provisioned from a file and marked not editable" % d["uid"], full["meta"].get("provisioned"))
        # Grafana still shows canSave to an admin, so the real test is to try: an overwrite must be refused.
        code, resp = grafana.post("/api/dashboards/db", {"dashboard": full["dashboard"], "overwrite": True, "message": "test"})
        check(code in (400, 403, 412) and "provisioned" in json.dumps(resp).lower(),
              "%s cannot be overwritten through the API" % d["uid"], (code, resp))
    env = {e.split("=", 1)[0]: e.split("=", 1)[1] for e in stack.inspect(stack.containers("grafana")[0])["Config"]["Env"] if "=" in e}
    for key, want in (("GF_AUTH_ANONYMOUS_ENABLED", "false"), ("GF_USERS_ALLOW_SIGN_UP", "false"),
                      ("GF_ANALYTICS_REPORTING_ENABLED", "false"), ("GF_ANALYTICS_CHECK_FOR_UPDATES", "false"),
                      ("GF_PLUGINS_PLUGIN_ADMIN_ENABLED", "false")):
        check(env.get(key) == want, "Grafana %s=%s" % (key, want))
    evidence(sc, "grafana", {"dashboards": sorted(d["uid"] for d in found)})


def await_targets(grafana, expected, limit=180):
    def ready():
        data = grafana.prom("targets")["activeTargets"]
        jobs = {}
        for t in data:
            jobs.setdefault(t["labels"]["job"], []).append(t["health"])
        return jobs if {j: len(h) for j, h in jobs.items()} == expected and all(x == "up" for h in jobs.values() for x in h) else None
    return st.wait_until(ready, "targets %s all up" % expected, limit, 5)


def check_rules(grafana, sc, expected_groups):
    groups = grafana.prom("rules")["groups"]
    names = sorted(g["name"] for g in groups)
    check(names == sorted(expected_groups), "alert rule groups loaded: %s" % names, names)
    rules = [r for g in groups for r in g["rules"]]
    check(all(r["health"] == "ok" and not r.get("lastError") for r in rules), "every rule evaluates without error (%d rules)" % len(rules),
          [r["name"] for r in rules if r["health"] != "ok"])
    evidence(sc, "rules", len(rules))
    return rules


def check_quiet(grafana, sc, label):
    """A healthy stack has no alert firing (pending alerts are allowed to settle for a few minutes)."""
    def quiet():
        return not grafana.query('ALERTS{alertstate=~"firing|pending"}')
    try:
        st.wait_until(quiet, "no alert firing or pending", 300, 10)
    except Failure:
        raise Failure("alerts active on a healthy stack (%s): %s" % (label, [r["metric"] for r in grafana.query('ALERTS{alertstate=~"firing|pending"}')]))
    check(True, "no alert is firing or pending on the healthy stack (%s)" % label)


def check_panel_queries(grafana, sc, label, may_be_empty):
    """Every dashboard expression is valid PromQL that Prometheus executes (an error fails). Panels with no series are
    recorded; only panels whose title is in may_be_empty (or every worker/Kafka panel in a synchronous stack) may be."""
    empty, total = [], 0
    for f, title, expr in exprs_of_dashboards():
        expr = expr.replace("$__rate_interval", "1m").replace("$__range", "30m")
        total += 1
        if not grafana.query(expr):
            empty.append((f, title))
    evidence(sc, "panel_queries_" + label, {"executed": total, "no_series": ["%s / %s" % e for e in empty]})
    check(total >= 60, "all %d dashboard expressions executed without error" % total)
    traffic = ("Requests per second by status", "5xx share of requests", "Average request time by route",
               "Slowest request in the interval, by route")    # empty once the request window has passed: unknown, not zero
    unexpected = [e for e in empty if e[1] not in may_be_empty and not (may_be_empty == "sync" and (e[0] != "api.json" or e[1] in traffic))]
    check(not unexpected, "every panel has data except the expected ones (%d without series)" % len(empty), unexpected)


def check_names_exist(grafana, sc):
    """Every ledgerflow_* metric a rule or dashboard uses must exist in Prometheus after a workload (a typo would
    otherwise make a panel or alert silently empty). Counters that Micrometer creates on first event are allowed to be
    absent only if they count failures."""
    present = set(grafana.prom("label/__name__/values"))
    used = set()
    for _, _, e in exprs_of_rules():
        used |= metric_names(e)
    for _, _, e in exprs_of_dashboards():
        used |= metric_names(e)
    missing = sorted(n for n in used if n not in present and n.rsplit("_bucket", 1)[0] not in present)
    evidence(sc, "metric_names_missing", missing)
    check(not missing, "every metric used by a rule or dashboard exists in Prometheus", missing)


def alert_states(grafana, name):
    return {r["metric"].get("alertstate") for r in grafana.query('ALERTS{alertname="%s"}' % name)}


def await_alert(grafana, name, limit=360):
    return st.wait_until(lambda: alert_states(grafana, name) & {"pending", "firing"}, "alert %s pending or firing" % name, limit, 10)


def await_alert_cleared(grafana, name, limit=360):
    return st.wait_until(lambda: not alert_states(grafana, name), "alert %s cleared" % name, limit, 10)


# ---- scenarios ------------------------------------------------------------------------------------------------------

def scenario_sync(keep):
    sc = "monitoring-sync"
    stack, grafana = mon_stack("monsync", [st.BASE, MONITORING])
    evidence(sc, "project", {"name": stack.project, "http_port": stack.port, "grafana_port": grafana.port})
    failed = True
    try:
        evidence(sc, "clean_start_seconds", st.timed_up(stack))
        check_exposure(stack, grafana)
        check_grafana(stack, grafana, sc)
        jobs = await_targets(grafana, {"prometheus": 1, "api": 1})
        evidence(sc, "targets", {j: len(h) for j, h in jobs.items()})
        check_rules(grafana, sc, ["ledgerflow-platform"])
        base = grafana.value('sum(ledgerflow_financial_effects_committed_total{effect="invoice_issued"})') or 0
        expected = st.submit_workload(stack, "m1", 4)
        st.check_workload(stack, sc, "m1", expected)
        time.sleep(35)                                                 # two scrapes after the last request
        got = grafana.value('sum(ledgerflow_financial_effects_committed_total{effect="invoice_issued"})')
        alloc = grafana.value('sum(ledgerflow_financial_effects_committed_total{effect="allocation"})')
        evidence(sc, "effects_vs_sql", {"invoice_issued_metric": got, "invoices_sql": expected["invoices"], "allocation_metric": alloc,
                                         "allocations_sql": expected["allocations"]})
        check(got - base == expected["invoices"] and alloc == expected["allocations"],
              "Prometheus holds the committed-effect counts equal to SQL (no restart in the window)", (got, alloc))
        check_panel_queries(grafana, sc, "sync", "sync")
        # Unknown versus zero on the health tiles: a synchronous stack has no workers, so these are No data, not a healthy 0.
        for title in ("Workers not live", "Workers not ready", "Workers reporting"):
            check(grafana.query(tile_expr(title)) == [], "sync: %r is No data (no worker reports), not 0" % title)
        check(grafana.value(tile_expr("Database observation")) == 1.0, "sync: the database observation tile reads Observed (1)")
        check(grafana.value(tile_expr("Targets down")) == 0.0 and grafana.value(tile_expr("Alerts firing")) == 0.0,
              "sync: targets down and alerts firing are observed zeros")
        check_quiet(grafana, sc, "sync")
        st.run_audit(stack, sc, "after_monitoring")
        failed = False
    finally:
        st.finish(stack, keep, failed)


def scenario_distributed(keep):
    sc = "monitoring-distributed"
    stack, grafana = mon_stack("mondist", [st.BASE, st.DISTRIBUTED, MONITORING, MONITORING_D], replicas=2)
    evidence(sc, "project", {"name": stack.project, "http_port": stack.port, "grafana_port": grafana.port})
    failed = True
    try:
        evidence(sc, "clean_start_seconds", st.timed_up(stack))
        check_exposure(stack, grafana)
        check_grafana(stack, grafana, sc)
        jobs = await_targets(grafana, {"prometheus": 1, "api": 1, "outbox-relay": 1, "reconciliation-worker": 2,
                                       "recovery-sweeper": 1, "recovery-worker": 1, "kafka-lag-monitor": 1})
        evidence(sc, "targets", {j: len(h) for j, h in jobs.items()})
        check_rules(grafana, sc, ["ledgerflow-platform", "ledgerflow-workers"])
        st.await_members(stack, 2)
        check_quiet(grafana, sc, "idle distributed")

        # ---- a known workload: Prometheus holds the same counts as SQL (no restart yet) ----
        expected = st.submit_workload(stack, "m1", 4)
        st.await_drained(stack, sc, "m1")
        st.check_workload(stack, sc, "m1", expected)
        time.sleep(35)
        eff = {e: grafana.value('sum(ledgerflow_financial_effects_committed_total{effect="%s"})' % e)
               for e in ("invoice_issued", "payment_received", "allocation")}
        markers = stack.scalar("SELECT count(*) FROM consumer_processed_events WHERE consumer_group = '%s'" % st.GROUP)
        done = grafana.value('sum(ledgerflow_notifications_total{result="completed"})')
        evidence(sc, "metrics_vs_sql", {"effects": eff, "expected": expected, "notifications_completed": done, "markers_sql": markers})
        check(eff == {"invoice_issued": expected["invoices"], "payment_received": expected["payments"], "allocation": expected["allocations"]},
              "Prometheus counters equal the SQL counts for the known workload", eff)
        check(done == markers, "notifications completed (summed over replicas) equal the processed markers in SQL", (done, markers))
        check(grafana.value('sum(ledgerflow_outbox_pending_rows)') == 0.0 and grafana.value('sum(ledgerflow_kafka_consumer_offset_distance)') == 0.0,
              "backlog and offset distance read 0 when drained and observed")
        check_names_exist(grafana, sc)
        check_panel_queries(grafana, sc, "distributed", ("Active alerts", "Failed rounds (increase over 5m)", "Handler failures (increase over 5m)", "Parked notifications handled by recovery (increase over 15m)", "5xx share of requests"))

        reporting = grafana.value(tile_expr("Workers reporting"))
        check(reporting == 6.0, "the Workers reporting tile counts 6 reporting workers (relay, 2 reconciliation, sweeper, recovery, exporter)", reporting)
        check(grafana.value(tile_expr("Workers not live")) == 0.0 and grafana.value(tile_expr("Workers not ready")) == 0.0,
              "distributed: Workers not live and not ready are observed zeros")
        check(grafana.value(tile_expr("Database observation")) == 1.0 and grafana.value(tile_expr("Kafka observation")) == 1.0,
              "distributed: both observation tiles read Observed (1) on the healthy stack")

        # ---- counter reset: a restarted worker must not look like a failure, and rate()/increase() stay non-negative ----
        victim = stack.containers("reconciliation-worker")[0]
        before_raw = grafana.value('sum(ledgerflow_notifications_total)')
        st.run(["docker", "restart", "--timeout", "40", victim])
        st.wait_until(lambda: stack.inspect(victim)["State"].get("Health", {}).get("Status") == "healthy", "worker healthy", 120, 3)
        st.await_members(stack, 2)
        time.sleep(45)
        after_raw = grafana.value('sum(ledgerflow_notifications_total)')
        inc = [float(r["value"][1]) for r in grafana.query('increase(ledgerflow_notifications_total[10m])')]
        evidence(sc, "counter_reset", {"raw_sum_before": before_raw, "raw_sum_after": after_raw, "increase_series_min": min(inc)})
        check(min(inc) >= 0, "increase() is never negative across the restart", inc)
        check(not alert_states(grafana, "NotificationHandlerFailures"), "a restarted worker did not raise a failure alert")
        check(not alert_states(grafana, "WorkerNotLive"), "a restarted worker did not raise a liveness alert")
        # replacement worker follows the restarted container; the old series simply goes stale
        expected2 = st.submit_workload(stack, "m2", 3)
        st.await_drained(stack, sc, "m2")
        st.check_workload(stack, sc, "m2", expected2)

        # ---- Kafka unavailable: unknown, not zero; alerts reach pending; then recovery ----
        stack.compose("stop", "--timeout", "30", "kafka")
        states = await_alert(grafana, "KafkaObservationUnavailable")
        await_alert(grafana, "DependencyDown")
        dist = grafana.query('ledgerflow_kafka_consumer_offset_distance')
        vals = [r["value"][1] for r in dist]
        evidence(sc, "kafka_outage", {"alert_states": sorted(states), "offset_distance_values": vals})
        check(dist and all(v == "NaN" for v in vals), "offset distance is NaN (unknown) during the outage, never 0", vals)
        check(grafana.value('ledgerflow_kafka_lag_observation_up') == 0.0, "the exporter says its observation failed")
        check(grafana.value(tile_expr("Kafka observation")) == 0.0, "the Kafka observation tile reads FAILED (0) during the outage")
        check(grafana.query('ledgerflow_kafka_consumer_offset_distance and on() (' + tile_expr("Kafka observation") + ' == 1)') == [],
              "no offset distance is shown as observed while the observation tile is not Observed")
        check(grafana.value('count(ledgerflow_health_live == 0)') is None, "no worker became not live because Kafka is down")
        stack.compose("start", "kafka")
        st.wait_until(lambda: any(c["Service"] == "kafka" and c.get("Health") == "healthy" for c in stack.ps()), "kafka healthy", 120, 5)
        await_alert_cleared(grafana, "KafkaObservationUnavailable", 420)
        await_alert_cleared(grafana, "DependencyDown", 420)
        st.await_drained(stack, sc, "after_kafka")

        # ---- API target down: unknown, not zero ----
        stack.compose("stop", "--timeout", "30", "api")
        await_alert(grafana, "LedgerFlowApiTargetDown", 240)
        st.wait_until(lambda: grafana.query('ledgerflow_outbox_pending_rows') == [], "outbox gauge has no series (stale), not 0", 120, 5)
        check(grafana.value('up{job="api"}') == 0.0, "up{job=api} is 0")
        check(grafana.query('sum(ledgerflow_outbox_pending_rows)') == [], "a sum over a vanished gauge is empty (no data), not 0")
        stack.compose("start", "api")
        st.wait_until(lambda: any(c["Service"] == "api" and c.get("Health") == "healthy" for c in stack.ps()), "api healthy", 180, 5)
        await_alert_cleared(grafana, "LedgerFlowApiTargetDown", 300)
        check_quiet(grafana, sc, "after recovery")
        st.run_audit(stack, sc, "after_monitoring")
        st.check_guards(stack, sc)
        failed = False
    finally:
        st.finish(stack, keep, failed)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", nargs="?", default="all", choices=("static", "sync", "distributed", "all"))
    ap.add_argument("--keep", action="store_true")
    ap.add_argument("--out", default=str(HERE / "out" / ("monitortest-%d.json" % int(time.time()))))
    a = ap.parse_args()
    REPORT["started"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    REPORT["images"] = {i: st.run(["docker", "image", "inspect", i, "--format", "{{index .RepoDigests 0}} {{.Architecture}}"]).stdout.strip()
                        for i in (PROM_IMAGE, GRAFANA_IMAGE)}
    REPORT["live_database_before"] = st.live_database_fingerprint()
    before = st.all_test_resources()
    if any(before.values()):
        print("refusing to start: leftover test resources from an earlier run: %s" % before, flush=True)
        sys.exit(2)
    failed = []
    for name, fn in (("static", scenario_static), ("sync", scenario_sync), ("distributed", scenario_distributed)):
        if a.scenario in (name, "all"):
            print("== monitoring: %s" % name, flush=True)
            try:
                fn(a.keep)
                REPORT["scenarios"][name] = "PASS"
            except Exception as e:
                REPORT["scenarios"][name] = "FAIL: %s" % e
                print("  FAIL %s" % e, flush=True)
                failed.append(name)
    REPORT["live_database_after"] = st.live_database_fingerprint()
    REPORT["live_database_untouched"] = REPORT["live_database_before"] == REPORT["live_database_after"]
    REPORT["leftover_test_resources"] = {} if a.keep else st.all_test_resources()
    leftover = any(REPORT["leftover_test_resources"].values())
    REPORT["evidence"] = st.REPORT["scenarios"]
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(REPORT, indent=2, sort_keys=True, default=str))
    print("[3D.1 evidence] live_database_untouched = %s" % REPORT["live_database_untouched"])
    print("[3D.1 evidence] leftover_test_resources = %s" % REPORT["leftover_test_resources"])
    print("[3D.1 evidence] failed = %s" % failed)
    print("report: %s" % a.out)
    sys.exit(1 if failed or leftover or not REPORT["live_database_untouched"] else 0)


if __name__ == "__main__":
    main()
