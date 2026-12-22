"""LedgerFlow portable-stack tests (Stage 3A, ADR-0024). Python standard library only.

Runs the real compose files against ISOLATED, DISPOSABLE resources: every scenario uses its own compose project
(`ledgerflow-st-<random>`), hence its own containers, networks and volumes, and a free loopback host port. It never
uses the `ledgerflow` (development) or `ledgerflow-demo` projects, and removes only what it created.

    python3 -I deploy/test/stacktest.py [sync|distributed|observability|gates|all] [--keep] [--out FILE]

Images must exist (`docker compose -f deploy/compose.yaml build`); the script does not build, so every scenario
tests the same images. It prints `[3A evidence]` lines and writes a JSON report (default deploy/test/out/).

Isolation from the developer's settings: every compose call gets an explicit `--env-file` written by this script, so
`deploy/.env` is never read (a self-test proves it before any scenario), and `LEDGERFLOW_*` / `COMPOSE_*` variables
of the calling shell are removed. Cleanup is verified: a scenario FAILS if `down -v` fails or leaves any container,
network or volume of its project, and the run fails if any `ledgerflow-st-*` resource remains at the end.
"""

import argparse
import http.client
import json
import os
import random
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEPLOY = ROOT / "deploy"
BASE = DEPLOY / "compose.yaml"
DISTRIBUTED = DEPLOY / "compose.distributed.yaml"
sys.path.insert(0, str(ROOT / "benchmarks"))
from ledgerbench import environment  # noqa: E402  the benchmark's durability/role/trigger guards, reused unchanged

PROJECT_PREFIX = "ledgerflow-st-"
LIVE_CONTAINER = "ledgerflow-postgres"           # the development database: observed read-only, never changed
ADMIN = "ledgerflow"
RUNTIME_PASSWORD = "ledgerflow-runtime-local-only"
TOPICS = ("ledger.invoice.v1", "ledger.payment.v1")
GROUP = "ledgerflow.reconciliation.v1"
REPORT = {"scenarios": {}}


class Failure(AssertionError):
    pass


def check(condition, what, detail=None):
    if not condition:
        raise Failure(what + ("" if detail is None else ": %s" % (detail,)))
    print("  ok  %s" % what, flush=True)


def evidence(scenario, key, value):
    REPORT["scenarios"].setdefault(scenario, {})[key] = value
    print("[3A evidence] %s %s = %s" % (scenario, key, json.dumps(value, sort_keys=True, default=str)), flush=True)


def run(args, check_exit=True, timeout=900, env=None, input_text=None):
    p = subprocess.run(args, capture_output=True, text=True, timeout=timeout, env=env, input=input_text)
    if check_exit and p.returncode != 0:
        raise Failure("command failed (%d): %s\n%s\n%s" % (p.returncode, " ".join(args), p.stdout[-3000:],
                                                          p.stderr[-3000:]))
    return p


def scrubbed_environment():
    """The calling environment without anything that could redirect or reconfigure a test project."""
    return {k: v for k, v in os.environ.items() if not k.startswith(("LEDGERFLOW_", "COMPOSE_"))}


def free_port():
    """A loopback port that is free now, in 20000-32000: below the ranges Docker draws automatic host ports from
    (Linux 32768+, macOS/Windows 49152+). Not a guarantee against other programs; it is checked when chosen."""
    for _ in range(200):
        port = random.randint(20000, 32000)
        with socket.socket() as s:
            try:
                s.bind(("127.0.0.1", port))
                return port
            except OSError:
                continue
    raise Failure("no free port")


def live_database_fingerprint():
    """Identity and state of the development database container, to show the tests did not touch it."""
    p = run(["docker", "inspect", LIVE_CONTAINER, "--format",
             "{{.Id}} {{.State.StartedAt}} {{.RestartCount}} {{json .HostConfig.PortBindings}}"], check_exit=False)
    if p.returncode != 0:
        return {"present": False}
    cid, started, restarts, ports = p.stdout.strip().split(" ", 3)
    return {"present": True, "id": cid[:12], "started_at": started, "restarts": restarts, "ports": json.loads(ports)}


def write_env_file(values):
    """An explicit env file for one test project: with --env-file, compose does not read deploy/.env."""
    path = Path(tempfile.mkdtemp(prefix="ledgerflow-st-env-")) / "test.env"
    path.write_text("# stacktest: explicit env file; deploy/.env is not read\n"
                    + "".join("%s=%s\n" % kv for kv in sorted(values.items())))
    return path


class Stack:
    def __init__(self, name, files, extra_env=None):
        self.project = PROJECT_PREFIX + name + "-" + secrets.token_hex(3)
        assert self.project.startswith(PROJECT_PREFIX)
        self.files = files
        self.port = free_port()
        values = {"LEDGERFLOW_HTTP_PORT": str(self.port)}
        values.update(extra_env or {})
        self.env_file = write_env_file(values)
        # Shell variables take precedence over an env file in compose, so the same values are set there too, on a
        # scrubbed copy of the environment: nothing from a developer's shell or deploy/.env reaches a test project.
        self.env = scrubbed_environment()
        self.env.update(values)

    def compose(self, *args, check_exit=True, timeout=900, env=None):
        cmd = ["docker", "compose", "-p", self.project, "--env-file", str(self.env_file)]
        for f in self.files:
            cmd += ["-f", str(f)]
        return run(cmd + list(args), check_exit=check_exit, timeout=timeout, env=env or self.env)

    def ps(self):
        out = self.compose("ps", "-a", "--format", "json").stdout.strip()
        if not out:
            return []
        if out.startswith("["):
            return json.loads(out)
        return [json.loads(line) for line in out.splitlines() if line.strip()]

    def containers(self, service):
        return sorted(c["Name"] for c in self.ps() if c["Service"] == service)

    def inspect(self, container):
        return json.loads(run(["docker", "inspect", container]).stdout)[0]

    # ---- database (read-only by default) ----
    def psql(self, sql, read_only=True):
        env = ["-e", "PGOPTIONS=-c default_transaction_read_only=%s" % ("on" if read_only else "off")]
        p = self.compose("exec", "-T", *env, "postgres", "psql", "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1",
                         "-U", ADMIN, "-d", "ledgerflow", "-c", sql)
        return p.stdout.strip()

    def psql_json(self, sql):
        return json.loads(self.psql(sql))

    def psql_as(self, role, password, sql):
        p = self.compose("exec", "-T", "-e", "PGPASSWORD=" + password, "postgres", "psql", "-X", "-q", "-A", "-t",
                         "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", role, "-d", "ledgerflow", "-c", sql)
        return p.stdout.strip()

    runtime_password = RUNTIME_PASSWORD

    def scalar(self, sql):
        return int(self.psql(sql))

    # ---- HTTP through the gateway (the only host-facing port) ----
    def http(self, method, path, body=None, tenant=None, timeout=20):
        req = urllib.request.Request("http://127.0.0.1:%d%s" % (self.port, path), method=method,
                                     data=None if body is None else json.dumps(body).encode())
        if body is not None:
            req.add_header("Content-Type", "application/json")
        if tenant:
            req.add_header("X-LedgerFlow-Tenant", tenant)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, json.loads(r.read() or b"null")
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw or b"null")
            except ValueError:
                return e.code, raw.decode(errors="replace")

    def resources(self):
        """Every container, network and volume of this project, by compose label and by name prefix."""
        label = "label=com.docker.compose.project=" + self.project
        found = {}
        for kind, cmd, fmt in (("containers", ["docker", "ps", "-a"], "{{.Names}}"),
                               ("networks", ["docker", "network", "ls"], "{{.Name}}"),
                               ("volumes", ["docker", "volume", "ls"], "{{.Name}}")):
            names = set(run(cmd + ["--filter", label, "--format", fmt]).stdout.split())
            names |= {n for n in run(cmd + ["--filter", "name=" + self.project, "--format", fmt]).stdout.split()
                      if n.startswith(self.project)}
            found[kind] = sorted(names)
        return found

    def raw(self, method, path, headers=None, body=None):
        """One request with exactly the given headers (http.client sends its own Host only if none is given)."""
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            h = {"Host": "127.0.0.1:%d" % self.port}
            h.update(headers or {})
            data = None if body is None else json.dumps(body).encode()
            if data is not None:
                h.setdefault("Content-Type", "application/json")
            conn.request(method, path, body=data, headers=h)
            r = conn.getresponse()
            return r.status, r.read().decode(errors="replace")
        finally:
            conn.close()

    def down(self):
        """Removes this project and VERIFIES that nothing of it remains; raises otherwise."""
        p = self.compose("down", "-v", "--remove-orphans", "--timeout", "60", check_exit=False)
        left = self.resources()
        shutil.rmtree(self.env_file.parent, ignore_errors=True)
        if p.returncode != 0 or any(left.values()):
            raise Failure("cleanup of %s failed (down exit %d), left: %s\n%s" % (self.project, p.returncode, left,
                                                                              p.stderr[-2000:]))
        print("  ok  cleanup of %s verified: no container, network or volume left" % self.project, flush=True)


def finish(stack, keep, body_failed):
    """Cleanup after a scenario: a cleanup failure fails the scenario even when its body passed."""
    if keep:
        print("  --keep: leaving %s" % stack.project, flush=True)
        return
    try:
        stack.down()
    except Failure:
        if body_failed:          # report both; the body's failure is the one being raised
            print("  FAIL (also) cleanup of %s" % stack.project, flush=True)
            return
        raise


def env_isolation_selftest():
    """Proves, on a throwaway copy of the compose file, that a poisoned .env next to it IS read by plain compose and
    is NOT read with the explicit --env-file every test project uses."""
    tmp = Path(tempfile.mkdtemp(prefix="ledgerflow-st-envtest-"))
    try:
        shutil.copy(BASE, tmp / "compose.yaml")
        (tmp / ".env").write_text("LEDGERFLOW_HTTP_PORT=1\nLEDGERFLOW_DEMO_TENANTS=poisoned\n"
                                  "COMPOSE_PROJECT_NAME=ledgerflow-poisoned\n")
        env = scrubbed_environment()
        plain = json.loads(run(["docker", "compose", "-f", str(tmp / "compose.yaml"), "config", "--format", "json"],
                               env=env).stdout)
        port = free_port()
        good = write_env_file({"LEDGERFLOW_HTTP_PORT": str(port)})
        try:
            isolated = json.loads(run(["docker", "compose", "-p", PROJECT_PREFIX + "envtest", "--env-file", str(good),
                                       "-f", str(tmp / "compose.yaml"), "config", "--format", "json"],
                                      env=dict(env, LEDGERFLOW_HTTP_PORT=str(port))).stdout)
        finally:
            shutil.rmtree(good.parent, ignore_errors=True)

        def facts(cfg):
            return {"project": cfg["name"], "port": cfg["services"]["netns"]["ports"][0]["published"],
                    "tenants": cfg["services"]["api"]["environment"]["LEDGERFLOW_DEMO_SEEDTENANTS"]}
        result = {"plain_compose_reads_dot_env": facts(plain), "with_test_env_file": facts(isolated)}
        evidence("preflight", "env_isolation", result)
        check(facts(plain) == {"project": "ledgerflow-poisoned", "port": "1", "tenants": "poisoned"},
              "control: plain compose does read a .env next to the compose file", result)
        check(facts(isolated) == {"project": PROJECT_PREFIX + "envtest", "port": str(port), "tenants": "demo-a,demo-b"},
              "with the explicit --env-file, a developer .env has no effect", result)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ---- shared checks -------------------------------------------------------------------------------------------------

def audit_checks():
    """The production LedgerAudit checks, read from the Java source (no copy to drift)."""
    src = (ROOT / "persistence/src/main/java/dev/ledgerflow/persistence/LedgerAudit.java").read_text()
    checks = {}
    for m in re.finditer(r'CHECKS\.put\("(\w+)",\s*(?:"""(.*?)"""|"((?:[^"\\]|\\.)*)")\);', src, re.S):
        checks[m.group(1)] = (m.group(2) or m.group(3)).strip()
    if len(checks) < 14:
        raise Failure("parsed only %d LedgerAudit checks" % len(checks))
    return checks


def container_architectures(stack, scenario):
    """`uname -m` inside every running container: the architecture that actually ran, not the image's label."""
    arch = {}
    for c in stack.ps():
        if c["State"] == "running":
            arch[c["Service"]] = run(["docker", "exec", c["Name"], "uname", "-m"]).stdout.strip()
    evidence(scenario, "container_architectures", arch)
    check(len(set(arch.values())) == 1, "every container runs one architecture (%s)" % ",".join(sorted(set(arch.values()))),
          arch)
    return arch


def run_audit(stack, scenario, label):
    results = {name: stack.scalar(sql) for name, sql in audit_checks().items()}
    evidence(scenario, "ledger_audit_" + label, results)
    check(all(v == 0 for v in results.values()), "ledger audit clean (%d checks, %s)" % (len(results), label),
          {k: v for k, v in results.items() if v})


def check_guards(stack, scenario):
    settings = environment.database_settings(stack)
    environment.require_guards(settings)          # raises on any weakened durability, trigger or role guard
    evidence(scenario, "database_guards", {k: settings[k] for k in (
        "fsync", "synchronous_commit", "full_page_writes", "data_checksums", "applied_migrations",
        "failed_migrations", "runtime_owned_relations", "runtime_forbidden_privileges")}
             | {"triggers": len(settings["triggers"]), "application_session": settings["application_session"]})
    check(True, "durability, data checksums, %d integrity triggers, restricted roles: unchanged guards pass"
          % len(settings["triggers"]))


def check_exposure(stack, scenario):
    """Only the namespace holder publishes a port, on 127.0.0.1 only; gateway and API join its namespace; the API's
    own port is unreachable from the Docker network; the data tier is on an internal network."""
    published = {}
    for c in stack.ps():
        info = stack.inspect(c["Name"])
        ports = info["NetworkSettings"]["Ports"] or {}
        bindings = [b for v in ports.values() if v for b in v]
        if bindings:
            published[c["Service"]] = sorted({"%s:%s" % (b["HostIp"], b["HostPort"]) for b in bindings})
    evidence(scenario, "published_ports", published)
    check(set(published) == {"netns"}, "only the namespace holder publishes a host port", published)
    check(published["netns"] == ["127.0.0.1:%d" % stack.port], "bound to 127.0.0.1:%d only" % stack.port,
          published["netns"])
    net = json.loads(run(["docker", "network", "inspect", stack.project + "_backend"]).stdout)[0]
    check(net["Internal"] is True, "backend network is internal (no route out of Docker)")
    holder = stack.inspect(stack.containers("netns")[0])["Id"]
    for service in ("gateway", "api"):
        mode = stack.inspect(stack.containers(service)[0])["HostConfig"]["NetworkMode"]
        check(mode == "container:" + holder, "%s joins the namespace holder's network namespace" % service, mode)
    check_api_port_closed(stack, scenario)
    status, _ = stack.http("GET", "/actuator/prometheus")
    check(status == 404, "gateway does not forward /actuator/prometheus", status)
    status, body = stack.http("GET", "/actuator/health")
    check(status == 200 and body.get("status") == "UP", "API health UP through the gateway", (status, body))


def check_api_port_closed(stack, scenario, label="from_backend_network"):
    """From another container on the backend network: the gateway's 8080 answers, the API's 8081 does not, and the
    API still has its loopback-only setting (LoopbackGuard would refuse anything else at start)."""
    probe = ("for p in 8080 8081; do if (exec 3<>/dev/tcp/netns/$p) 2>/dev/null; then echo $p:open; "
             "else echo $p:closed; fi; done")
    out = stack.compose("exec", "-T", "postgres", "bash", "-c", probe).stdout.split()
    evidence(scenario, label, out)
    check(out == ["8080:open", "8081:closed"], "API port 8081 unreachable from the Docker network", out)
    env = stack.inspect(stack.containers("api")[0])["Config"]["Env"]
    check("SERVER_ADDRESS=127.0.0.1" in env, "API configured for loopback only (LoopbackGuard unchanged)")


def check_browser_hardening(stack, scenario):
    """Host and Origin rules of the gateway: loopback CLI and same-origin browser access pass; foreign hosts
    (DNS rebinding) and cross-origin or cross-site browser requests are refused, before reaching the API."""
    port = stack.port
    cases = [
        ("cli, no browser headers", {}, 200),
        ("Host localhost:<port>", {"Host": "localhost:%d" % port}, 200),
        ("same-origin browser request", {"Origin": "http://127.0.0.1:%d" % port, "Sec-Fetch-Site": "same-origin"}, 200),
        ("typed URL (Sec-Fetch-Site none)", {"Sec-Fetch-Site": "none"}, 200),
        ("foreign Host (DNS rebinding)", {"Host": "rebind.example:%d" % port}, 421),
        ("Host that only starts with 127.0.0.1", {"Host": "127.0.0.1.nip.io"}, 421),
        ("cross-origin Origin", {"Origin": "http://evil.example"}, 403),
        ("Origin of another localhost port", {"Origin": "http://127.0.0.1:%d" % (port + 1)}, 403),
        ("Origin null (sandboxed or file page)", {"Origin": "null"}, 403),
        ("cross-site request without Origin", {"Sec-Fetch-Site": "cross-site"}, 403),
        ("same-site, other origin", {"Sec-Fetch-Site": "same-site"}, 403),
    ]
    results = {}
    for what, headers, want in cases:
        status, _ = stack.raw("GET", "/actuator/health", headers)
        results[what] = status
        check(status == want, "gateway: %s -> %d" % (what, want), status)
    # A cross-origin write is refused before it reaches the API: nothing is stored.
    status, _ = stack.raw("POST", "/v1/invoices", {"Origin": "http://evil.example", "X-LedgerFlow-Tenant": "demo-a"},
                          {"source": "billing", "external_ref": "INV-xorigin", "amount_minor": "1", "currency": "USD",
                           "issued_at": "2026-01-05T09:00:00Z"})
    stored = stack.scalar("SELECT count(*) FROM invoices WHERE external_ref = 'INV-xorigin'")
    results["cross-origin POST /v1/invoices"] = [status, stored]
    check(status == 403 and stored == 0, "cross-origin POST refused and nothing stored", (status, stored))
    evidence(scenario, "browser_hardening", results)


def check_console_serving(stack, scenario):
    """Stage 3C (ADR-0026): the gateway serves the operations console from the same origin and keeps every earlier rule.
    The console is answered only for its own routes; unknown and restricted paths stay 404 (never the console), the
    Host/Origin rules apply to the console too, and the security headers are present."""
    def full(method, path, headers=None):
        conn = http.client.HTTPConnection("127.0.0.1", stack.port, timeout=10)
        try:
            h = {"Host": "127.0.0.1:%d" % stack.port}
            h.update(headers or {})
            conn.request(method, path, headers=h)
            r = conn.getresponse()
            return r.status, {k.lower(): v for k, v in r.getheaders()}, r.read().decode(errors="replace")
        finally:
            conn.close()

    results = {}
    for path in ("/", "/invoices", "/payments/019b4a52-3c1e-7d2a-8f10-5a6b7c8d9e01", "/exceptions", "/ledger",
                 "/ledger/journals/019b4a52-3c1f-7b35-8a46-7d8e9fa0b013", "/operations", "/index.html"):
        status, headers, body = full("GET", path)
        results[path] = status
        check(status == 200 and "text/html" in headers.get("content-type", "") and "<div id=\"root\">" in body,
              "console route %s served as HTML" % path, (status, headers.get("content-type")))
    status, headers, body = full("GET", "/")
    nonce = re.search(r'name="csp-nonce" content="([0-9a-f]{32})"', body)
    check(nonce is not None and "'nonce-%s'" % nonce.group(1) in headers.get("content-security-policy", ""),
          "index.html carries a per-request nonce that matches the Content-Security-Policy header")
    _, _, body2 = full("GET", "/")
    nonce2 = re.search(r'name="csp-nonce" content="([0-9a-f]{32})"', body2)
    check(nonce2 is not None and nonce2.group(1) != nonce.group(1), "the nonce differs on every request")
    csp = headers.get("content-security-policy", "")
    for needle in ("default-src 'none'", "script-src 'self'", "connect-src 'self'", "frame-ancestors 'none'"):
        check(needle in csp, "CSP contains %s" % needle)
    check("unsafe-inline" not in csp and "unsafe-eval" not in csp, "CSP allows no unsafe-inline or unsafe-eval")
    check(headers.get("x-content-type-options") == "nosniff" and headers.get("x-frame-options") == "DENY"
          and headers.get("referrer-policy") == "no-referrer" and headers.get("cache-control") == "no-store",
          "nosniff, X-Frame-Options, Referrer-Policy and no-store on the entry document")
    asset = re.search(r'src="(/assets/[^"]+\.js)"', body)
    status, headers, _ = full("GET", asset.group(1))
    check(status == 200 and "javascript" in headers.get("content-type", "") and "immutable" in headers.get("cache-control", ""),
          "hashed asset served with an immutable cache policy", (status, headers.get("content-type")))
    status, _, body = full("GET", "/ui-config.json")
    check(status == 200 and json.loads(body) == {"demo_tenants": ["demo-a", "demo-b"]},
          "/ui-config.json lists the configured demo tenants", body)
    # Never the console for anything else
    for path in ("/actuator/prometheus", "/actuator/env", "/actuator/health-not", "/nope", "/assets/missing.js",
                 "/payments.json", "/invoices/../actuator/env", "/v1/unknown", "/.git/config", "/favicon.ico"):
        status, headers, body = full("GET", path)
        results[path] = status
        check(status == 404 and "text/html" not in headers.get("content-type", "") and "id=\"root\"" not in body,
              "%s is 404 and not the console" % path, (status, headers.get("content-type")))
    # Read-only: no writes to console routes
    for method in ("POST", "PUT", "DELETE"):
        status, _, _ = full(method, "/invoices")
        results["%s /invoices" % method] = status
        check(status in (403, 405), "%s on a console route refused" % method, status)
    # Host and Origin rules apply to the console too
    for what, headers_in, want in (("foreign Host (DNS rebinding)", {"Host": "rebind.example:%d" % stack.port}, 421),
                                   ("cross-origin Origin", {"Origin": "http://evil.example"}, 403),
                                   ("cross-site", {"Sec-Fetch-Site": "cross-site"}, 403),
                                   ("same-origin browser load", {"Origin": "http://127.0.0.1:%d" % stack.port,
                                                                  "Sec-Fetch-Site": "same-origin"}, 200)):
        status, _, _ = full("GET", "/", headers_in)
        results["console / " + what] = status
        check(status == want, "console root: %s -> %d" % (what, want), status)
    evidence(scenario, "console_serving", results)


def await_health(stack, limit=90):
    t0 = time.monotonic()
    while time.monotonic() - t0 < limit:
        try:
            if stack.http("GET", "/actuator/health", timeout=3)[0] == 200:
                return round(time.monotonic() - t0, 1)
        except OSError:
            pass
        time.sleep(1)
    return None


def health_now(stack):
    try:
        return stack.http("GET", "/actuator/health", timeout=3)[0]
    except OSError as e:
        return type(e).__name__


def check_gateway_resilience(stack, scenario):
    """The gateway can crash, restart and be recreated without cutting the API off (both join the netns holder);
    the API can restart without the gateway. Restarting the holder itself needs the documented recovery command."""
    gw = lambda: stack.containers("gateway")[0]           # noqa: E731
    api_id = lambda: stack.inspect(stack.containers("api")[0])["Id"]  # noqa: E731
    results = {}
    before_api = api_id()

    restarts = stack.inspect(gw())["RestartCount"]
    run(["docker", "exec", gw(), "nginx", "-s", "quit"])      # nginx exits by itself, as after a crash
    t = await_health(stack)
    results["nginx_exit_then_restart_policy"] = {"recovered_s": t,
                                                 "restart_count": [restarts, stack.inspect(gw())["RestartCount"]]}
    check(t is not None and stack.inspect(gw())["RestartCount"] > restarts,
          "gateway process exit: restart policy restarts it and the API is reachable again", results)

    run(["docker", "restart", gw()])
    results["docker_restart_gateway"] = await_health(stack)
    check(results["docker_restart_gateway"] is not None, "engine-level gateway restart: API reachable", results)

    old = stack.inspect(gw())["Id"]
    stack.compose("up", "-d", "--force-recreate", "--no-deps", "gateway")
    results["force_recreate_gateway"] = await_health(stack)
    check(stack.inspect(gw())["Id"] != old and results["force_recreate_gateway"] is not None,
          "gateway recreated (new container): API reachable", results)

    stack.compose("restart", "gateway")
    results["compose_restart_gateway"] = await_health(stack)
    check(results["compose_restart_gateway"] is not None, "compose restart gateway: API reachable", results)
    check(api_id() == before_api, "the API container was never recreated by gateway operations")

    run(["docker", "restart", stack.containers("api")[0]])
    results["docker_restart_api"] = await_health(stack, 120)
    check(results["docker_restart_api"] is not None, "API restart: reachable again through the same gateway", results)

    # The namespace holder itself: an engine-level restart gives it a new namespace, which the running gateway and
    # API do not follow. Observed, then the documented recovery command.
    run(["docker", "restart", stack.containers("netns")[0]])
    time.sleep(5)
    results["after_netns_restart"] = health_now(stack)
    stack.compose("up", "-d", "--wait", "--wait-timeout", "300", "--force-recreate", "--no-deps", "gateway", "api")
    results["after_documented_recovery"] = await_health(stack, 120)
    evidence(scenario, "gateway_resilience", results)
    check(results["after_documented_recovery"] is not None,
          "after a holder restart, `up -d --force-recreate --no-deps gateway api` restores access", results)
    check_api_port_closed(stack, scenario, "from_backend_network_after_resilience")


def check_java_options(stack, scenario, expected):
    """LEDGERFLOW_JAVA_OPTS reaches every Java container and its JVM command line."""
    seen = {}
    for c in stack.ps():
        if c["Image"].startswith("ledgerflow-app:"):
            env = stack.inspect(c["Name"])["Config"]["Env"]
            value = next((e.split("=", 1)[1] for e in env if e.startswith("LEDGERFLOW_JAVA_OPTS=")), None)
            cmdline = None
            if c["State"] == "running":
                cmdline = run(["docker", "exec", c["Name"], "sh", "-c", "tr '\\0' ' ' < /proc/1/cmdline"]).stdout
            seen[c["Service"]] = {"env": value, "in_jvm_cmdline": None if cmdline is None else expected in cmdline}
    evidence(scenario, "java_options", seen)
    check(seen and all(v["env"] == expected for v in seen.values()),
          "LEDGERFLOW_JAVA_OPTS=%r reaches all %d Java containers" % (expected, len(seen)), seen)
    check(all(v["in_jvm_cmdline"] in (True, None) for v in seen.values()) and
          any(v["in_jvm_cmdline"] for v in seen.values()), "and the running JVMs were started with it", seen)


def check_migration_history(stack, scenario):
    rows = stack.psql("SELECT string_agg(version || ':' || checksum, ',' ORDER BY installed_rank) "
                      "FROM flyway_schema_history WHERE version IS NOT NULL")
    evidence(scenario, "migration_history", rows)
    live = run(["docker", "exec", "-e", "PGOPTIONS=-c default_transaction_read_only=on", LIVE_CONTAINER, "psql",
                "-X", "-q", "-A", "-t", "-U", ADMIN, "-d", "ledgerflow", "-c",
                "SELECT string_agg(version || ':' || checksum, ',' ORDER BY installed_rank) "
                "FROM flyway_schema_history WHERE version IS NOT NULL"], check_exit=False)
    if live.returncode == 0:
        live_rows = live.stdout.strip()
        evidence(scenario, "live_dev_migration_history_read_only", live_rows)
        n = len(live_rows.split(","))
        check(rows.split(",")[:n] == live_rows.split(","),
              "migration checksums equal the development database's (%d shared versions, read-only)" % n)


def migrate_result(stack):
    name = stack.containers("migrate")[0]
    info = stack.inspect(name)
    logs = run(["docker", "logs", name]).stdout + run(["docker", "logs", name]).stderr
    line = next((l for l in logs.splitlines() if "schema current" in l), None)
    return info["State"]["ExitCode"], line


def submit_workload(stack, tag, n):
    """n exact invoice/payment pairs per demo tenant, one partial, one duplicate delivery, one replay, and one
    cross-tenant reference that must not match. Returns the expected state."""
    expected = {"invoices": 0, "payments": 0, "allocations": 0}
    for tenant in ("demo-a", "demo-b"):
        for i in range(n):
            amount = 10000 + i
            s, b = stack.http("POST", "/v1/invoices", {
                "source": "billing", "external_ref": "INV-%s-%d" % (tag, i), "amount_minor": str(amount),
                "currency": "USD", "issued_at": "2026-01-05T09:00:00Z", "due_at": "2026-02-04T00:00:00Z"}, tenant)
            check_status(s, (201,), "issue invoice", b)
            s, b = stack.http("POST", "/v1/payment-events", {
                "event_id": "evt-%s-%d" % (tag, i), "schema_version": 1, "type": "payment.received",
                "source": "ledgersim", "payment_ref": "PAY-%s-%d" % (tag, i), "invoice_source": "billing",
                "invoice_ref": "INV-%s-%d" % (tag, i), "amount_minor": amount, "currency": "USD",
                "occurred_at": "2026-01-06T12:30:00Z"}, tenant)
            check_status(s, (202,), "submit payment", b)
        expected["invoices"] += n
        expected["payments"] += n
        expected["allocations"] += n
    # Replay (same event) and legitimate duplicate delivery (same payment, new event id): no second effect.
    body = {"event_id": "evt-%s-0" % tag, "schema_version": 1, "type": "payment.received", "source": "ledgersim",
            "payment_ref": "PAY-%s-0" % tag, "invoice_source": "billing", "invoice_ref": "INV-%s-0" % tag,
            "amount_minor": 10000, "currency": "USD", "occurred_at": "2026-01-06T12:30:00Z"}
    s, b = stack.http("POST", "/v1/payment-events", body, "demo-a")
    check_status(s, (202,), "identical replay", b)
    s, b = stack.http("POST", "/v1/payment-events", dict(body, event_id="evt-%s-0-dup" % tag), "demo-a")
    check_status(s, (202,), "duplicate delivery", b)
    # Cross-tenant: demo-b pays an invoice ref that exists only in demo-a. It must not match anything.
    s, b = stack.http("POST", "/v1/invoices", {
        "source": "billing", "external_ref": "INV-%s-only-a" % tag, "amount_minor": "777", "currency": "USD",
        "issued_at": "2026-01-05T09:00:00Z"}, "demo-a")
    check_status(s, (201,), "issue tenant-a-only invoice", b)
    s, b = stack.http("POST", "/v1/payment-events", dict(body, event_id="evt-%s-x" % tag, payment_ref="PAY-%s-x" % tag,
                                                          invoice_ref="INV-%s-only-a" % tag, amount_minor=777),
                      "demo-b")
    check_status(s, (202,), "cross-tenant reference accepted for evaluation", b)
    expected["invoices"] += 1
    expected["payments"] += 1
    return expected


def check_status(status, allowed, what, body):
    if status not in allowed:
        raise Failure("%s: HTTP %s %s" % (what, status, body))


def check_workload(stack, scenario, tag, expected):
    q = lambda sql: stack.scalar(sql.replace("{tag}", tag))  # noqa: E731
    got = {
        "invoices": q("SELECT count(*) FROM invoices WHERE external_ref LIKE 'INV-{tag}-%'"),
        "payments": q("SELECT count(*) FROM payments WHERE payment_ref LIKE 'PAY-{tag}-%'"),
        "allocations": q("SELECT count(*) FROM allocations a JOIN payments p ON p.id = a.payment_id "
                         "WHERE p.payment_ref LIKE 'PAY-{tag}-%'"),
        "reconciled": q("SELECT count(*) FROM payments WHERE payment_ref LIKE 'PAY-{tag}-%' "
                        "AND reconciliation_state = 'RECONCILED'"),
        "cross_tenant_payment_state": stack.psql(
            "SELECT reconciliation_state FROM payments WHERE payment_ref = 'PAY-%s-x'" % tag),
        "cross_tenant_invoice_allocated": q("SELECT allocated_minor FROM invoices "
                                            "WHERE external_ref = 'INV-{tag}-only-a'"),
    }
    evidence(scenario, "workload_" + tag, {"expected": expected, "got": got})
    check(got["invoices"] == expected["invoices"], "invoices stored once each (%d)" % expected["invoices"], got)
    check(got["payments"] == expected["payments"], "payments stored once each despite replay and duplicate", got)
    check(got["allocations"] == expected["allocations"] and got["reconciled"] == expected["allocations"],
          "every exact payment reconciled with one allocation (%d)" % expected["allocations"], got)
    check(got["cross_tenant_payment_state"] == "AWAITING_INVOICE" and got["cross_tenant_invoice_allocated"] == 0,
          "cross-tenant reference did not match (tenant isolation)", got)


DRAINED = """SELECT (SELECT count(*) FROM outbox WHERE status <> 'PUBLISHED')
     + (SELECT count(*) FROM payments WHERE reconciliation_state = 'PENDING_EVALUATION')
     + (SELECT count(*) FROM payments p WHERE p.reconciliation_state = 'AWAITING_INVOICE'
          AND EXISTS (SELECT 1 FROM invoices i WHERE i.tenant_id = p.tenant_id
                       AND i.source = p.invoice_source AND i.external_ref = p.invoice_ref))"""


def await_drained(stack, scenario, label, limit=180):
    t0 = time.monotonic()
    while True:
        left = stack.scalar(DRAINED)
        if left == 0:
            break
        if time.monotonic() - t0 > limit:
            raise Failure("not drained after %ds (%d left)" % (limit, left))
        time.sleep(1)
    evidence(scenario, "drained_seconds_" + label, round(time.monotonic() - t0, 1))
    check(True, "asynchronous pipeline drained (%s)" % label)


def graceful_stop(stack, scenario, label):
    names = [c["Name"] for c in stack.ps() if c["State"] == "running"]
    t0 = time.monotonic()
    stack.compose("stop", "--timeout", "60")
    seconds = round(time.monotonic() - t0, 1)
    result = {}
    for name in names:
        info = stack.inspect(name)
        logs = run(["docker", "logs", "--tail", "400", name])
        text = logs.stdout + logs.stderr
        result[name] = {"exit": info["State"]["ExitCode"], "oom": info["State"]["OOMKilled"],
                        "unclean": "did not stop cleanly" in text,
                        "marker": stop_marker(text)}
    evidence(scenario, "graceful_stop_" + label, {"seconds": seconds, "containers": result})
    # 143 = the JVM exited after its shutdown hooks ran on SIGTERM; 0 = PostgreSQL/nginx clean exit. 137 = SIGKILL.
    check(all(r["exit"] in (0, 143) and not r["oom"] for r in result.values()),
          "every container stopped on SIGTERM within the grace period (no SIGKILL, no OOM)", result)
    check(not any(r["unclean"] for r in result.values()), "no service reported an unclean stop", result)
    check(all(r["marker"] for n, r in result.items() if not n.endswith(tuple("-netns-%d" % i for i in range(1, 4)))),
          "every service logged its own clean-stop line (the sleeping namespace holder logs nothing)", result)


STOP_MARKERS = ("database system is shut down", "Graceful shutdown complete", "gracefully shutting down", "1#1: exit",
                "exiting", "stopped", "Kafka Server shut down", "shut down completed")


def stop_marker(text):
    for line in reversed(text.splitlines()):
        for m in STOP_MARKERS:
            if m in line:
                return line.strip()[-160:]
    return None


def durable_state(stack, with_kafka=False):
    state = {
        "system_identifier": stack.psql("SELECT system_identifier FROM pg_control_system()"),
        "counts": stack.psql("SELECT json_build_object('invoices', (SELECT count(*) FROM invoices), "
                             "'payments', (SELECT count(*) FROM payments), "
                             "'journals', (SELECT count(*) FROM journal_transactions), "
                             "'allocations', (SELECT count(*) FROM allocations), "
                             "'tenants', (SELECT count(*) FROM tenants))"),
    }
    if with_kafka:
        state["topic_ids"] = topic_ids(stack)
    return state


def topic_ids(stack):
    out = stack.compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092",
                        "--describe", "--topic", ",".join(TOPICS)).stdout
    return dict(re.findall(r"Topic:\s*(\S+)\s+TopicId:\s*(\S+)\s+PartitionCount:\s*8", out))


def group_assignment(stack):
    """{client id: sorted ["topic:partition", ...]} as the broker reports it (read-only describe)."""
    out = stack.compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server",
                        "kafka:9092", "--describe", "--group", GROUP, "--members", "--verbose",
                        check_exit=False).stdout
    result = {}
    # GROUP CONSUMER-ID HOST CLIENT-ID #PARTITIONS CURRENT-EPOCH CURRENT-ASSIGNMENT ...
    for cols in (l.split() for l in out.splitlines() if l.startswith(GROUP)):
        parts = []
        if len(cols) > 6 and cols[6] != "-":
            for chunk in cols[6].split(";"):
                topic, nums = chunk.split(":")
                parts += ["%s:%s" % (topic, p) for p in nums.split(",")]
        if len(parts) != int(cols[4]):
            raise Failure("unparsed assignment line: %s" % cols)
        result[cols[3]] = sorted(parts)
    return result


def await_members(stack, n, limit=120):
    """Waits for a SETTLED group of n members: every member owns at least one partition, ownership is disjoint and
    covers all 16, and two samples 3 s apart are identical (a mid-rebalance snapshot fails this)."""
    t0, previous = time.monotonic(), None
    while time.monotonic() - t0 < limit:
        a = group_assignment(stack)
        owned = [p for ps in a.values() for p in ps]
        settled = (len(a) == n and all(a.values()) and len(owned) == 16 and len(set(owned)) == 16)
        if settled and a == previous:
            return a
        previous = a if settled else None
        time.sleep(3)
    raise Failure("group did not settle at %d members: %s" % (n, group_assignment(stack)))


def work_by_replica(stack, assignment, since):
    """Markers written since `since` (database time), attributed to the replica that owned their partition. Valid
    only while the assignment was stable over the window, which the caller checks before and after."""
    rows = stack.psql("SELECT topic || ':' || kafka_partition, count(*) FROM consumer_processed_events "
                      "WHERE consumer_group = '%s' AND processed_at >= '%s' GROUP BY 1" % (GROUP, since))
    owner = {p: c for c, ps in assignment.items() for p in ps}
    counts = {c: 0 for c in assignment}
    for line in rows.splitlines():
        part, n = line.split("|")
        counts[owner[part]] += int(n)
    return counts


def db_now(stack):
    return stack.psql("SELECT now()")


def replica_phase(stack, scenario, n, tag, pairs):
    """With n replicas: a settled group of n distinct members, a workload, a drain, an assignment unchanged over the
    window, and every replica having completed work in it. Returns the workload's expected state."""
    check(len(stack.containers("reconciliation-worker")) == n, "%d reconciliation worker container(s)" % n)
    assignment = await_members(stack, n)
    evidence(scenario, "assignment_%d_replicas" % n, assignment)
    check(len(assignment) == n, "%d distinct consumers, each owning partitions, together all 16" % n, assignment)
    since = db_now(stack)
    expected = submit_workload(stack, tag, pairs)
    await_drained(stack, scenario, tag)
    check(group_assignment(stack) == assignment, "assignment unchanged while the %s workload drained" % tag)
    work = work_by_replica(stack, assignment, since)
    evidence(scenario, "markers_by_replica_%d" % n, work)
    check(all(v > 0 for v in work.values()), "every one of the %d replicas completed work" % n, work)
    check_workload(stack, scenario, tag, expected)
    run_audit(stack, scenario, "replicas_%d" % n)
    memory_sample(stack, scenario, "after_drain_%d_replicas" % n)
    return expected


def memory_sample(stack, scenario, label):
    """One `docker stats` sample of every running container: observed use, not a benchmark."""
    names = [c["Name"] for c in stack.ps() if c["State"] == "running"]
    out = run(["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}"] + names).stdout
    usage = {}
    for line in out.splitlines():
        name, mem = line.split("\t")
        usage[name[len(stack.project) + 1:]] = mem
    evidence(scenario, "memory_" + label, usage)


def timed_up(stack, *extra):
    t0 = time.monotonic()
    stack.compose("up", "-d", "--wait", "--wait-timeout", "600", *extra)
    return round(time.monotonic() - t0, 1)



# ---- observability (Stage 3D.0, ADR-0027) ----------------------------------------------------------------------------

OPS_PORT = 9400
SCRAPE_PORT = 9091
PROM_LINE = re.compile(r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{(.*)\})?\s+(\S+)(?:\s+\d+)?$')
FORBIDDEN_LABELS = {"tenant", "tenant_id", "payment", "payment_id", "payment_ref", "invoice", "invoice_id", "invoice_ref",
                    "event", "event_id", "message", "exception_message", "journal", "journal_id", "user"}
# Spring's http_server_requests carries error/exception = a class simple name (bounded by the code). Allowed only while
# every value looks like one; a free-text message would not.
CLASS_NAME_LABELS = {"error": re.compile(r"^[A-Za-z][A-Za-z0-9_$]{0,79}$|^none$"),
                     "exception": re.compile(r"^[A-Za-z][A-Za-z0-9_$]{0,79}$|^none$")}
FORBIDDEN_TEXT = ("demo-a", "demo-b", "INV-", "PAY-", "evt-", "jdbc:", "ledgerflow-runtime-local-only", "password",
                  "payload", "amount_minor")
UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def parse_prom(text):
    out = []
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        m = PROM_LINE.match(line)
        if not m:
            raise Failure("unparseable metrics line: %r" % line[:120])
        labels = dict(re.findall(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"', m.group(2) or ""))
        out.append((m.group(1), labels, float(m.group(3))))
    return out


def metric(samples, name, **labels):
    """Sum of the samples with this name whose labels include the given ones; None if there is none."""
    hits = [v for n, l, v in samples if n == name and all(l.get(k) == v2 for k, v2 in labels.items())]
    return None if not hits else sum(hits)


def inner_http(stack, host, port, path, method="GET"):
    """One HTTP/1.0 request from another container on the backend network (the postgres container has bash)."""
    script = ("exec 3<>/dev/tcp/%s/%d && printf '%s %s HTTP/1.0\\r\\nHost: internal\\r\\n\\r\\n' >&3 && cat <&3"
              % (host, port, method, path))
    p = stack.compose("exec", "-T", "postgres", "bash", "-c", script, check_exit=False, timeout=60)
    if p.returncode != 0 and not p.stdout:
        # PostgreSQL itself is stopped (an outage test): use the gateway container (BusyBox wget; GET only), which is
        # on the same backend network.
        url = "http://%s:%d%s" % (host, port, path)
        got = stack.compose("exec", "-T", "gateway", "sh", "-c",
                            "wget -q -O - --timeout=10 --tries=1 '%s' 2>/dev/null; echo; echo @@; "
                            "wget -S -O /dev/null --timeout=10 --tries=1 '%s' 2>&1 | grep -m1 'HTTP/' ; true" % (url, url),
                            check_exit=False, timeout=60).stdout
        body, _, tail = got.partition("\n@@\n")
        m = re.search(r"HTTP/\d\.\d (\d+)", tail)
        return (int(m.group(1)) if m else None), body
    raw = p.stdout
    head, _, body = re.split(r"(\r?\n)\r?\n", raw, maxsplit=1) if re.search(r"\r?\n\r?\n", raw) else (raw, "", "")
    m = re.match(r"HTTP/\d\.\d (\d+)", head)
    return (int(m.group(1)) if m else None), body


def backend_ip(stack, container):
    nets = stack.inspect(container)["NetworkSettings"]["Networks"]
    return nets[stack.project + "_backend"]["IPAddress"]


def ops_targets(stack):
    """{label: (host, port, path)}: the API through the gateway's internal listener, every worker on its ops port."""
    targets = {"api": ("netns", SCRAPE_PORT, "/actuator/prometheus")}
    for c in stack.ps():
        if c["Service"] in ("outbox-relay", "reconciliation-worker", "recovery-sweeper", "recovery-worker",
                            "kafka-lag-monitor") and c["State"] == "running":
            targets[c["Name"][len(stack.project) + 1:]] = (backend_ip(stack, c["Name"]), OPS_PORT, "/metrics")
    return targets


def by_prefix(targets, prefix):
    return next(v for k, v in targets.items() if k.startswith(prefix))


def scrape_one(stack, target):
    host, port, path = target
    status, body = inner_http(stack, host, port, path)
    if status != 200:
        raise Failure("scrape %s:%d%s -> %s" % (host, port, path, status))
    return parse_prom(body), body


def scrape_all(stack):
    return {label: scrape_one(stack, t) for label, t in ops_targets(stack).items()}


def effects(scraped):
    """Committed financial effects summed over every scraped process (counters reset when a process restarts)."""
    total = {}
    for label, (samples, _) in scraped.items():
        for name, labels, value in samples:
            if name == "ledgerflow_financial_effects_committed_total":
                total[labels["effect"]] = total.get(labels["effect"], 0) + value
    return total


def worker_health(stack, label, kind):
    host, port, _ = by_prefix(ops_targets(stack), label)
    return inner_http(stack, host, port, "/health/" + kind)[0]


def wait_until(fn, what, limit=120, step=3):
    t0 = time.monotonic()
    while True:
        value = fn()
        if value:
            return value
        if time.monotonic() - t0 > limit:
            raise Failure("timed out after %ds waiting for: %s" % (limit, what))
        time.sleep(step)


def check_scrape_surface(stack, scenario):
    """The internal scrape path serves exactly the API's Prometheus endpoint, read-only; the public listener still does
    not; no worker answers anything but its three routes."""
    status, body = inner_http(stack, "netns", SCRAPE_PORT, "/actuator/prometheus")
    check(status == 200 and 'component="api"' in body and "hikaricp_connections" in body
          and "ledgerflow_api_acknowledgements_total" in body, "API metrics served on the internal scrape listener",
          (status, body[:200]))
    for method, path, want in (("GET", "/v1/invoices", 404), ("GET", "/actuator/health", 404),
                               ("GET", "/actuator/env", 404), ("GET", "/", 404), ("POST", "/actuator/prometheus", 403)):
        got = inner_http(stack, "netns", SCRAPE_PORT, path, method)[0]
        check(got == want, "internal scrape listener %s %s -> %d (nothing else is forwarded)" % (method, path, want), got)
    check(stack.http("GET", "/actuator/prometheus")[0] == 404, "public gateway still refuses /actuator/prometheus")
    evidence(scenario, "scrape_surface", "ok")


def check_cardinality(stack, scenario, scraped, label):
    """Bounded series, no identifier-like labels or values, nothing secret or financial in any exposition."""
    report = {}
    for proc, (samples, body) in scraped.items():
        names = {n for n, _, _ in samples}
        labels = {k for _, l, _ in samples for k in l}
        bad = labels & FORBIDDEN_LABELS
        check(not bad, "%s: no identifier-like label names" % proc, bad)
        for label_name, shape in CLASS_NAME_LABELS.items():
            odd = {l[label_name] for _, l, _ in samples if label_name in l and not shape.match(l[label_name])}
            check(not odd, "%s: label %s holds class names only" % (proc, label_name), odd)
        values = {v for _, l, _ in samples for v in l.values()}
        ids = [v for v in values if UUID.search(v)]
        check(not ids, "%s: no UUID-valued label" % proc, ids[:3])
        leaked = [t for t in FORBIDDEN_TEXT if t.lower() in body.lower()]
        check(not leaked, "%s: no tenant, reference, payload or credential text in the exposition" % proc, leaked)
        check(len(samples) < 800, "%s: series count bounded (%d)" % (proc, len(samples)), len(samples))
        uris = {l.get("uri") for n, l, _ in samples if n.startswith("http_server_requests") and l.get("uri")}
        report[proc] = {"series": len(samples), "families": len(names), "label_names": sorted(labels),
                        "uris": sorted(uris)}
    evidence(scenario, "cardinality_" + label, report)


# ---- scenarios -----------------------------------------------------------------------------------------------------

def scenario_sync(keep):
    sc = "sync"
    java_opts = "-XX:MaxRAMPercentage=55 -XX:+ExitOnOutOfMemoryError"
    stack = Stack("sync", [BASE], {"LEDGERFLOW_JAVA_OPTS": java_opts})
    evidence(sc, "project", {"name": stack.project, "http_port": stack.port})
    failed = True
    try:
        evidence(sc, "clean_start_seconds", timed_up(stack))
        code, line = migrate_result(stack)
        check(code == 0 and line, "migrate exited 0 before the API started", line)
        evidence(sc, "migrate_first_start", line)
        states = {c["Service"]: (c["State"], c.get("Health")) for c in stack.ps()}
        evidence(sc, "services", states)
        check(states["api"] == ("running", "healthy") and states["postgres"] == ("running", "healthy"),
              "API and PostgreSQL healthy", states)
        api_env = stack.inspect(stack.containers("api")[0])["Config"]["Env"]
        check(not any(e.startswith("LEDGERFLOW_MIGRATION_PASSWORD=") for e in api_env),
              "API container holds no migration-role password")
        container_architectures(stack, sc)
        check_exposure(stack, sc)
        check_java_options(stack, sc, java_opts)
        check_browser_hardening(stack, sc)
        check_console_serving(stack, sc)
        check_guards(stack, sc)
        check_migration_history(stack, sc)
        status, body = stack.http("GET", "/v1/dashboard/summary", tenant="demo-a")
        check(status == 200, "demo tenant seeded and served", status)
        check_scrape_surface(stack, sc)
        base = scrape_all(stack)
        expected = submit_workload(stack, "s1", 5)
        check_workload(stack, sc, "s1", expected)
        check_effect_deltas(stack, sc, base, scrape_all(stack), expected, "s1")
        check_cardinality(stack, sc, scrape_all(stack), "sync")
        run_audit(stack, sc, "after_workload")
        check_gateway_resilience(stack, sc)
        check_workload(stack, sc, "s1", expected)

        before = durable_state(stack)
        graceful_stop(stack, sc, "stop")
        evidence(sc, "restart_after_stop_seconds", timed_up(stack))
        check(durable_state(stack) == before, "state identical after stop/start", before)
        code, line = migrate_result(stack)
        check(code == 0 and "0 migration(s) applied now" in (line or ""), "migrate re-ran as a no-op", line)

        stack.compose("down", "--timeout", "60")              # containers and networks removed, volume kept
        check(stack.compose("ps", "-a", "-q").stdout.strip() == "", "down removed every container")
        evidence(sc, "restart_after_down_seconds", timed_up(stack))
        after = durable_state(stack)
        evidence(sc, "durable_state", {"before": before, "after_down_up": after})
        check(after == before, "state identical after down/up (same data directory, same rows)")
        check_workload(stack, sc, "s1", expected)
        expected2 = submit_workload(stack, "s2", 3)
        check_workload(stack, sc, "s2", expected2)
        run_audit(stack, sc, "after_restart")
        check_guards(stack, sc)

        # Gate: a migration failure keeps the API from starting. Wrong migrator password on the next start.
        stack.compose("stop", "--timeout", "60")
        bad = dict(stack.env, LEDGERFLOW_MIGRATION_PASSWORD="wrong-" + secrets.token_hex(4))
        p = stack.compose("up", "-d", "--wait", "--wait-timeout", "300", check_exit=False, env=bad)
        code, _ = migrate_result(stack)
        api_state = {c["Service"]: c["State"] for c in stack.ps()}.get("api")
        evidence(sc, "migration_gate", {"up_exit": p.returncode, "migrate_exit": code, "api_state": api_state,
                                         "stderr_tail": p.stderr.strip().splitlines()[-2:]})
        check(p.returncode != 0 and code != 0 and api_state != "running",
              "failed migration: `up` fails and the API is not started", (p.returncode, code, api_state))
        failed = False
    finally:
        finish(stack, keep, failed)


def scenario_distributed(keep):
    sc = "distributed"
    stack = Stack("dist", [BASE, DISTRIBUTED], {"LEDGERFLOW_RECON_REPLICAS": "3"})
    evidence(sc, "project", {"name": stack.project, "http_port": stack.port})
    failed = True
    try:
        evidence(sc, "clean_start_seconds", timed_up(stack))
        code, line = migrate_result(stack)
        check(code == 0, "migrate exited 0", line)
        init = stack.containers("kafka-init")[0]
        check(stack.inspect(init)["State"]["ExitCode"] == 0, "kafka-init exited 0 before relay and workers")
        init_logs = run(["docker", "logs", init]).stdout
        check("topics provisioned and verified" in init_logs, "kafka-init verified both topics against LedgerTopics")
        ids = topic_ids(stack)
        evidence(sc, "topics", ids)
        check(set(ids) == set(TOPICS), "both contract topics exist with 8 partitions", ids)
        env = stack.inspect(stack.containers("api")[0])["Config"]["Env"]
        check("LEDGERFLOW_PROCESSING_MODE=asynchronous" in env and "LEDGERFLOW_NOTIFICATIONS_MODE=outbox" in env,
              "API runs asynchronous with the outbox")
        check(len(stack.containers("reconciliation-worker")) == 3, "LEDGERFLOW_RECON_REPLICAS=3 started 3 workers")
        container_architectures(stack, sc)
        check_exposure(stack, sc)
        check_java_options(stack, sc, "-XX:MaxRAMPercentage=60 -XX:+ExitOnOutOfMemoryError")
        check_guards(stack, sc)

        expected = {}
        expected["d1"] = replica_phase(stack, sc, 3, "d1", 20)
        evidence(sc, "scale_to_1_seconds", timed_up(stack, "--scale", "reconciliation-worker=1"))
        expected["d2"] = replica_phase(stack, sc, 1, "d2", 10)
        evidence(sc, "scale_to_4_seconds", timed_up(stack, "--scale", "reconciliation-worker=4"))
        expected["d3"] = replica_phase(stack, sc, 4, "d3", 20)

        before = durable_state(stack, with_kafka=True)
        graceful_stop(stack, sc, "stop")
        evidence(sc, "restart_after_stop_seconds", timed_up(stack, "--scale", "reconciliation-worker=2"))
        after = durable_state(stack, with_kafka=True)
        evidence(sc, "durable_state", {"before": before, "after": after})
        check(after == before, "database rows and Kafka topic ids identical after restart")
        expected["d4"] = replica_phase(stack, sc, 2, "d4", 10)
        for tag, exp in expected.items():
            check_workload(stack, sc, tag, exp)
        dup = stack.scalar("SELECT count(*) FROM (SELECT consumer_group, event_id FROM consumer_processed_events "
                           "GROUP BY 1, 2 HAVING count(*) > 1) x")
        check(dup == 0, "at most one processed marker per (group, event)", dup)
        run_audit(stack, sc, "after_restart")
        check_guards(stack, sc)
        failed = False
    finally:
        finish(stack, keep, failed)



def check_effect_deltas(stack, scenario, before, after, expected, tag):
    """Metric accuracy on a known synthetic workload: the counters' growth equals the exact SQL counts. Valid only when
    no process restarted in between (a restart resets that process's counters, which is the documented behaviour)."""
    b, a = effects(before), effects(after)
    delta = {k: a.get(k, 0) - b.get(k, 0) for k in ("invoice_issued", "payment_received", "allocation")}
    want = {"invoice_issued": expected["invoices"], "payment_received": expected["payments"],
            "allocation": expected["allocations"]}
    evidence(scenario, "effect_deltas_" + tag, {"metric_delta": delta, "sql_expected": want})
    check(delta == want, "committed-effect counters grew by exactly the SQL counts (%s)" % want, delta)
    api_b, api_a = before["api"][0], after["api"][0]
    acks = {k: (metric(api_a, "ledgerflow_api_acknowledgements_total", kind=kind, outcome=o) or 0)
               - (metric(api_b, "ledgerflow_api_acknowledgements_total", kind=kind, outcome=o) or 0)
            for k, (kind, o) in {"invoice_created": ("invoice", "created"), "payment_created": ("payment_event", "created"),
                                 "payment_replayed": ("payment_event", "replayed")}.items()}
    evidence(scenario, "acknowledgement_deltas_" + tag, acks)
    check(acks["invoice_created"] == expected["invoices"] and acks["payment_created"] == expected["payments"]
          and acks["payment_replayed"] == 2,
          "API acknowledgements counted: new records and the 2 replays/duplicates separately", acks)



def restart_counts(stack):
    return {c["Name"][len(stack.project) + 1:]: stack.inspect(c["Name"])["RestartCount"]
            for c in stack.ps() if c["State"] == "running" and c["Service"] not in ("postgres",)}


def check_no_restart_storm(stack, scenario, before, label, stopped):
    """Every container that was running (except the dependency this test stopped on purpose) is still running with
    the same RestartCount."""
    after = restart_counts(stack)
    before = {k: v for k, v in before.items() if not k.startswith(stopped)}
    evidence(scenario, "restart_counts_" + label, {"before": before, "after": after})
    check(all(after.get(k) == v for k, v in before.items()),
          "no container restarted during the outage (%s): liveness does not depend on dependencies" % label, after)


def scenario_observability(keep):
    """Stage 3D.0 (ADR-0027): the metric contract against a known synthetic workload, idle and unavailable
    dependencies, a restarting worker and multiple replicas, on the distributed stack."""
    sc = "observability"
    stack = Stack("obs", [BASE, DISTRIBUTED], {"LEDGERFLOW_RECON_REPLICAS": "2"})
    evidence(sc, "project", {"name": stack.project, "http_port": stack.port})
    failed = True
    try:
        evidence(sc, "clean_start_seconds", timed_up(stack))
        check_scrape_surface(stack, sc)
        check_exposure(stack, sc)                      # includes: only the namespace holder publishes a host port
        states = {c["Name"][len(stack.project) + 1:]: c.get("Health") for c in stack.ps() if c["State"] == "running"}
        evidence(sc, "container_health", states)
        for name, health in states.items():
            if name.split("-")[0] != "netns":
                check(health == "healthy", "%s healthy (workers: liveness check on the ops port)" % name, health)
        await_members(stack, 2)

        # ---- idle: nothing to do is not unhealthy --------------------------------------------------------------
        wait_until(lambda: stack.scalar(DRAINED) == 0, "nothing pending at start", 60)
        t0 = scrape_all(stack)
        time.sleep(20)
        t1 = scrape_all(stack)
        workers = [k for k in t1 if k != "api"]
        for w in workers:
            check(worker_health(stack, w, "live") == 200 and worker_health(stack, w, "ready") == 200,
                  "%s is live and ready while idle" % w)
        polls = lambda sc_: sum((metric(v[0], "ledgerflow_consumer_polls_total") or 0) for k, v in sc_.items()
                                if k.startswith("reconciliation-worker"))
        check(polls(t1) > polls(t0), "idle consumers keep polling (the loop heartbeat proves progress)",
              (polls(t0), polls(t1)))
        notes = lambda sc_: sum((metric(v[0], "ledgerflow_notifications_total") or 0) for v in sc_.values())
        check(notes(t0) == notes(t1) == 0, "no notification counted while idle", (notes(t0), notes(t1)))
        for w in workers:
            ages = [v for n, l, v in t1[w][0] if n == "ledgerflow_loop_heartbeat_age_seconds"]
            check(ages and max(ages) < 60, "%s: every loop beat recently (max age %.1fs)" % (w, max(ages or [-1])), ages)
        api = t1["api"][0]
        check(metric(api, "ledgerflow_pipeline_observation_up") == 1.0, "API pipeline observation is up")
        check(metric(api, "ledgerflow_outbox_pending_rows") == 0.0 and metric(api, "ledgerflow_outbox_oldest_due_seconds") == 0.0,
              "idle outbox backlog is exactly 0")
        evidence(sc, "idle", {"workers": workers, "polls_before": polls(t0), "polls_after": polls(t1)})

        # ---- a known workload: every counter equals the SQL counts ---------------------------------------------
        base = scrape_all(stack)
        expected = submit_workload(stack, "o1", 4)
        await_drained(stack, sc, "o1")
        check_workload(stack, sc, "o1", expected)
        time.sleep(3)
        after = scrape_all(stack)
        check_effect_deltas(stack, sc, base, after, expected, "o1")
        done = {k: metric(v[0], "ledgerflow_notifications_total", result="completed") for k, v in after.items()
                if k.startswith("reconciliation-worker")}
        sql_markers = stack.scalar("SELECT count(*) FROM consumer_processed_events WHERE consumer_group = '%s'" % GROUP)
        evidence(sc, "notifications_completed", {"by_replica": done, "sql_markers": sql_markers})
        check(sum(done.values()) == sql_markers - 0, "notifications completed (all replicas) == processed markers in SQL",
              (done, sql_markers))
        rounds = sum((metric(v[0], "ledgerflow_outbox_rows_total", result="published") or 0) for k, v in after.items()
                     if k.startswith("outbox-relay"))
        sql_published = stack.scalar("SELECT count(*) FROM outbox WHERE status = 'PUBLISHED'")
        check(rounds == sql_published, "relay published-rows counter == PUBLISHED outbox rows in SQL", (rounds, sql_published))

        # ---- outbox backlog gauge while the relay is stopped ---------------------------------------------------
        stack.compose("stop", "--timeout", "30", "outbox-relay")
        for i in range(6):
            st, b = stack.http("POST", "/v1/invoices", {
                "source": "billing", "external_ref": "INV-o2-%d" % i, "amount_minor": "5000", "currency": "USD",
                "issued_at": "2026-01-05T09:00:00Z"}, "demo-a")
            check_status(st, (201,), "issue invoice while the relay is down", b)
        pending_sql = stack.scalar("SELECT count(*) FROM outbox WHERE status = 'PENDING'")
        check(pending_sql == 6, "6 outbox rows pending in SQL", pending_sql)

        def pending_gauge():
            a = scrape_one(stack, ops_targets(stack)["api"])[0]
            return a if metric(a, "ledgerflow_outbox_pending_rows") == 6.0 else None
        a = wait_until(pending_gauge, "the pending gauge to show the 6 pending rows", 60, 4)
        due = metric(a, "ledgerflow_outbox_oldest_due_seconds")
        check(0 < due < 120, "oldest-due age is positive and plausible (%.1fs; from transaction start time)" % due, due)
        evidence(sc, "backlog", {"sql_pending": pending_sql, "gauge": metric(a, "ledgerflow_outbox_pending_rows"),
                                 "oldest_due_seconds": due})
        stack.compose("start", "outbox-relay")
        wait_until(lambda: stack.scalar("SELECT count(*) FROM outbox WHERE status = 'PENDING'") == 0, "relay drains", 90)
        wait_until(lambda: metric(scrape_one(stack, ops_targets(stack)["api"])[0], "ledgerflow_outbox_pending_rows") == 0.0,
                   "the pending gauge to return to 0", 60, 4)
        await_drained(stack, sc, "o2")

        # ---- consumer lag, exactly, while every reconciliation worker is stopped --------------------------------
        lag_target = lambda: by_prefix(ops_targets(stack), "kafka-lag-monitor")

        def lag_now():
            return {t: metric(scrape_one(stack, lag_target())[0], "ledgerflow_kafka_consumer_offset_distance", topic=t)
                    for t in TOPICS}
        wait_until(lambda: lag_now() == {t: 0.0 for t in TOPICS}, "lag 0 after the drain", 90, 5)
        since = db_now(stack)
        stack.compose("stop", "--timeout", "30", "reconciliation-worker")
        more = submit_workload(stack, "o3", 2)
        wait_until(lambda: stack.scalar("SELECT count(*) FROM outbox WHERE status <> 'PUBLISHED'") == 0, "all published", 90)
        want = {t: float(stack.scalar("SELECT count(*) FROM outbox WHERE status = 'PUBLISHED' AND topic = '%s' "
                                      "AND published_at >= '%s'" % (t, since))) for t in TOPICS}
        check(all(v > 0 for v in want.values()), "both topics received notifications", want)
        got = wait_until(lambda: lag_now() if lag_now() == want else None, "lag == SQL count of published rows", 90, 5)
        evidence(sc, "lag_exact", {"sql": want, "metric": got})
        stack.compose("up", "-d", "--wait", "--wait-timeout", "300", "--scale", "reconciliation-worker=2")
        await_members(stack, 2)
        await_drained(stack, sc, "o3")
        check_workload(stack, sc, "o3", more)
        wait_until(lambda: lag_now() == {t: 0.0 for t in TOPICS}, "lag back to 0 once consumed", 90, 5)

        # ---- Kafka unavailable: not live-fatal, honest, no restarts, the API still accepts ------------------
        before = restart_counts(stack)
        stack.compose("stop", "--timeout", "30", "kafka")
        st, b = stack.http("POST", "/v1/invoices", {
            "source": "billing", "external_ref": "INV-o4-0", "amount_minor": "5000", "currency": "USD",
            "issued_at": "2026-01-05T09:00:00Z"}, "demo-a")
        check_status(st, (201,), "the API still records invoices while Kafka is down", b)

        def kafka_seen_down():
            targets = ops_targets(stack)
            relay = next(k for k in targets if k.startswith("outbox-relay"))
            lag = scrape_one(stack, by_prefix(targets, "kafka-lag-monitor"))[0]
            if metric(lag, "ledgerflow_kafka_lag_observation_up") != 0.0:
                return None
            relay_s = scrape_one(stack, targets[relay])[0]
            return (metric(relay_s, "ledgerflow_dependency_up", dependency="kafka") == 0.0
                    and worker_health(stack, relay, "ready") == 503)
        wait_until(kafka_seen_down, "relay readiness 503 and the lag exporter reporting the outage", 150, 5)
        targets = ops_targets(stack)
        for w in targets:
            if w != "api":
                check(worker_health(stack, w, "live") == 200, "%s stays LIVE during the Kafka outage" % w)
        lag = scrape_one(stack, by_prefix(targets, "kafka-lag-monitor"))[0]
        lagv = metric(lag, "ledgerflow_kafka_consumer_offset_distance", topic=TOPICS[0])
        check(lagv != lagv, "offset distance is NaN (unknown) during the outage, not 0 and not the stale value", lagv)
        check_no_restart_storm(stack, sc, before, "kafka_outage", "kafka-1")
        stack.compose("start", "kafka")
        wait_until(lambda: stack.ps() and all(c.get("Health") in ("healthy", "") for c in stack.ps()
                                              if c["Service"] == "kafka"), "kafka healthy", 120, 5)

        def recovered():
            t = ops_targets(stack)
            relay = next(k for k in t if k.startswith("outbox-relay"))
            return worker_health(stack, relay, "ready") == 200 and metric(
                scrape_one(stack, by_prefix(t, "kafka-lag-monitor"))[0], "ledgerflow_kafka_lag_observation_up") == 1.0
        wait_until(recovered, "relay ready again and lag observation up", 180, 5)
        await_drained(stack, sc, "o4")

        # ---- PostgreSQL unavailable: workers stay live, not ready, no restart storm; the API reports honestly ----
        before = restart_counts(stack)
        stack.compose("stop", "--timeout", "30", "postgres")
        time.sleep(45)

        def pg_seen_down():
            t = ops_targets(stack)
            relay = next(k for k in t if k.startswith("outbox-relay"))
            api_s = scrape_one(stack, t["api"])[0]
            return (worker_health(stack, relay, "ready") == 503
                    and metric(api_s, "ledgerflow_pipeline_observation_up") == 0.0)
        wait_until(pg_seen_down, "relay not ready and the pipeline observation down", 120, 5)
        t = ops_targets(stack)
        for w in t:
            if w != "api":
                check(worker_health(stack, w, "live") == 200, "%s stays LIVE during the PostgreSQL outage" % w)
        api_s = scrape_one(stack, t["api"])[0]
        pend = metric(api_s, "ledgerflow_outbox_pending_rows")
        check(pend != pend, "pending-rows gauge is NaN (unknown) while the database is down", pend)
        check_no_restart_storm(stack, sc, before, "postgres_outage", "postgres-1")
        stack.compose("start", "postgres")
        wait_until(lambda: any(c["Service"] == "postgres" and c.get("Health") == "healthy" for c in stack.ps()),
                   "postgres healthy", 120, 5)

        def pg_back():
            t2 = ops_targets(stack)
            return (all(worker_health(stack, w, "ready") == 200 for w in t2 if w != "api")
                    and metric(scrape_one(stack, t2["api"])[0], "ledgerflow_pipeline_observation_up") == 1.0)
        wait_until(pg_back, "every worker ready again and the pipeline observation up", 240, 5)
        await_drained(stack, sc, "after_pg")

        # ---- a restarted worker: counters reset (documented), then exact again; multiple replicas -----------------
        victim = stack.containers("reconciliation-worker")[0]
        label = victim[len(stack.project) + 1:]
        pre = scrape_all(stack)
        pre_completed = metric(pre[label][0], "ledgerflow_notifications_total", result="completed") if label in pre else None
        run(["docker", "restart", "--timeout", "40", victim])
        wait_until(lambda: stack.inspect(victim)["State"].get("Health", {}).get("Status") == "healthy",
                   "restarted worker healthy", 120, 3)
        await_members(stack, 2)
        time.sleep(5)
        post = scrape_all(stack)
        post_completed = metric(post[label][0], "ledgerflow_notifications_total", result="completed")
        evidence(sc, "worker_restart", {"container": label, "completed_before": pre_completed,
                                        "completed_after_restart": post_completed})
        check(post_completed == 0.0, "a restarted worker's counters start from zero (per-process counters)", post_completed)
        expected = submit_workload(stack, "o5", 3)
        await_drained(stack, sc, "o5")
        time.sleep(3)
        check_workload(stack, sc, "o5", expected)
        check_effect_deltas(stack, sc, post, scrape_all(stack), expected, "o5_after_restart")
        per_replica = {k: metric(v[0], "ledgerflow_notifications_total", result="completed")
                       for k, v in scrape_all(stack).items() if k.startswith("reconciliation-worker")}
        evidence(sc, "per_replica_completed", per_replica)
        check(len(per_replica) == 2 and all(v is not None for v in per_replica.values()),
              "each replica exports its own series", per_replica)

        final = scrape_all(stack)
        check_cardinality(stack, sc, final, "distributed")
        evidence(sc, "metric_names", {proc: sorted({n for n, _, _ in samples if n.startswith("ledgerflow_")})
                                      for proc, (samples, _) in final.items()})
        run_audit(stack, sc, "after_observability")
        check_guards(stack, sc)
        failed = False
    finally:
        finish(stack, keep, failed)


def kafka_topics(stack, *args, check_exit=True):
    return stack.compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092",
                         *args, check_exit=check_exit)


def await_topic_absent(stack, topic, limit=60):
    t0 = time.monotonic()
    while time.monotonic() - t0 < limit:
        if topic not in kafka_topics(stack, "--list").stdout.split():
            time.sleep(3)                                 # let the deletion settle before anything recreates it
            return
        time.sleep(1)
    raise Failure("topic %s still present" % topic)


def refused_start(stack, scenario, label, expect_in_log):
    """`up --wait` must fail, kafka-init must exit 1 naming the difference, and no Kafka consumer or producer runs."""
    p = stack.compose("up", "-d", "--wait", "--wait-timeout", "300", check_exit=False)
    init = stack.containers("kafka-init")[0]
    code = stack.inspect(init)["State"]["ExitCode"]
    logs = run(["docker", "logs", init])
    # The same one-shot container is re-run, so its log holds earlier attempts too: this attempt's line is the last.
    refusal = next((l for l in reversed((logs.stdout + logs.stderr).splitlines())
                    if "topic provisioning refused" in l), None)
    states = {c["Service"]: c["State"] for c in stack.ps() if c["Service"] in ("outbox-relay", "reconciliation-worker")}
    evidence(scenario, label, {"up_exit": p.returncode, "kafka_init_exit": code, "refusal": refusal,
                               "relay_and_worker_states": states})
    check(p.returncode != 0 and code == 1, "%s: `up` fails, kafka-init exits 1" % label, (p.returncode, code))
    check(refusal is not None and expect_in_log in refusal, "%s: refusal names the difference" % label, refusal)
    check(states and all(v != "running" for v in states.values()),
          "%s: relay and reconciliation workers were not started" % label, states)


def scenario_gates(keep):
    """Kafka provisioning refuses an existing topic that differs from the contract, and starts once it is fixed."""
    sc = "gates"
    stack = Stack("gates", [BASE, DISTRIBUTED], {"LEDGERFLOW_RECON_REPLICAS": "1"})
    evidence(sc, "project", {"name": stack.project, "http_port": stack.port})
    failed = True
    try:
        stack.compose("up", "-d", "--wait", "--wait-timeout", "300", "kafka")
        kafka_topics(stack, "--create", "--topic", "ledger.invoice.v1", "--partitions", "4",
                     "--replication-factor", "1")
        refused_start(stack, sc, "wrong_partition_count", "ledger.invoice.v1 has 4 partitions, contract says 8")
        described = kafka_topics(stack, "--describe", "--topic", "ledger.invoice.v1").stdout
        check("PartitionCount: 4" in described, "the wrong topic was left unchanged (4 partitions)")

        kafka_topics(stack, "--delete", "--topic", "ledger.invoice.v1")
        await_topic_absent(stack, "ledger.invoice.v1")
        # Every contract setting (LedgerTopics.config(); a drift there makes this check fail loudly) except one.
        contract = {"cleanup.policy": "delete", "retention.ms": "604800000", "retention.bytes": "67108864",
                    "segment.bytes": "16777216", "max.message.bytes": "4096", "min.insync.replicas": "1"}
        configs = [x for k, v in dict(contract, **{"retention.ms": "1000"}).items() for x in ("--config", k + "=" + v)]
        kafka_topics(stack, "--create", "--topic", "ledger.payment.v1", "--partitions", "8",
                     "--replication-factor", "1", *configs)
        refused_start(stack, sc, "wrong_topic_setting", "ledger.payment.v1 retention.ms=1000, contract says")

        kafka_topics(stack, "--delete", "--topic", "ledger.payment.v1")
        await_topic_absent(stack, "ledger.payment.v1")
        evidence(sc, "start_after_fix_seconds", timed_up(stack))
        init = stack.containers("kafka-init")[0]
        check(stack.inspect(init)["State"]["ExitCode"] == 0, "after the fix, kafka-init exits 0")
        ids = topic_ids(stack)
        check(set(ids) == set(TOPICS), "both topics now exist with 8 partitions", ids)
        states = {c["Service"]: c["State"] for c in stack.ps()}
        check(states.get("outbox-relay") == "running" and states.get("reconciliation-worker") == "running",
              "relay and worker running", states)
        failed = False
    finally:
        finish(stack, keep, failed)


def all_test_resources():
    found = {}
    for kind, cmd, fmt in (("containers", ["docker", "ps", "-a"], "{{.Names}}"),
                           ("networks", ["docker", "network", "ls"], "{{.Name}}"),
                           ("volumes", ["docker", "volume", "ls"], "{{.Name}}")):
        found[kind] = sorted(n for n in run(cmd + ["--format", fmt]).stdout.split() if n.startswith(PROJECT_PREFIX))
    return found


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", nargs="?", default="all", choices=("sync", "distributed", "observability", "gates", "all"))
    ap.add_argument("--keep", action="store_true", help="leave the test project running for inspection")
    ap.add_argument("--out", default=str(DEPLOY / "test" / "out" / ("stacktest-%d.json" % int(time.time()))))
    a = ap.parse_args()
    REPORT["started"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    REPORT["docker"] = run(["docker", "version", "--format", "{{.Server.Version}} {{.Server.Os}}/{{.Server.Arch}}"]
                           ).stdout.strip()
    REPORT["compose"] = run(["docker", "compose", "version", "--short"]).stdout.strip()
    REPORT["images"] = {i: run(["docker", "image", "inspect", i, "--format", "{{.Id}} {{.Architecture}}"]
                               ).stdout.strip() for i in ("ledgerflow-app:0.1.0-local", "ledgerflow-postgres:18.7-local",
                                                          "ledgerflow-gateway:1.30.9-local")}
    REPORT["live_database_before"] = live_database_fingerprint()
    failed = []
    before = all_test_resources()
    if any(before.values()):
        print("refusing to start: leftover test resources from an earlier run: %s" % before, flush=True)
        sys.exit(2)
    print("== preflight", flush=True)
    try:
        env_isolation_selftest()
        REPORT["scenarios"].setdefault("preflight", {})["result"] = "PASS"
    except Exception as e:
        REPORT["scenarios"].setdefault("preflight", {})["result"] = "FAIL: %s" % e
        print("  FAIL %s" % e, flush=True)
        failed.append("preflight")
    for name, fn in (("sync", scenario_sync), ("distributed", scenario_distributed),
                     ("observability", scenario_observability), ("gates", scenario_gates)):
        if a.scenario in (name, "all"):
            print("== scenario %s" % name, flush=True)
            try:
                fn(a.keep)
                REPORT["scenarios"].setdefault(name, {})["result"] = "PASS"
            except Exception as e:  # report and continue with the next scenario
                REPORT["scenarios"].setdefault(name, {})["result"] = "FAIL: %s" % e
                print("  FAIL %s" % e, flush=True)
                failed.append(name)
    REPORT["live_database_after"] = live_database_fingerprint()
    REPORT["live_database_untouched"] = REPORT["live_database_before"] == REPORT["live_database_after"]
    REPORT["leftover_test_resources"] = {} if a.keep else all_test_resources()
    leftover = any(REPORT["leftover_test_resources"].values())
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(REPORT, indent=2, sort_keys=True, default=str))
    print("[3A evidence] live_database_untouched = %s" % REPORT["live_database_untouched"])
    print("[3A evidence] leftover_test_resources = %s" % REPORT["leftover_test_resources"])
    print("[3A evidence] failed = %s" % failed)
    print("report: %s" % a.out)
    sys.exit(1 if failed or leftover or not REPORT["live_database_untouched"] else 0)


if __name__ == "__main__":
    main()
