"""Replay a generated dataset against a LedgerFlow API and compare every response with the ground truth.

Safety: replay writes real rows through the REST API into whatever database that API is attached
to. It therefore refuses to do anything unless it is told, explicitly, to execute, and that the
target is a disposable database; and it only talks to a loopback address. It cannot create tenants
(the API has no such endpoint), so it can only write into tenants that already exist.
"""

import hashlib
import http.client
import json
import queue
import threading
import time
from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit

from . import FORMAT_VERSION, GENERATOR_NAME
from .config import TENANT_RE, ConfigError, Workload
from .generate import EVENTS_FILE, EXPECTED_FILE, MANIFEST_FILE, TRUTH_FILE

LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1")
TENANT_HEADER = "X-LedgerFlow-Tenant"
EXAMPLE_LIMIT = 20
REQUIRED_FILES = (EVENTS_FILE, EXPECTED_FILE, TRUTH_FILE)
OPS = ("invoice", "payment-event")

OK, EXPECTED_CONFLICT, MISMATCH, FAILURE = "ok", "expected_conflict", "mismatch", "unexpected_failure"


class Refused(Exception):
    """A safety rule stopped the command; nothing was sent."""


def parse_target(base_url):
    parts = urlsplit(base_url)
    if parts.scheme != "http" or not parts.hostname:
        raise Refused("base URL must be http://<loopback host>[:port] (got %r)" % base_url)
    if parts.hostname not in LOOPBACK_HOSTS:
        raise Refused("replay is restricted to the local demonstration environment: host %r is not one of %s"
                      % (parts.hostname, ", ".join(LOOPBACK_HOSTS)))
    if parts.path not in ("", "/") or parts.query or parts.username:
        raise Refused("base URL must be only scheme, host and port")
    return parts.hostname, parts.port or 80


def load_manifest(dataset):
    path = Path(dataset) / MANIFEST_FILE
    if not path.is_file():
        raise Refused("%s not found: not a complete LedgerSim dataset" % path)
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except ValueError as e:
        raise Refused("%s is not valid JSON: %s" % (path, e))


def _require(ok, message):
    if not ok:
        raise Refused("invalid dataset: " + message)


def validate_manifest(manifest):
    """Structural checks of the manifest itself. Its file checksums protect the other files, not the manifest,
    so everything replay will use from it (tenant ids sent as headers, counts, file names) is validated here."""
    _require(isinstance(manifest, dict), "manifest is not an object")
    _require(manifest.get("format_version") == FORMAT_VERSION, "unsupported format_version")
    gen = manifest.get("generator")
    _require(isinstance(gen, dict) and gen.get("name") == GENERATOR_NAME and isinstance(gen.get("version"), str),
             "not a LedgerSim manifest")
    files = manifest.get("files")
    _require(isinstance(files, dict) and set(files) == set(REQUIRED_FILES),
             "manifest must list exactly %s (found %s)" % (", ".join(REQUIRED_FILES),
                                                              ", ".join(sorted(files)) if isinstance(files, dict) else files))
    for name, info in files.items():
        _require(isinstance(info, dict) and isinstance(info.get("sha256"), str) and len(info["sha256"]) == 64
                 and isinstance(info.get("bytes"), int) and isinstance(info.get("lines"), int)
                 and info["bytes"] >= 0 and info["lines"] >= 0, "manifest entry for %s is incomplete" % name)
    counts = manifest.get("counts")
    _require(isinstance(counts, dict) and isinstance(counts.get("events"), int) and counts["events"] >= 1,
             "manifest has no event count")
    _require(files[EVENTS_FILE]["lines"] == counts["events"] == files[EXPECTED_FILE]["lines"],
             "event count (%s), events.jsonl lines (%s) and expected.jsonl lines (%s) must be equal"
             % (counts["events"], files[EVENTS_FILE]["lines"], files[EXPECTED_FILE]["lines"]))
    tenants = manifest.get("tenants")
    _require(isinstance(tenants, list) and tenants and len(set(tenants)) == len(tenants)
             and all(isinstance(t, str) and TENANT_RE.match(t) for t in tenants),
             "tenants must be a non-empty list of distinct, valid tenant ids")
    try:
        workload = Workload.from_dict(manifest["workload"])
    except (KeyError, TypeError, ValueError, ConfigError) as e:
        raise Refused("invalid dataset: manifest workload is not valid (%s)" % e)
    _require(workload.sha256() == manifest.get("workload_sha256"), "workload does not match workload_sha256")
    _require(workload.events == counts["events"] and workload.tenant_ids() == tenants and workload.seed == manifest.get("seed"),
             "workload, seed, tenants and counts disagree")
    return manifest


def check_dataset(dataset):
    """The integrity gate for every command that reads a dataset (replay and verify).

    Validates the manifest, requires the complete file set (events, expectations, truth), re-hashes each file
    (checksum, size, line count) in a streaming pass, requires events and expectations to align line for line,
    and requires the truth to cover every tenant of the manifest. Raises Refused on anything less."""
    dataset = Path(dataset)
    manifest = validate_manifest(load_manifest(dataset))
    for name in REQUIRED_FILES:
        info = manifest["files"][name]
        path = dataset / name
        _require(path.is_file(), "%s is missing" % name)
        h, size, lines = hashlib.sha256(), 0, 0
        with open(path, "rb") as f:
            while True:
                chunk = f.read(1 << 20)
                if not chunk:
                    break
                h.update(chunk)
                size += len(chunk)
                lines += chunk.count(b"\n")
        if h.hexdigest() != info["sha256"] or size != info["bytes"] or lines != info["lines"]:
            raise Refused("%s does not match the manifest (checksum, size or line count)" % name)
    for name in (EVENTS_FILE, EXPECTED_FILE):         # delivery n must be line n, in both files
        with open(dataset / name, "rb") as f:
            for n, line in enumerate(f, start=1):
                if not line.startswith(b'{"seq":%d,' % n):
                    raise Refused("invalid dataset: %s line %d does not carry seq %d" % (name, n, n))
    try:
        truth = json.loads((dataset / TRUTH_FILE).read_text(encoding="utf-8"))
    except ValueError as e:
        raise Refused("invalid dataset: truth.json is not valid JSON (%s)" % e)
    missing = [t for t in manifest["tenants"] if t not in truth.get("tenants", {})
               or t not in truth.get("invariants", {}).get("tenants", {})]
    _require(not missing, "truth.json has no ground truth for tenant(s) %s (a dataset from an older generator?)"
             % ", ".join(missing[:5]))
    return manifest


class Client:
    """One keep-alive HTTP connection. Idempotent API calls are retried on transport errors and 503."""

    def __init__(self, host, port, timeout=60.0, retries=3):
        self.host, self.port, self.timeout, self.retries = host, port, timeout, retries
        self.retried = 0
        self._conn = None

    def _connection(self):
        if self._conn is None:
            self._conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        return self._conn

    def close(self):
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def call(self, method, path, tenant, body=None):
        headers = {TENANT_HEADER: tenant, "Accept": "application/json, application/problem+json"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        for attempt in range(self.retries + 1):
            try:
                conn = self._connection()
                conn.request(method, path, body=body, headers=headers)
                resp = conn.getresponse()
                data = resp.read()
                if resp.status == 503 and attempt < self.retries:
                    self.retried += 1
                    time.sleep(0.2 * (attempt + 1))
                    continue
                try:
                    doc = json.loads(data) if data else None
                except ValueError:
                    doc = None
                return resp.status, doc
            except (OSError, http.client.HTTPException) as e:
                self.close()
                if attempt == self.retries:
                    return 0, {"transport_error": type(e).__name__}
                self.retried += 1
                time.sleep(0.2 * (attempt + 1))
        raise AssertionError("unreachable")


def classify(expected, status, doc):
    """Compare one response with its expectation: (class, reason)."""
    if status == 0 or status >= 500:
        return FAILURE, "HTTP %s" % (status or "transport error")
    want = expected["status"]
    if status not in (200, 201, 202, 409):
        return FAILURE, "unexpected HTTP %d" % status
    if doc is None:
        return FAILURE, "HTTP %d without a JSON body" % status
    if status != want:
        return MISMATCH, "expected HTTP %d, got %d (%s)" % (want, status, doc.get("code") or doc.get("outcome"))
    if status == 409:
        if doc.get("code") != expected["code"]:
            return MISMATCH, "expected %s, got %s" % (expected["code"], doc.get("code"))
        got = (doc.get("ingestion") or {}).get("outcome")
        if "outcome" in expected and got != expected["outcome"]:
            return MISMATCH, "expected ingestion outcome %s, got %s" % (expected["outcome"], got)
        return EXPECTED_CONFLICT, None
    if "reconciliation" not in expected:  # an invoice
        if doc.get("outcome") != expected["outcome"]:
            return MISMATCH, "expected %s, got %s" % (expected["outcome"], doc.get("outcome"))
        wake = doc.get("wake_up") or {}
        if wake.get("status") not in (None, "COMPLETED"):
            return FAILURE, "wake_up %s" % wake.get("status")
        return OK, None
    ing, rec = doc.get("ingestion") or {}, doc.get("reconciliation") or {}
    if rec.get("status") == "FAILED":
        return FAILURE, "reconciliation FAILED (%s) after durable acceptance" % rec.get("failure_kind")
    for key, got in (("outcome", ing.get("outcome")), ("replayed", ing.get("replayed")),
                     ("effect", ing.get("financial_effect")), ("reconciliation", rec.get("outcome"))):
        if got != expected[key]:
            return MISMATCH, "%s: expected %s, got %s" % (key, expected[key], got)
    for key, got in (("applied_minor", rec.get("applied_minor")), ("residual_minor", rec.get("residual_minor"))):
        if key in expected and got != expected[key]:
            return MISMATCH, "%s: expected %s, got %s" % (key, expected[key], got)
    return OK, None


class Stats:
    def __init__(self):
        self.sent = 0
        self.classes = Counter()
        self.http_status = Counter()
        self.by_op = {}
        self.by_injected = {}
        self.retried = 0
        self.mismatches = []
        self.failures = []

    def record(self, ev, exp, status, doc):
        cls, reason = classify(exp, status, doc)
        self.sent += 1
        self.classes[cls] += 1
        self.http_status[str(status)] += 1
        self.by_op.setdefault(ev["op"], Counter())[cls] += 1
        self.by_injected.setdefault(ev["injected"] or "none", Counter())[cls] += 1
        if cls == MISMATCH and len(self.mismatches) < EXAMPLE_LIMIT:
            self.mismatches.append({"seq": ev["seq"], "tenant": ev["tenant"], "reason": reason})
        elif cls == FAILURE and len(self.failures) < EXAMPLE_LIMIT:
            self.failures.append({"seq": ev["seq"], "tenant": ev["tenant"], "reason": reason})
        return cls

    def merge(self, other):
        self.sent += other.sent
        self.classes.update(other.classes)
        self.http_status.update(other.http_status)
        for src, dst in ((other.by_op, self.by_op), (other.by_injected, self.by_injected)):
            for k, c in src.items():
                dst.setdefault(k, Counter()).update(c)
        self.retried += other.retried
        self.mismatches = (self.mismatches + other.mismatches)[:EXAMPLE_LIMIT]
        self.failures = (self.failures + other.failures)[:EXAMPLE_LIMIT]

    def problems(self):
        return self.classes[MISMATCH] + self.classes[FAILURE]

    def report(self):
        return {
            "sent": self.sent,
            "classes": {k: self.classes.get(k, 0) for k in (OK, EXPECTED_CONFLICT, MISMATCH, FAILURE)},
            "http_status": dict(sorted(self.http_status.items())),
            "by_operation": {k: dict(v) for k, v in sorted(self.by_op.items())},
            "by_injected_anomaly": {k: dict(v) for k, v in sorted(self.by_injected.items())},
            "transport_retries": self.retried,
            "mismatch_examples": self.mismatches,
            "failure_examples": self.failures,
        }


def _path(ev):
    return "/v1/invoices" if ev["op"] == "invoice" else "/v1/payment-events"


def _pairs(dataset, tenants, expected_events):
    """Events and their expectations, read incrementally and in lockstep, strictly aligned.

    Raises Refused on any gap, misalignment, unknown tenant or operation, and when either file has
    more or fewer lines than the manifest says, so a truncated dataset can never look complete."""
    n = 0
    tenants = set(tenants)
    with open(Path(dataset) / EVENTS_FILE, "r", encoding="utf-8") as ef, \
            open(Path(dataset) / EXPECTED_FILE, "r", encoding="utf-8") as xf:
        for eline in ef:
            xline = xf.readline()
            n += 1
            if not xline:
                raise Refused("expected.jsonl ends before events.jsonl (after %d lines)" % (n - 1))
            ev, exp = json.loads(eline), json.loads(xline)
            if ev["seq"] != n or exp["seq"] != n:
                raise Refused("events.jsonl and expected.jsonl are misaligned or have a gap at line %d" % n)
            if ev["tenant"] not in tenants or ev["op"] not in OPS:
                raise Refused("line %d names an unknown tenant or operation" % n)
            yield ev, exp
        if xf.readline():
            raise Refused("expected.jsonl has more lines than events.jsonl")
    if n != expected_events:
        raise Refused("events.jsonl has %d lines, the manifest says %d" % (n, expected_events))


def dashboard(client, tenant):
    return client.call("GET", "/v1/dashboard/summary", tenant)


def ensure_clean_tenants(client, tenants):
    """Refuse to replay into tenants that already hold data: ground truth assumes empty tenants."""
    dirty = []
    for t in tenants:
        status, doc = dashboard(client, t)
        if status == 400 and doc and doc.get("code") == "UNKNOWN_TENANT":
            raise Refused("tenant %s does not exist; create the dataset's tenants first (see 'tenants' command)" % t)
        if status != 200:
            raise Refused("cannot read tenant %s dashboard: HTTP %s" % (t, status))
        if doc["invoices"]["count"] or doc["payments"]["count"] or doc["payment_events"]["stored"]:
            dirty.append(t)
    if dirty:
        raise Refused("tenants are not empty: %s (use fresh tenants, or --allow-nonempty-tenants and expect "
                      "verification to differ)" % ", ".join(dirty[:5]))


def run_replay(dataset, host, port, mode="sequential", workers=1, max_problems=50, progress=0, timeout=60.0):
    # The CLI has already run check_dataset (full re-hash). Here the manifest is validated structurally and
    # _pairs enforces line-by-line alignment and the exact event count, so a short or misaligned stream raises.
    manifest = validate_manifest(load_manifest(dataset))
    total = manifest["counts"]["events"]
    abort = threading.Event()
    started = time.monotonic()
    stats = Stats()
    if mode == "sequential":
        client = Client(host, port, timeout)
        try:
            for ev, exp in _pairs(dataset, manifest['tenants'], total):
                status, doc = client.call("POST", _path(ev), ev["tenant"], json.dumps(ev["body"]).encode("utf-8"))
                stats.record(ev, exp, status, doc)
                if progress and stats.sent % progress == 0:
                    print("  replayed %d / %d" % (stats.sent, total), flush=True)
                if stats.problems() > max_problems:
                    abort.set()
                    break
        finally:
            stats.retried += client.retried
            client.close()
    elif mode == "keyed":
        queues = [queue.Queue(maxsize=512) for _ in range(workers)]
        per_worker = [Stats() for _ in range(workers)]
        problems = [0]
        lock = threading.Lock()
        errors = []

        def work(i):
            client = Client(host, port, timeout)
            try:
                while True:
                    item = queues[i].get()
                    if item is None:
                        return
                    ev, exp = item
                    if abort.is_set():
                        continue  # drain
                    status, doc = client.call("POST", _path(ev), ev["tenant"], json.dumps(ev["body"]).encode("utf-8"))
                    if per_worker[i].record(ev, exp, status, doc) in (MISMATCH, FAILURE):
                        with lock:
                            problems[0] += 1
                            if problems[0] > max_problems:
                                abort.set()
            except BaseException as e:  # a crashed worker must not hang the reader
                errors.append(e)
                abort.set()
                while queues[i].get() is not None:
                    pass
            finally:
                per_worker[i].retried += client.retried
                client.close()

        threads = [threading.Thread(target=work, args=(i,), daemon=True) for i in range(workers)]
        for t in threads:
            t.start()
        sent = 0
        try:
            for ev, exp in _pairs(dataset, manifest['tenants'], total):
                if abort.is_set():
                    break
                queues[ev["scenario"] % workers].put((ev, exp))
                sent += 1
                if progress and sent % progress == 0:
                    print("  queued %d / %d" % (sent, total), flush=True)
        finally:
            for q in queues:
                q.put(None)
            for t in threads:
                t.join()
        for s in per_worker:
            stats.merge(s)
        if errors:
            raise errors[0]
    else:
        raise Refused("unknown mode " + mode)
    elapsed = time.monotonic() - started
    report = stats.report()
    report.update({
        "mode": mode,
        "workers": workers if mode == "keyed" else 1,
        "events_in_dataset": total,
        "aborted_after_too_many_problems": abort.is_set(),
        # True only when every delivery of the manifest was processed (and none aborted the run).
        "complete": stats.sent == total and not abort.is_set(),
        "elapsed_seconds": round(elapsed, 3),
        "note": "elapsed_seconds is wall-clock time of this replay on this machine, including this client; it "
                "is not a benchmark and says nothing about dataset size or system capacity",
    })
    return report


# ---- verification against the ground truth --------------------------------------------------------

def view(doc):
    """A dashboard response in the shape of truth.json's per-tenant 'dashboard'."""
    usd_i = doc["invoices"]["totals"].get("USD", {})
    usd_p = doc["payments"]["totals"].get("USD", {})
    usd_a = doc["allocations"]["totals"].get("USD", {})
    return {
        "invoices": {"count": doc["invoices"]["count"], "by_status": doc["invoices"]["by_status"],
                     "amount_minor": usd_i.get("amount_minor", "0"), "allocated_minor": usd_i.get("allocated_minor", "0"),
                     "outstanding_minor": usd_i.get("outstanding_minor", "0")},
        "payments": {"count": doc["payments"]["count"], "by_reconciliation_state": doc["payments"]["by_reconciliation_state"],
                     "received_minor": usd_p.get("received_minor", "0"), "applied_minor": usd_p.get("applied_minor", "0"),
                     "unapplied_minor": usd_p.get("unapplied_minor", "0")},
        "allocations": {"count": doc["allocations"]["count"], "amount_minor": usd_a.get("amount_minor", "0")},
        "payment_events": {"stored": doc["payment_events"]["stored"], "by_status": doc["payment_events"]["by_status"],
                           "rejected_event_id_reuses": doc["payment_events"]["rejected_event_id_reuses"]},
        "review_items": {"open": doc["review_items"]["open"], "open_by_reason": doc["review_items"]["open_by_reason"]},
    }


def diff(expected, actual, path=""):
    out = []
    if isinstance(expected, dict):
        for k in sorted(set(expected) | set(actual)):
            e, a = expected.get(k, 0), actual.get(k, 0)
            out.extend(diff(e, a, path + "." + k if path else k))
    elif expected != actual:
        out.append({"field": path, "expected": expected, "actual": actual})
    return out


def invariant_view(doc):
    v = view(doc)
    return {"invoices": v["invoices"]["count"], "invoiced": v["invoices"]["amount_minor"],
            "payments": v["payments"]["count"], "received": v["payments"]["received_minor"],
            "allocated": v["allocations"]["amount_minor"], "unapplied": v["payments"]["unapplied_minor"],
            "conservation": [v["invoices"]["allocated_minor"], v["payments"]["applied_minor"],
                             v["allocations"]["amount_minor"]]}


def verify(dataset, host, port, check="full", timeout=60.0):
    """Compare every tenant's dashboard with truth.json. 'full' = sequential expectation (every figure);
    'invariants' = only the order-independent quantities and conservation."""
    manifest = check_dataset(dataset)
    truth = json.loads((Path(dataset) / TRUTH_FILE).read_text(encoding="utf-8"))
    client = Client(host, port, timeout)
    problems = []
    try:
        for tenant in manifest["tenants"]:     # every tenant, including those with no activity at all
            block = truth["tenants"][tenant]
            status, doc = dashboard(client, tenant)
            if status != 200:
                problems.append({"tenant": tenant, "field": "dashboard", "expected": 200, "actual": status})
                continue
            if check == "full":
                found = diff(block["dashboard"], view(doc))
            else:
                inv = truth["invariants"]["tenants"][tenant]
                got = invariant_view(doc)
                want = {k: inv[k] for k in ("invoices", "invoiced", "payments", "received", "allocated", "unapplied")}
                found = diff(want, {k: got[k] for k in want})
                if len(set(got["conservation"])) != 1:
                    found.append({"field": "conservation", "expected": "equal", "actual": got["conservation"]})
            problems.extend(dict(d, tenant=tenant) for d in found)
    finally:
        client.close()
    return {"check": check, "tenants_checked": len(manifest["tenants"]), "differences": len(problems),
            "examples": problems[:EXAMPLE_LIMIT]}
