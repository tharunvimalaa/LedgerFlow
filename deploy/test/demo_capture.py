"""Capture the demo's screenshots and API snapshots from a real, disposable run (Stage 3E.4). Standard library + Node.

    python3 -I deploy/test/demo_capture.py [--out-dir docs]

Starts an isolated distributed stack WITH the monitoring overlays (`ledgerflow-st-*`, verified cleanup), seeds the demo
dataset through the real API, then:
  1. photographs the operations console at desktop and mobile widths and the three Grafana dashboards;
  2. saves the API's own JSON responses (dashboard, exceptions, timelines, a journal, processing status) under
     docs/demo-site/data/ (pictures: deploy/test/out/screenshots, git-ignored): the static demonstration is built from exactly these files, so every number it shows is a
     number the running application returned;
  3. stops the reconciliation workers AND the sweeper, delivers demo-b's late payments, photographs the visible backlog,
     restarts, waits for the drain and photographs the recovered state.

The Node script uses the Playwright of frontend/node_modules (a development dependency that already exists); nothing is
added to the product or to the portable demo. Chromium: frontend/.playwright-browsers.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import monitortest as mt  # noqa: E402
import stacktest as st  # noqa: E402
import demotest as dt  # noqa: E402

ROOT = st.ROOT
FRONTEND = ROOT / "frontend"
TENANTS = ("demo-a", "demo-b")


def node(options):
    env = {k: v for k, v in os.environ.items() if k in ("PATH", "HOME", "TMPDIR")}
    env["PLAYWRIGHT_BROWSERS_PATH"] = str(FRONTEND / ".playwright-browsers")
    p = subprocess.run(["node", str(HERE / "demo_capture.cjs"), json.dumps(dict(options, frontend=str(FRONTEND)))],
                       env=env, capture_output=True, text=True, timeout=600)
    if p.returncode != 0:
        raise st.Failure("capture failed (%s): %s" % (options.get("phase"), (p.stderr or p.stdout)[-1500:]))


def get(stack, path, tenant):
    status, doc = stack.http("GET", path, None, tenant)
    if status != 200:
        raise st.Failure("GET %s as %s -> %s %s" % (path, tenant, status, str(doc)[:200]))
    return doc


def save(directory, name, doc):
    (directory / name).write_text(json.dumps(doc, indent=1, sort_keys=True) + "\n", encoding="utf-8")


def pick_refs(stack):
    """An instalment-paid invoice for the invoice timeline and, for the payment timeline, a payment that arrived before
    its invoice (chosen from the dataset's delivery order, then looked up through the API)."""
    events = dt.events()
    invoice_seq = {}
    for e in events:
        if e["op"] == "invoice":
            invoice_seq.setdefault((e["tenant"], e["body"]["source"], e["body"]["external_ref"]), e["seq"])
    early = None
    for e in events:
        b = e["body"]
        if e["op"] == "payment-event" and e["tenant"] == "demo-a" and b.get("invoice_ref") and b.get("invoice_source"):
            seq = invoice_seq.get(("demo-a", b["invoice_source"], b["invoice_ref"]))
            if seq and seq > e["seq"] and (early is None or b["amount_minor"] > early["body"]["amount_minor"]):
                early = e
    best = None
    for item in get(stack, "/v1/invoices?limit=200&status=PAID", "demo-a")["items"]:
        n = len(get(stack, "/v1/invoices/%s/timeline" % item["id"], "demo-a")["entries"])
        if best is None or n > best[0]:
            best = (n, item)
    ref = early["body"]["payment_ref"]
    pay = get(stack, "/v1/payments?payment_ref=%s" % ref, "demo-a")["items"][0]
    return {"invoice_id": best[1]["id"], "invoice_ref": best[1]["external_ref"], "early_payment_id": pay["id"],
            "early_payment_ref": ref}


def snapshots(stack, directory, refs, label):
    d = directory / label
    d.mkdir(parents=True, exist_ok=True)
    for t in TENANTS:
        save(d, "dashboard-%s.json" % t, get(stack, "/v1/dashboard/summary", t))
        save(d, "processing-status-%s.json" % t, get(stack, "/v1/processing/status", t))
    return d


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", default=str(ROOT / "docs"))
    a = ap.parse_args()
    out = Path(a.out_dir)
    # All captured pictures go to the git-ignored scratch folder; docs/demo-site/build.py copies the curated few into docs/demo-site/img.
    shots, data = ROOT / "deploy" / "test" / "out" / "screenshots", out / "demo-site" / "data"
    for d in (shots, data):
        d.mkdir(parents=True, exist_ok=True)
    for old in shots.glob("*.jpg"):
        old.unlink()
    before = st.all_test_resources()
    if any(before.values()):
        sys.exit("refusing to start: leftover test resources: %s" % before)
    fingerprint = st.live_database_fingerprint()
    files = [st.BASE, st.DISTRIBUTED, mt.MONITORING, mt.MONITORING_D, dt.DEMO]
    stack, grafana = mt.mon_stack("democapture", files, replicas=2)
    failed = True
    try:
        st.timed_up(stack)
        mt.await_targets(grafana, {"prometheus": 1, "api": 1, "outbox-relay": 1, "reconciliation-worker": 2,
                                   "recovery-sweeper": 1, "recovery-worker": 1, "kafka-lag-monitor": 1})
        st.await_members(stack, 2)
        dt.seeder(stack, "seed")
        st.await_drained(stack, "capture", "seeded")
        print("seeded; letting Prometheus scrape the seeded state for a minute", flush=True)
        time.sleep(60)
        refs = pick_refs(stack)
        print("refs: %s" % refs, flush=True)
        base = "http://127.0.0.1:%d" % stack.port
        graf = "http://127.0.0.1:%d" % grafana.port
        node({"phase": "console", "base": base, "out": str(shots), "refs": refs})
        node({"phase": "grafana", "base": base, "grafana": graf, "out": str(shots), "tag": "healthy", "sizes": ["desktop", "mobile"]})

        # ---- the API's own responses, for the static demonstration ----
        h = snapshots(stack, data, refs, "healthy")
        for t in TENANTS:
            save(h, "exceptions-%s.json" % t, get(stack, "/v1/exceptions?limit=200", t))
            save(h, "invoices-%s.json" % t, get(stack, "/v1/invoices?limit=200", t))
            save(h, "payments-%s.json" % t, get(stack, "/v1/payments?limit=200", t))
        save(h, "invoice-timeline.json", get(stack, "/v1/invoices/%s/timeline" % refs["invoice_id"], "demo-a"))
        tl = get(stack, "/v1/payments/%s/timeline" % refs["early_payment_id"], "demo-a")
        save(h, "payment-timeline.json", tl)
        journal = next(e["journal_id"] for e in tl["entries"] if e.get("journal_id"))
        save(h, "journal.json", get(stack, "/v1/journals/%s" % journal, "demo-a"))
        save(h, "refs.json", refs)

        # ---- failure: workers AND sweeper down, late payments for demo-b ----
        stack.compose("stop", "--timeout", "0", "reconciliation-worker", "recovery-sweeper")
        dt.seeder(stack, "recovery-batch", "--tenant", "demo-b", "--no-wait")
        dist = st.wait_until(lambda: (grafana.value("sum(ledgerflow_kafka_consumer_offset_distance)") or 0) >= 2 or None,
                             "Kafka offset distance shows the backlog", 120, 5)
        time.sleep(35)                      # let the dashboards' 15 s refresh and the lag exporter catch up
        f = data / "failed"
        f.mkdir(exist_ok=True)
        for t in TENANTS:
            save(f, "dashboard-%s.json" % t, get(stack, "/v1/dashboard/summary", t))
        save(f, "processing-status-demo-b.json", get(stack, "/v1/processing/status", "demo-b"))
        save(f, "metrics.json", {"kafka_offset_distance": grafana.value("sum(ledgerflow_kafka_consumer_offset_distance)"),
                                 "outbox_pending_rows": grafana.value("sum(ledgerflow_outbox_pending_rows)"),
                                 "workers_up": grafana.value('count(up{job="reconciliation-worker"} == 1)'),
                                 "sweeper_up": grafana.value('up{job="recovery-sweeper"}')})
        node({"phase": "operations", "base": base, "out": str(shots), "tag": "backlog", "tenant": "demo-b"})
        node({"phase": "grafana", "base": base, "grafana": graf, "out": str(shots), "tag": "backlog", "sizes": ["desktop"]})

        # ---- recovery ----
        stack.compose("up", "-d", "--wait", "--wait-timeout", "300", "reconciliation-worker", "recovery-sweeper")
        st.await_members(stack, 2)
        st.await_drained(stack, "capture", "recovered")
        time.sleep(40)
        r = data / "recovered"
        r.mkdir(exist_ok=True)
        for t in TENANTS:
            save(r, "dashboard-%s.json" % t, get(stack, "/v1/dashboard/summary", t))
        save(r, "processing-status-demo-b.json", get(stack, "/v1/processing/status", "demo-b"))
        save(r, "exceptions-demo-b.json", get(stack, "/v1/exceptions?limit=200", "demo-b"))
        node({"phase": "operations", "base": base, "out": str(shots), "tag": "recovered", "tenant": "demo-b"})
        node({"phase": "grafana", "base": base, "grafana": graf, "out": str(shots), "tag": "recovered", "sizes": ["desktop"]})
        st.run_audit(stack, "capture", "after_capture")
        failed = False
    finally:
        st.finish(stack, False, failed)
    after = st.live_database_fingerprint()
    print("live database untouched: %s; leftovers: %s" % (fingerprint == after, st.all_test_resources()), flush=True)
    sys.exit(0 if not failed and fingerprint == after else 1)


if __name__ == "__main__":
    main()
