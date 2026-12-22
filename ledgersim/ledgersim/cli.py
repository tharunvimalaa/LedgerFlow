"""LedgerSim command line. Python standard library only.

  python3 -m ledgersim generate --events 10k --seed 42 --out ledgersim/out/demo
  python3 -m ledgersim generate-demo --out deploy/demo/dataset      # the curated demo dataset (Stage 3E)
  python3 -m ledgersim check    ledgersim/out/demo
  python3 -m ledgersim tenants  ledgersim/out/demo
  python3 -m ledgersim replay   ledgersim/out/demo --base-url http://127.0.0.1:8080 \\
         --execute --target-is-disposable-database [--mode keyed --workers 8] [--verify]
  python3 -m ledgersim verify   ledgersim/out/demo --base-url http://127.0.0.1:8080
"""

import argparse
import json
import resource
import sys
import time
from pathlib import Path

from . import GENERATOR_VERSION
from .config import ConfigError, DEFAULT_WEIGHTS, Workload, parse_count
from .generate import generate
from .replay import (PROCESSING_MODES, VERIFY_CHECKS, Client, Refused, check_dataset, ensure_clean_tenants,
                     load_manifest, parse_target, run_replay, verify)


def _peak_rss_bytes():
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss if sys.platform == "darwin" else rss * 1024  # macOS reports bytes, Linux kilobytes


def _weights(text):
    pairs = []
    for item in text.split(","):
        kind, _, w = item.partition("=")
        pairs.append((kind.strip(), int(w)))
    return tuple(pairs)


def build_parser():
    p = argparse.ArgumentParser(prog="ledgersim", description=__doc__.split("\n\n")[0] if __doc__ else None,
                                formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__doc__)
    p.add_argument("--version", action="version", version="ledgersim " + GENERATOR_VERSION)
    sub = p.add_subparsers(dest="command", required=True)

    d = sub.add_parser("generate-demo", help="write the curated two-tenant demo dataset (ADR-0029)")
    d.add_argument("--out", required=True)
    d.add_argument("--force", action="store_true")

    g = sub.add_parser("generate", help="write a deterministic dataset (events, expected outcomes, truth, manifest)")
    g.add_argument("--out", required=True, help="output directory (default location is git-ignored: ledgersim/out/)")
    g.add_argument("--events", default="1k", help="total deliveries: 100, 1k, 10k, 100k, 1m, 10m, ... (default 1k)")
    g.add_argument("--seed", type=int, default=1)
    g.add_argument("--tenants", type=int, default=3)
    g.add_argument("--tenant-prefix", default="sim", help="tenant ids are <prefix>-t0001, ...")
    g.add_argument("--distribution", choices=("uniform", "skewed"), default="uniform")
    g.add_argument("--skew", type=int, default=1, help="skewed: tenant r gets weight 1/r**skew (1, 2 or 3)")
    g.add_argument("--start", default="2026-01-01T00:00:00Z")
    g.add_argument("--days", type=int, default=90)
    g.add_argument("--reorder-window", type=int, default=32, help="bounded out-of-order delivery (0 = in order)")
    g.add_argument("--early-rate", type=float, default=0.08)
    g.add_argument("--duplicate-event-rate", type=float, default=0.03)
    g.add_argument("--duplicate-payment-rate", type=float, default=0.02)
    g.add_argument("--conflict-event-rate", type=float, default=0.01)
    g.add_argument("--conflict-payment-rate", type=float, default=0.01)
    g.add_argument("--duplicate-invoice-rate", type=float, default=0.02)
    g.add_argument("--conflict-invoice-rate", type=float, default=0.01)
    g.add_argument("--large-amount-rate", type=float, default=0.002)
    g.add_argument("--min-amount", type=int, default=1000)
    g.add_argument("--max-amount", type=int, default=5_000_000)
    g.add_argument("--weights", help="scenario mix, e.g. exact=40,partial=10,overpay=5 (default: %s)"
                   % ",".join("%s=%d" % kv for kv in DEFAULT_WEIGHTS))
    g.add_argument("--force", action="store_true", help="replace LedgerSim files already in --out")
    g.add_argument("--progress", type=int, default=0, help="print a line every N events")

    c = sub.add_parser("check", help="verify a dataset against its manifest checksums")
    c.add_argument("dataset")

    t = sub.add_parser("tenants", help="print the dataset's tenant ids, comma-separated, for demo seeding")
    t.add_argument("dataset")

    r = sub.add_parser("replay", help="submit a dataset to a LOCAL LedgerFlow API (writes data!)")
    r.add_argument("dataset")
    r.add_argument("--base-url", required=True, help="http://127.0.0.1:<port> (loopback only)")
    r.add_argument("--execute", action="store_true", help="actually send requests; without it only a plan is printed")
    r.add_argument("--target-is-disposable-database", action="store_true",
                   help="confirm the API is attached to a disposable database, not the live one")
    r.add_argument("--mode", choices=("sequential", "keyed"), default="sequential",
                   help="sequential: exact delivery order. keyed: --workers threads, per-scenario order preserved")
    r.add_argument("--workers", type=int, default=4)
    r.add_argument("--processing", choices=PROCESSING_MODES, default="synchronous",
                   help="how the target API is configured (ledgerflow.processing.mode). asynchronous: ingestion "
                        "is compared exactly and reconciliation must be DEFERRED; verify afterwards, once the "
                        "worker and sweeper have drained, with 'verify --check async'")
    r.add_argument("--max-problems", type=int, default=50, help="abort after this many mismatches or failures")
    r.add_argument("--verify", action="store_true", help="afterwards compare dashboards with the ground truth")
    r.add_argument("--allow-nonempty-tenants", action="store_true")
    r.add_argument("--report", help="write the JSON report here (default: <dataset>/replay-report.json)")
    r.add_argument("--progress", type=int, default=0)
    r.add_argument("--retries", type=int, default=3,
                   help="identical resubmissions after a transport error or 503 (0 to 10); the API is idempotent")
    r.add_argument("--retry-backoff", type=float, default=0.2, help="seconds, multiplied by the attempt number")

    v = sub.add_parser("verify", help="compare tenants' dashboards with the dataset's ground truth (read-only)")
    v.add_argument("dataset")
    v.add_argument("--base-url", required=True)
    v.add_argument("--check", choices=VERIFY_CHECKS, default="full",
                   help="full: the sequential expectation. async: after asynchronous processing has drained. "
                        "invariants: order-independent totals and conservation only")
    return p


def _workload(a):
    return Workload(
        seed=a.seed, events=parse_count(a.events), tenants=a.tenants, tenant_prefix=a.tenant_prefix,
        distribution=a.distribution, skew=a.skew, start=a.start, days=a.days, reorder_window=a.reorder_window,
        early_rate=a.early_rate, duplicate_event_rate=a.duplicate_event_rate,
        duplicate_payment_rate=a.duplicate_payment_rate, conflict_event_rate=a.conflict_event_rate,
        conflict_payment_rate=a.conflict_payment_rate, duplicate_invoice_rate=a.duplicate_invoice_rate,
        conflict_invoice_rate=a.conflict_invoice_rate, large_amount_rate=a.large_amount_rate,
        min_amount_minor=a.min_amount, max_amount_minor=a.max_amount,
        kind_weights=_weights(a.weights) if a.weights else DEFAULT_WEIGHTS).validate()


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        return _run(args)
    except (ConfigError, Refused) as e:
        print("ledgersim: refused: %s" % e, file=sys.stderr)
        return 2


def _run(a):
    if a.command == "generate-demo":
        from .demo import generate_demo
        manifest = generate_demo(a.out, force=a.force)
        print(json.dumps({"out": str(Path(a.out)), "events": manifest["counts"]["events"],
                          "invoices": manifest["counts"]["invoice_requests"],
                          "payment_events": manifest["counts"]["payment_events"],
                          "by_tenant": manifest["counts"]["events_by_tenant"],
                          "kinds": manifest["counts"]["scenarios_by_kind"],
                          "injected": manifest["injected"]["events_by_anomaly"],
                          "recovery_batch_events": manifest["recovery_batch"]["events"],
                          "expected": manifest["expected"]}, indent=1))
        return 0
    if a.command == "generate":
        cfg = _workload(a)
        started = time.monotonic()
        manifest = generate(cfg, a.out, force=a.force, progress=a.progress or None)
        print(json.dumps({
            "out": str(Path(a.out)), "events": manifest["counts"]["events"], "scenarios": manifest["counts"]["scenarios"],
            "tenants": len(manifest["tenants"]), "files": manifest["files"], "streaming": manifest["streaming"],
            "elapsed_seconds": round(time.monotonic() - started, 2),
            "peak_rss_mib": round(_peak_rss_bytes() / (1 << 20), 1),
            "note": "generation time and memory only; this is not LedgerFlow processing throughput"}, indent=1))
        return 0
    if a.command == "check":
        manifest = check_dataset(a.dataset)
        print("ok: %d events, files match the manifest (generator %s, seed %d)"
              % (manifest["counts"]["events"], manifest["generator"]["version"], manifest["seed"]))
        return 0
    if a.command == "tenants":
        print(",".join(load_manifest(a.dataset)["tenants"]))
        return 0
    host, port = parse_target(a.base_url)
    if a.command == "verify":
        check_dataset(a.dataset)       # an incomplete or altered dataset is refused before any request
        result = verify(a.dataset, host, port, a.check)
        print(json.dumps(result, indent=1))
        return 0 if result["differences"] == 0 else 1
    # replay
    manifest = check_dataset(a.dataset)
    plan = {"dataset": str(a.dataset), "events": manifest["counts"]["events"], "tenants": manifest["tenants"],
            "target": "http://%s:%d" % (host, port), "mode": a.mode, "workers": a.workers if a.mode == "keyed" else 1,
            "processing": a.processing}
    if not (a.execute and a.target_is_disposable_database):
        print(json.dumps({"dry_run": True, "plan": plan,
                          "message": "nothing was sent. Replay writes data through the API into its database; add "
                                     "--execute --target-is-disposable-database to confirm it is local and disposable"},
                         indent=1))
        return 0 if not a.execute else 2
    if a.verify and a.processing == "asynchronous":
        raise Refused("--verify compares immediately, but asynchronous processing settles later: wait until the "
                      "worker and sweeper have drained, then run 'verify --check async'")
    if a.mode == "keyed" and not 1 <= a.workers <= 64:
        raise Refused("--workers must be in [1, 64]")
    if not 0 <= a.retries <= 10 or not 0 <= a.retry_backoff <= 10:
        raise Refused("--retries must be in [0, 10] and --retry-backoff in [0, 10] seconds")
    client = Client(host, port)
    try:
        if not a.allow_nonempty_tenants:
            ensure_clean_tenants(client, manifest["tenants"])
    finally:
        client.close()
    report = run_replay(a.dataset, host, port, a.mode, a.workers, a.max_problems, a.progress,
                        retries=a.retries, backoff=a.retry_backoff, processing=a.processing)
    report["plan"] = plan
    report["manifest_workload_sha256"] = manifest["workload_sha256"]
    ok = (report["complete"] and report["classes"]["mismatch"] == 0 and report["classes"]["unexpected_failure"] == 0
          and not report["aborted_after_too_many_problems"])
    if a.verify:
        report["verification"] = verify(a.dataset, host, port, "full")
        ok = ok and report["verification"]["differences"] == 0
    target = Path(a.report) if a.report else Path(a.dataset) / "replay-report.json"
    target.write_text(json.dumps(report, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({k: report[k] for k in ("sent", "complete", "classes", "accounting", "elapsed_seconds") if k in report}
                     | {"recovery": {k: v for k, v in report["recovery"].items() if k not in ("deliveries", "note")}}
                     | ({"verification_differences": report["verification"]["differences"]} if a.verify else {}),
                     indent=1))
    print("report: %s" % target)
    return 0 if ok else 1
