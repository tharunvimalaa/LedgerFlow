"""One benchmark run, end to end, with guaranteed cleanup."""

import json
import secrets
import sys
import time
import traceback
from pathlib import Path

from ledgersim.config import Workload, parse_count
from ledgersim.generate import generate
from ledgersim.replay import Client, Refused, _pairs, check_dataset, ensure_clean_tenants, verify as ledgersim_verify

from . import HARNESS_VERSION, RESULT_SCHEMA, ROOT, dbmetrics, environment
from .loadgen import LoadConfig, run_load
from .report import apply_cleanup, judge, summary_text
from .sampler import ResourceSampler
from .shell import CommandError, run
from .systems import SyncSystem
from .verification import run_java_verifier

DEFAULT_OUT = ROOT / "benchmarks" / "out"


def ensure_dataset(a, out_root):
    cfg = Workload(seed=a.seed, events=parse_count(a.events), tenants=a.tenants, tenant_prefix="bench",
                   distribution=a.distribution).validate()
    path = Path(out_root) / "datasets" / ("%d-%s" % (cfg.events, cfg.sha256()[:12]))
    if (path / "manifest.json").exists():
        manifest = check_dataset(path)             # a cached dataset is re-verified against its checksums
        return path, manifest, "reused"
    generate(cfg, str(path))
    return path, check_dataset(path), "generated"


GUARD_FAULTS = {
    "role-synchronous-commit-off": "ALTER ROLE ledgerflow_runtime SET synchronous_commit = off",
    "alter-system-synchronous-commit-off": ["ALTER SYSTEM SET synchronous_commit = off", "SELECT pg_reload_conf()",
                                            "SELECT pg_sleep(1)"],
    "disable-trigger": "ALTER TABLE journal_lines DISABLE TRIGGER journal_lines_immutable_row",
    "runtime-bypassrls": "ALTER ROLE ledgerflow_runtime BYPASSRLS",
    "runtime-superuser": "ALTER ROLE ledgerflow_runtime SUPERUSER",
    "grant-delete": "GRANT DELETE ON journal_transactions TO ledgerflow_runtime",
}


def inject_guard_fault(db, name):
    """Harness self-test only: weaken the disposable database the way a mistake would, so the guard check can be
    shown to refuse. Applies to the benchmark container only."""
    statements = GUARD_FAULTS[name]
    for sql in [statements] if isinstance(statements, str) else statements:
        db.psql(sql)
    return "guard fault injected into the disposable database: %s (%s)" % (name, statements)


def _dataset_record(manifest):
    return {"events": manifest["counts"]["events"], "seed": manifest["seed"], "tenants": manifest["tenants"],
            "distribution": manifest["workload"].get("distribution"), "workload": manifest["workload"],
            "workload_sha256": manifest["workload_sha256"], "generator": manifest["generator"],
            "files": manifest["files"], "counts": manifest["counts"],
            "git_policy": "generated datasets live under benchmarks/out/ (git-ignored); only these checksums are kept"}


def run_benchmark(a):
    run_id = time.strftime("%Y%m%dt%H%M%S") + "-" + secrets.token_hex(2)
    out_root = Path(a.out_dir)
    run_dir = out_root / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    result = {"schema": RESULT_SCHEMA, "harness_version": HARNESS_VERSION, "run_id": run_id, "label": a.label,
              "kind": a.kind, "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "command": [sys.executable, "-m", "ledgerbench"] + sys.argv[1:], "status": "incomplete", "valid": False,
              "headline_numbers": False, "eligible_for_publication": False, "cleanup_verified": False,
              "interpretation": a.kind_note}
    system = sampler = None
    exit_code = 2
    try:
        run(["docker", "info", "--format", "{{.ServerVersion}}"], timeout=30)
        dataset, manifest, how = ensure_dataset(a, out_root)
        result["dataset"] = dict(_dataset_record(manifest), path=str(dataset), cache=how)
        cfg = LoadConfig(a.rate, a.warmup, a.duration, a.workers, a.max_backlog, a.max_shed, a.retries, 0.2, a.timeout,
                         a.max_problems, max_run_s=a.max_run_s)       # None: schedule length + 120 s
        need = cfg.warmup_n + cfg.measure_n
        if manifest["counts"]["events"] < need:
            raise Refused("the dataset has %d events but rate x (warmup + duration) needs %d" %
                          (manifest["counts"]["events"], need))
        result["config"] = {"load": cfg.as_dict(), "jvm": {"xms": a.xms, "xmx": a.xmx}, "hikari_pool": a.pool or "default (10)",
                            "database_container": {"cpus": a.db_cpus, "memory": a.db_memory},
                            "drain_timeout_s": a.drain_timeout, "sampler_interval_s": a.sample_interval,
                            "args": {k: v for k, v in vars(a).items() if k not in ("func",)}}
        result["software_git"] = environment.git_state()
        result["hardware"] = environment.hardware()

        system = SyncSystem(run_id, run_dir, a.xms, a.xmx, a.pool, a.db_cpus, a.db_memory)
        result["system"] = {"name": system.name, "description": "V1 synchronous baseline: HTTP -> JDBC transactions -> PostgreSQL"}
        system.start(manifest["tenants"])
        db = system.db
        if a.inject_guard_fault:
            result["fault_injection"] = inject_guard_fault(db, a.inject_guard_fault)
        settings = environment.database_settings(db)
        result["database_settings"] = settings
        try:
            environment.require_guards(settings)
        except CommandError as e:
            raise Refused(str(e))
        result["docker"] = environment.docker_facts(db.name)
        result["software"] = environment.software(system.api.jar)
        result["api"] = {"jvm_options": system.api.jvm, "jar_sha256": system.api.jar_sha256,
                         "port": system.api.port, "bound": "127.0.0.1"}

        client = Client(system.host, system.port, 30.0, 0)
        try:
            ensure_clean_tenants(client, manifest["tenants"])
        finally:
            client.close()
        offset, rtt = dbmetrics.clock_offset(db)
        counters_before = dbmetrics.engine_counters(db)
        prom_before = system.metrics()

        sampler = ResourceSampler(system.api.pid, db, a.sample_interval)
        sampler.start()
        def on_start(_t0):
            if a.inject_kill_api_after is not None:
                import os, signal, threading
                threading.Timer(a.inject_kill_api_after, lambda: os.killpg(system.api.proc.pid, signal.SIGKILL)).start()
                result["fault_injection"] = "API killed with SIGKILL %.1fs into the load (harness self-test)" % a.inject_kill_api_after

        load = run_load(_pairs(dataset, manifest["tenants"], manifest["counts"]["events"]),
                        manifest["counts"]["events"], cfg, system.host, system.port, on_start=on_start)
        last_response_epoch = time.time()
        result["load"] = load

        drain = system.drain(a.drain_timeout)
        sampler.stop()
        drain["total_after_last_arrival_s"] = round(load["timing"]["drain_after_last_arrival_s"] + drain["seconds"], 3)
        result["drain"] = drain

        counters_after = dbmetrics.engine_counters(db)
        w0 = load["timing"]["t0_epoch"] + cfg.warmup_n / cfg.rate
        w1 = w0 + cfg.measure_n / cfg.rate
        counts = dbmetrics.business_counts(db)
        result["database"] = {
            "clock_offset_s": round(offset, 4), "clock_offset_rtt_s": round(rtt, 4),
            "work_started_in_window_proxy": dbmetrics.work_started_in_window(db, w0, w1, offset),
            "counts_at_end": counts,
            "reconciliation_latency_proxy_ms": dbmetrics.reconciliation_latency_proxy(db),
            "engine_counter_delta_run": dbmetrics.counter_delta(counters_before, counters_after),
        }
        result["business"] = _business(counts, load)
        mono0 = load["timing"]["t0_monotonic"] - sampler._t0
        result["resources"] = {
            "during_measurement_window": sampler.summary(mono0 + cfg.warmup_n / cfg.rate, mono0 + (cfg.warmup_n + cfg.measure_n) / cfg.rate),
            "whole_run": sampler.summary(),
            "samples": sampler.samples,
            "observer_overhead": "one `docker stats` and one `docker exec psql` per sample; the generator, the API JVM and "
                                 "the database share one machine, so the generator's CPU competes with the system under test"}
        prom_after = system.metrics()
        result["jvm"] = {"prometheus_before": prom_before, "prometheus_after": prom_after,
                         "gc_whole_run": system.gc(), "gc_measurement_window": system.gc((w0, w1))}

        # Correctness: dashboards against the truth while the API still runs, then stop it and run the Java checks.
        dash = ledgersim_verify(dataset, system.host, system.port, "full")
        stop = system.stop()
        result["api"]["stop"] = stop
        java = run_java_verifier(db, dataset, run_dir)
        result["correctness"] = {
            "performed_after_drain": drain["drained"],
            "dashboard_differences": dash["differences"], "dashboard_examples": dash["examples"][:10],
            "java_total_findings": java["total_findings"], "java_findings_sample": java["findings"],
            "java_tenants_checked": java["tenants_checked"],
            "java_ledger_audit_violations": java["ledger_audit_violations"],
            "java_application_session_settings": java.get("application_session_settings"),
            "java_application_session_settings_ok": java.get("application_session_settings_ok"),
            "checks": ["LedgerSim dashboards vs truth.json", "FinancialValidation.validateFinal per tenant",
                       "BusinessPostingAudit per tenant", "LedgerAudit (whole database)", "row counts vs truth.json",
                       "delivery responses vs expected.jsonl"]}
        result["verdict"] = judge(result)
        result["valid"] = result["verdict"]["valid"]
        result["status"] = "completed"
        exit_code = 0 if result["valid"] else 1
    except Refused as e:
        result.update(status="refused", error=str(e))
        print("refused: %s" % e, file=sys.stderr)
    except BaseException as e:      # includes KeyboardInterrupt: cleanup below always runs
        result.update(status="error", error="%s: %s" % (type(e).__name__, e), traceback=traceback.format_exc()[-3000:])
        print("error: %s" % e, file=sys.stderr)
        exit_code = 130 if isinstance(e, KeyboardInterrupt) else 2
    finally:
        if sampler:
            sampler.stop()
        cleanup = {}
        if system:
            try:
                cleanup["api"] = system.stop()
            except Exception as e:
                cleanup["api"] = {"error": str(e)}
            try:
                jar = system.api.jar if system.api else None
                if jar and jar.exists():
                    jar.unlink()                      # the private jar copy (30 MB); its SHA-256 is in the result
                    cleanup["jar_copy_removed"] = True
            except OSError as e:
                cleanup["jar_copy_removed"] = str(e)
            try:
                cleanup["database"] = system.db.destroy()
            except Exception as e:
                cleanup["database"] = {"error": str(e)}
        if system:
            result["cleanup"] = cleanup
            problems = apply_cleanup(result)            # a failed cleanup makes the result invalid and unpublishable
            if problems:
                result["cleanup_warning"] = "benchmark resources may remain: run `python3 -m ledgerbench cleanup`"
                exit_code = max(exit_code, 2)
        else:
            result.update(cleanup="nothing was started", cleanup_verified=True, eligible_for_publication=False)
        result["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        (run_dir / "result.json").write_text(json.dumps(result, indent=1, sort_keys=True, default=str) + "\n", encoding="utf-8")
    if result.get("verdict"):
        print(summary_text(result))
    print("result: %s" % (run_dir / "result.json"))
    return exit_code, result


def _business(counts, load):
    """Unique accepted payments, legitimate duplicates, conflicts and allocations: from the database's rows."""
    ing = counts.get("ingest_by_status") or {}
    return {
        "unique_invoices": counts["invoices"],
        "unique_accepted_payments": counts["payments"],
        "legitimate_duplicate_payment_deliveries": ing.get("DUPLICATE_PAYMENT", 0),
        "conflicting_payment_deliveries": ing.get("CONFLICT", 0),
        "event_id_conflicts_recorded": counts.get("payment_ingest_conflicts"),
        "allocations": counts["allocations"],
        "payments_awaiting_invoice_at_end": (counts.get("payment_states") or {}).get("AWAITING_INVOICE", 0),
        "payments_needing_review_at_end": (counts.get("payment_states") or {}).get("NEEDS_REVIEW", 0),
        "open_review_items": counts["open_review_items"],
        "http_deliveries": load["delivered"]["total"],
        "note": "deliveries (HTTP requests) are not unique payments: duplicates and conflicts are deliveries that "
                "create no second financial effect. Awaiting-invoice payments are a legitimate resting state.",
    }
