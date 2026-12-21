"""One benchmark run, end to end, with guaranteed cleanup.

The same flow serves the synchronous baseline (`--system sync`, V1, unchanged from 1H) and the distributed system
(`--system distributed`, V2, Stage 2H.0, ADR-0023): one generator, one set of metrics and one verdict, with the steps
a distributed trial needs in addition (Kafka drain, pipeline stop, post-drain sweeper audit, notification coverage).
"""

import json
import secrets
import sys
import time
import traceback
from pathlib import Path

from ledgersim.config import Workload, parse_count
from ledgersim.generate import generate
from ledgersim.replay import Client, Refused, _pairs, _path, check_dataset, ensure_clean_tenants, verify as ledgersim_verify

from . import HARNESS_VERSION, RESULT_SCHEMA, ROOT, dbmetrics, environment, kafkacheck, progress
from .isolation import IsolationError
from .loadgen import LoadConfig, run_load
from .progress import ProgressSampler
from .report import apply_cleanup, judge, summary_text
from .sampler import ResourceSampler
from .shell import CommandError, run
from .systems import DistributedSystem, SyncSystem
from .verification import run_java_verifier

DEFAULT_OUT = ROOT / "benchmarks" / "out"
SYSTEMS = ("sync", "distributed")
# Harness self-tests (never in a `benchmark` run): each must make the result invalid, and be detected.
RUN_FAULTS = {
    "extra-payment": "after the load, submit one valid payment that is not in the dataset (incorrect financial result)",
    "stop-workers-before-drain": "stop every reconciliation worker after the last arrival (undrained work; distributed only)",
    "leak-volume": "skip the removal of the database volume during cleanup (incomplete cleanup)",
}


def opt(a, name, default=None):
    """Arguments added in 2H.0 are optional, so callers of the 1H interface keep working."""
    v = getattr(a, name, None)
    return default if v is None else v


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


def inject_extra_payment(system, dataset):
    """Harness self-test only: one valid payment the dataset does not contain (a new event id and payment
    reference, copied from the first payment of the dataset). The system accepts it correctly; the verification
    must still report the ledger as different from the ground truth."""
    with open(Path(dataset) / "events.jsonl", encoding="utf-8") as f:
        ev = next(json.loads(line) for line in f if json.loads(line)["op"] == "payment-event")
    body = dict(ev["body"], event_id=ev["body"]["event_id"] + "-injected", payment_ref=ev["body"]["payment_ref"] + "-injected")
    client = Client(system.host, system.port, 30.0, 0)
    try:
        reply = client.send("POST", _path(ev), ev["tenant"], json.dumps(body).encode("utf-8"))
    finally:
        client.close()
    return "one payment outside the dataset submitted to %s (HTTP %s)" % (ev["tenant"], reply.status)


def _dataset_record(manifest):
    return {"events": manifest["counts"]["events"], "seed": manifest["seed"], "tenants": manifest["tenants"],
            "distribution": manifest["workload"].get("distribution"), "workload": manifest["workload"],
            "workload_sha256": manifest["workload_sha256"], "generator": manifest["generator"],
            "files": manifest["files"], "counts": manifest["counts"],
            "git_policy": "generated datasets live under benchmarks/out/ (git-ignored); only these checksums are kept"}


def build_system(a, run_id, run_dir):
    kind = opt(a, "system", "sync")
    if kind == "sync":
        return SyncSystem(run_id, run_dir, a.xms, a.xmx, a.pool, a.db_cpus, a.db_memory)
    return DistributedSystem(run_id, run_dir, replicas=opt(a, "replicas", 1), xms=a.xms, xmx=a.xmx, pool=a.pool,
                             db_cpus=a.db_cpus, db_memory=a.db_memory, kafka_cpus=opt(a, "kafka_cpus", "1"),
                             kafka_memory=opt(a, "kafka_memory", "1g"), worker_xms=opt(a, "worker_xms", "128m"),
                             worker_xmx=opt(a, "worker_xmx", "256m"), recon_concurrency=opt(a, "recon_concurrency", 1),
                             processing_threads=opt(a, "processing_threads"), sweeper=opt(a, "sweeper", "audit"),
                             recovery_worker=bool(opt(a, "recovery_worker", False)),
                             lag_interval_ms=opt(a, "lag_interval_ms", 2000))


def refuse_invalid_options(a):
    """Combinations that would make a `benchmark` result meaningless are refused before anything starts."""
    system, fault = opt(a, "system", "sync"), opt(a, "inject_fault")
    if system not in SYSTEMS:
        raise Refused("unknown system %r" % system)
    if fault and fault not in RUN_FAULTS:
        raise Refused("unknown fault %r" % fault)
    if fault == "stop-workers-before-drain" and system != "distributed":
        raise Refused("stop-workers-before-drain applies to the distributed system only")
    if a.kind == "benchmark":
        if fault or a.inject_guard_fault or a.inject_kill_api_after is not None:
            raise Refused("fault injection is a harness self-test, never a `benchmark` run")
        if system == "distributed" and opt(a, "sweeper", "audit") != "audit":
            raise Refused("a `benchmark` distributed trial runs the sweeper as a post-drain audit only (ADR-0023)")
        if system == "distributed" and opt(a, "recovery_worker", False):
            raise Refused("a `benchmark` distributed trial does not run the parked-notification recovery worker "
                          "(parking invalidates it anyway, ADR-0023)")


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
    system = sampler = prog = None
    exit_code = 2
    started_epoch = time.time()
    fault = opt(a, "inject_fault")
    try:
        refuse_invalid_options(a)
        require_host = a.kind == "benchmark" or bool(opt(a, "require_host_conditions", False))
        host = environment.host_conditions()
        problems = environment.host_condition_problems(host)
        result["host"] = {"at_start": host, "required": require_host, "problems": problems}
        if require_host and problems:
            raise Refused("host conditions not met: " + "; ".join(problems))
        result["protocol"] = {"require_steady_state": bool(opt(a, "require_steady_state", False)),
                              "pair_key": opt(a, "pair_key")}
        run(["docker", "info", "--format", "{{.ServerVersion}}"], timeout=30)
        dataset, manifest, how = ensure_dataset(a, out_root)
        result["dataset"] = dict(_dataset_record(manifest), path=str(dataset), cache=how)
        system_kind = opt(a, "system", "sync")
        cfg = LoadConfig(a.rate, a.warmup, a.duration, a.workers, a.max_backlog, a.max_shed, a.retries, 0.2, a.timeout,
                         a.max_problems, max_run_s=a.max_run_s,       # None: schedule length + 120 s
                         processing="asynchronous" if system_kind == "distributed" else "synchronous")
        need = cfg.warmup_n + cfg.measure_n
        if manifest["counts"]["events"] < need:
            raise Refused("the dataset has %d events but rate x (warmup + duration) needs %d" %
                          (manifest["counts"]["events"], need))
        result["config"] = {"load": cfg.as_dict(), "jvm": {"xms": a.xms, "xmx": a.xmx}, "hikari_pool": a.pool or "default (10)",
                            "database_container": {"cpus": a.db_cpus, "memory": a.db_memory},
                            "drain_timeout_s": a.drain_timeout, "sampler_interval_s": a.sample_interval,
                            "progress_interval_s": opt(a, "progress_interval", 1.0),
                            "args": {k: v for k, v in vars(a).items() if k not in ("func",)}}
        result["software_git"] = environment.git_state()
        result["hardware"] = environment.hardware()

        system = build_system(a, run_id, run_dir)
        result["system"] = {"name": system.name, "description": getattr(system, "describe", lambda: {})().get(
            "description", "V1 synchronous baseline: HTTP -> JDBC transactions -> PostgreSQL")}
        if fault == "leak-volume":
            system.db.keep_volume = True
            result["fault_injection"] = RUN_FAULTS[fault]
        system.start(manifest["tenants"])
        if hasattr(system, "describe"):
            result["system"] = system.describe()
        db = system.db
        if a.inject_guard_fault:
            result["fault_injection"] = inject_guard_fault(db, a.inject_guard_fault)
        settings = environment.database_settings(db)
        result["database_settings"] = settings
        try:
            environment.require_guards(settings)
        except CommandError as e:
            raise Refused(str(e))
        containers = getattr(system, "containers", lambda: {"db": db.name})()
        result["docker"] = environment.docker_facts(db.name)
        if "kafka" in containers:
            result["docker"]["kafka_container"] = environment.docker_facts(containers["kafka"]).get("database_container")
        result["software"] = environment.software(system.api.jar, getattr(system, "worker_jar_sha256", None))
        result["api"] = {"jvm_options": system.api.jvm, "jar_sha256": system.api.jar_sha256,
                         "port": system.api.port, "bound": "127.0.0.1", "processing": system.api.processing}

        client = Client(system.host, system.port, 30.0, 0)
        try:
            ensure_clean_tenants(client, manifest["tenants"])
        finally:
            client.close()
        offset, rtt = dbmetrics.clock_offset(db)
        counters_before = dbmetrics.engine_counters(db)
        prom_before = system.metrics()

        processes = getattr(system, "processes", lambda: {"api": system.api.pid})()
        observers = getattr(system, "observers", lambda: {})()
        sampler = ResourceSampler(processes, db, a.sample_interval, containers=containers, observers=observers)
        sampler.start()
        group = getattr(system, "group", None)
        if group:
            prog = ProgressSampler(db, group, opt(a, "progress_interval", 1.0))
            prog.start()

        def on_start(_t0):
            if a.inject_kill_api_after is not None:
                import os, signal, threading
                threading.Timer(a.inject_kill_api_after, lambda: os.killpg(system.api.proc.pid, signal.SIGKILL)).start()
                result["fault_injection"] = "API killed with SIGKILL %.1fs into the load (harness self-test)" % a.inject_kill_api_after

        load = run_load(_pairs(dataset, manifest["tenants"], manifest["counts"]["events"]),
                        manifest["counts"]["events"], cfg, system.host, system.port, on_start=on_start)
        result["load"] = load
        if fault == "extra-payment":
            result["fault_injection"] = inject_extra_payment(system, dataset)
        if fault == "stop-workers-before-drain":
            stopped = system.stop_workers()
            result["fault_injection"] = "%s; stopped %s" % (RUN_FAULTS[fault], sorted(stopped))

        drain = system.drain(a.drain_timeout)
        sampler.stop()
        if prog:
            prog.stop()
            prog.sample_once()                       # the committed state at the end of the drain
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
        if prog:
            allowance = max(cfg.workers, 0.005 * cfg.measure_n)
            result["progress"] = progress.summarize(prog.samples, w0, w1, offset, load["timing"]["t0_epoch"], allowance,
                                                    distributed=system.name == "distributed",
                                                    interval=prog.interval, errors=prog.errors,
                                                    truncated=prog.truncated)
            result["progress"]["sampler_errors"] = prog.errors
        result["business"] = _business(counts, load)
        mono0 = load["timing"]["t0_monotonic"] - sampler._t0
        result["resources"] = {
            "during_measurement_window": sampler.summary(mono0 + cfg.warmup_n / cfg.rate, mono0 + (cfg.warmup_n + cfg.measure_n) / cfg.rate),
            "whole_run": sampler.summary(),
            "samples": sampler.samples,
            "accounting": "sut_cpu_cores / sut_memory_bytes: every process and container of the system under test "
                          "(API, and for the distributed system relay, workers, broker); the generator and observers "
                          "(lag monitor, samplers) are separate",
            "observer_overhead": "one `docker stats` and one `docker exec psql` per resource sample, one `docker exec "
                                 "psql` per progress sample, and in a distributed trial the lag monitor JVM; the "
                                 "generator, the system and the observers share one machine"}
        prom_after = system.metrics()
        result["jvm"] = {"prometheus_before": prom_before, "prometheus_after": prom_after,
                         "gc_whole_run": system.gc(), "gc_measurement_window": system.gc((w0, w1))}

        if system.name == "distributed":
            result["distributed"] = _distributed_after_drain(system, drain, w0, w1, offset)

        # Correctness: dashboards against the truth while the API still runs, then stop it and run the Java checks.
        dash = ledgersim_verify(dataset, system.host, system.port, "async" if system.name == "distributed" else "full")
        stop = system.stop()
        result["api"]["stop"] = stop
        java = run_java_verifier(db, dataset, run_dir, processing=cfg.processing, group=group
                                 if system.name == "distributed" else None)
        result["correctness"] = {
            "performed_after_drain": drain["drained"],
            "dashboard_check": dash.get("check"),
            "dashboard_differences": dash["differences"], "dashboard_examples": dash["examples"][:10],
            "java_total_findings": java["total_findings"], "java_findings_sample": java["findings"],
            "java_tenants_checked": java["tenants_checked"],
            "java_ledger_audit_violations": java["ledger_audit_violations"],
            "java_application_session_settings": java.get("application_session_settings"),
            "java_application_session_settings_ok": java.get("application_session_settings_ok"),
            "checks": (["LedgerSim dashboards vs truth.json (sequential)", "FinancialValidation.validateFinal per tenant"]
                       if system.name != "distributed" else
                       ["LedgerSim dashboards vs truth.json (`async`: order-independent exactly, the rest by exact sums "
                        "and bounds)", "FinancialValidation.validateFinalOrderIndependent per tenant",
                        "notification coverage (outbox, markers of the trial's group)", "post-drain sweeper audit",
                        "Kafka offsets drained"]) +
                      ["BusinessPostingAudit per tenant", "LedgerAudit (whole database)", "row counts vs truth.json",
                       "delivery responses vs expected.jsonl"]}
        if system.name == "distributed":
            result["distributed"]["coverage"] = java.get("distributed")
            result["distributed"]["classification"] = _classification(result)
        result["host"]["at_end"] = environment.host_conditions()
        result["host"]["problems_at_end"] = environment.host_condition_problems(result["host"]["at_end"])
        result["host"]["sleep_events"] = environment.sleep_events(started_epoch, time.time())
        result["verdict"] = judge(result)
        result["valid"] = result["verdict"]["valid"]
        result["status"] = "completed"
        exit_code = 0 if result["valid"] else 1
    except (Refused, IsolationError) as e:
        result.update(status="refused", error=str(e))
        print("refused: %s" % e, file=sys.stderr)
    except BaseException as e:      # includes KeyboardInterrupt: cleanup below always runs
        result.update(status="error", error="%s: %s" % (type(e).__name__, e), traceback=traceback.format_exc()[-3000:])
        print("error: %s" % e, file=sys.stderr)
        exit_code = 130 if isinstance(e, KeyboardInterrupt) else 2
    finally:
        if sampler:
            sampler.stop()
        if prog:
            prog.stop()
        if system:
            result["cleanup"] = cleanup_system(system)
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


def cleanup_system(system):
    """Stop every process of the system, remove its private jar copies, destroy every disposable container and
    volume, and verify. Never raises: each failure is recorded and later makes the result invalid."""
    cleanup = {}
    try:
        cleanup["api"] = system.stop()
    except Exception as e:
        cleanup["api"] = {"error": str(e)}
    try:
        files = getattr(system, "private_files", None)
        files = files() if files else ([system.api.jar] if system.api else [])
        removed = True if files else None
        for f in files:
            if f and Path(f).exists():
                Path(f).unlink()                  # private jar copies (30 MB each); their SHA-256 is in the result
            if f and Path(f).exists():
                removed = "still present: %s" % f
        cleanup["jar_copy_removed"] = removed
    except OSError as e:
        cleanup["jar_copy_removed"] = str(e)
    disposables = getattr(system, "disposables", None)
    for name, resource in (disposables() if disposables else [("database", system.db)]):
        try:
            rep = resource.destroy()
        except Exception as e:
            rep = {"error": str(e)}
        if name == "database":
            cleanup["database"] = rep
        else:
            cleanup.setdefault("other_disposables", {})[name] = rep
    return cleanup


def _distributed_after_drain(system, drain, w0, w1, offset):
    """What only a distributed trial has: the final Kafka state, the pipeline's own counters, the sweeper audit and
    the latency proxies. Runs after the drain and before the correctness checks; stops the pipeline (not the API)."""
    d = {"replicas": system.replicas, "consumer_group": system.group, "sweeper_role": system.sweeper_role,
         "recovery_worker": system.recovery_worker, "group_stable": system.group_stable,
         "components_exited": system.dead_components()}
    lag = system.lag_samples()
    d["kafka_final"] = lag[-1] if lag else None
    d["kafka_lag_series"] = [[round(s["t_epoch_ms"] / 1000.0 - w0, 2), s.get("lag_total"), s.get("end_total")]
                             for s in lag if "error" not in s][::max(1, -(-len(lag) // 1000))]
    d["kafka_lag_series_columns"] = ["t_after_window_start_s", "lag_total", "end_total"]
    d["kafka_lag_errors"] = sum(1 for s in lag if "error" in s)
    inside = [s for s in lag if "error" not in s and w0 <= s["t_epoch_ms"] / 1000.0 < w1]
    if len(inside) >= 2:
        span = inside[-1]["t_epoch_ms"] / 1000.0 - inside[0]["t_epoch_ms"] / 1000.0
        d["kafka_lag_in_window"] = {"max": max(s["lag_total"] for s in inside),
                                    "mean": round(sum(s["lag_total"] for s in inside) / len(inside), 2),
                                    "at_start": inside[0]["lag_total"], "at_end": inside[-1]["lag_total"],
                                    "growth_per_s": round((inside[-1]["lag_total"] - inside[0]["lag_total"]) / span, 3)
                                    if span > 0 else None,
                                    "samples": len(inside)}
    d["kafka"] = {"bootstrap": system.kafka.bootstrap, "layout": getattr(system.kafka, "layout", None),
                  "topic_ids_at_creation": system.expected_topic_ids(),
                  "data_bytes_at_end": system.kafka.data_bytes()}
    d["kafka_final_check"] = kafkacheck.summary(d["kafka_final"], d["kafka"]["topic_ids_at_creation"])
    try:
        d["latency_proxy_ms"] = dbmetrics.distributed_latency_proxy(system.db, system.group, w0, w1, offset)
    except Exception as e:
        d["latency_proxy_ms"] = {"unavailable": str(e)[:200]}
    d["pipeline_stop"] = system.stop_pipeline()
    if system.sweeper_role == "audit":
        if drain.get("drained"):
            d["sweeper_audit"] = system.sweeper_audit()
        else:
            d["sweeper_audit"] = {"ran": False, "skipped": "the trial did not drain, so it is already invalid; the "
                                                          "audit would only repair what the verification must see"}
    else:
        sweeps = system.services.get("sweeper")
        d["sweeper_concurrent"] = {"final_stats": sweeps.stop_record.get("final_stats") if sweeps and sweeps.stop_record
                                   else None}
    return d


def _classification(result):
    """Every kind of non-ordinary outcome of a distributed trial, kept apart (ADR-0023)."""
    d = result["distributed"]
    cov = d.get("coverage") or {}
    counts = result["database"]["counts_at_end"]
    ing = counts.get("ingest_by_status") or {}
    workers = {n: (r.get("final_stats") or {}) for n, r in (d.get("pipeline_stop") or {}).items() if n.startswith("worker-")}
    relay = ((d.get("pipeline_stop") or {}).get("relay") or {}).get("final_stats") or {}
    k = d.get("kafka_final") or {}
    outbox = cov.get("outbox_rows")
    return {
        "intentional_duplicates": {
            "duplicate_payment_deliveries": ing.get("DUPLICATE_PAYMENT", 0),
            "event_id_conflicts_recorded": counts.get("payment_ingest_conflicts"),
            "kafka_records_beyond_one_per_notification": (k.get("end_total") - outbox)
            if isinstance(k.get("end_total"), int) and isinstance(outbox, int) else None,
            "deliveries_found_already_complete": sum(w.get("alreadyComplete", 0) for w in workers.values()),
            "markers_unchanged_outcome": (cov.get("markers_by_outcome") or {}).get("UNCHANGED"),
            "relay_retried": relay.get("retried"),
            "note": "at-least-once delivery: copies of a notification are expected and create no second financial "
                    "effect (one marker per notification and group)"},
        "legitimate_exceptions": {"open_review_items_by_reason": counts.get("open_review_items_by_reason"),
                                  "payments_awaiting_invoice": (counts.get("payment_states") or {}).get("AWAITING_INVOICE"),
                                  "note": "business outcomes the ground truth predicts; checked by the dashboards and "
                                          "the order-independent validation"},
        "quarantine": {"rows": cov.get("quarantined"), "expected": 0},
        "parking": {"parked": cov.get("parked"), "recovery_items": cov.get("recovery_items"), "expected": 0},
        "retries": {"failed_records": cov.get("failed_records"), "attempts": cov.get("retry_attempts"),
                    "by_category": cov.get("retry_attempts_by_category"),
                    "worker_failures": sum(w.get("failures", 0) for w in workers.values())},
    }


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
        "unique_durable_financial_effects": counts["invoices"] + counts["payments"] + counts["allocations"],
        "journals_by_kind": counts.get("journals"),
        "payments_awaiting_invoice_at_end": (counts.get("payment_states") or {}).get("AWAITING_INVOICE", 0),
        "payments_needing_review_at_end": (counts.get("payment_states") or {}).get("NEEDS_REVIEW", 0),
        "open_review_items": counts["open_review_items"],
        "http_deliveries": load["delivered"]["total"],
        "note": "deliveries (HTTP requests) are not unique payments: duplicates and conflicts are deliveries that "
                "create no second financial effect. Awaiting-invoice payments are a legitimate resting state. "
                "Each unique durable financial effect is one journal (invoice issued, payment received, allocation).",
    }
