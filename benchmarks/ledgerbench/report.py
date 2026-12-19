"""Verdicts. A benchmark result is VALID only if every correctness check passed AND the environment was cleaned up
and verified gone; otherwise nothing in it may be quoted as performance. SUSTAINED additionally requires that the
offered rate really was offered and served and that the backlog was stable."""


def judge(result):
    gen = result["load"]
    acc = gen["delivery_accounting"]["accounting"]
    c = result["correctness"]
    reasons = []
    if not gen["complete"] or gen["aborted"] or gen["aborted_for_overload"]:
        reasons.append("the dataset was not completely delivered (aborted=%s, aborted_for_overload=%s)"
                       % (gen["aborted"], gen["aborted_for_overload"]))
    if gen.get("deadline", {}).get("exceeded"):
        reasons.append("the load deadline passed during %s" % gen["deadline"]["exceeded_during"])
    if gen.get("errors"):
        reasons.append("%d unexpected generator errors, first: %s" % (len(gen["errors"]), gen["errors"][0]))
    if acc["mismatch"]:
        reasons.append("%d responses differ from the ground truth" % acc["mismatch"])
    if acc["genuine_failure"]:
        reasons.append("%d genuine failures or unknown outcomes" % acc["genuine_failure"])
    if not result["drain"]["drained"]:
        reasons.append("the system did not drain within the timeout")
    if c.get("dashboard_differences") != 0:
        reasons.append("dashboards differ from the ground truth (%s)" % c.get("dashboard_differences"))
    if c.get("java_total_findings") != 0:
        reasons.append("financial validation or audits reported %s findings" % c.get("java_total_findings"))
    if c.get("java_application_session_settings_ok") is not True:
        reasons.append("the application's connection durability settings were not confirmed")
    valid = not reasons
    notes = []
    t = gen["throughput"]
    b = gen["backlog"]
    if gen["shed"]["saturated"]:
        notes.append("saturated: %d arrivals were shed and delivered after the window" % gen["shed"]["arrivals_shed"])
    if t["completed_in_window_per_s"] < 0.98 * t["offered_per_s"]:
        notes.append("completed %.1f/s in the window < 98%% of offered %.1f/s" % (t["completed_in_window_per_s"], t["offered_per_s"]))
    if not b.get("stable"):
        notes.append("the backlog was not stable (%s)" % (b.get("reason") or "growth %s, slope %s/s, allowance %s" % (
            b.get("growth_over_window"), b.get("slope_per_s"), b.get("allowance"))))
    if gen["coordinated_omission"]["generator_lag_warning"]:
        notes.append("the load generator itself fell behind its schedule")
    if acc["recovered_by_idempotent_retry"]:
        notes.append("some deliveries needed retries")
    sustained = valid and not notes
    return {"valid": valid, "invalid_reasons": reasons, "sustained": sustained, "not_sustained_because": notes,
            "verdict": ("INVALID: " + "; ".join(reasons)) if reasons else
                       ("VALID, sustained" if sustained else "VALID, not sustained: " + "; ".join(notes))}


def apply_cleanup(result):
    """Called after cleanup. A run whose resources are not verified removed is not a valid benchmark and is not eligible
    for publication, whatever its measurements say. Returns the problems found."""
    cl = result.get("cleanup")
    problems = []
    if not isinstance(cl, dict):
        problems.append("no cleanup record")
    else:
        db = cl.get("database") or {}
        if db.get("verified_gone") is not True:
            problems.append("benchmark database container/volume not verified removed (%s)" % (db.get("error") or "unverified"))
        api = cl.get("api") or {}
        if "error" in api or (isinstance(api.get("api"), dict) and api["api"].get("stopped") is False):
            problems.append("the API process was not confirmed stopped")
        if cl.get("jar_copy_removed") not in (True, None):
            problems.append("the private jar copy was not removed (%s)" % cl.get("jar_copy_removed"))
    result["cleanup_verified"] = not problems
    verdict = result.get("verdict")
    if problems:
        result["cleanup_problems"] = problems
        result["valid"] = False
        if verdict:
            verdict["valid"] = False
            verdict["sustained"] = False
            verdict["invalid_reasons"] = list(verdict.get("invalid_reasons", [])) + ["cleanup failed: " + "; ".join(problems)]
            verdict["verdict"] = "INVALID: " + "; ".join(verdict["invalid_reasons"])
    result["eligible_for_publication"] = bool(result.get("valid")) and not problems and result.get("status") == "completed"
    return problems


def summary_text(r):
    g, v = r["load"], r["verdict"]
    t, l, b = g["throughput"], g["latency_ms"], g["backlog"]
    d = r["database"]
    w = d["work_started_in_window_proxy"]
    lines = [
        "run %s [%s] on %s" % (r["run_id"], r["label"], r["system"]["name"]),
        "  verdict: %s" % v["verdict"],
        "  dataset: %s events, %s tenants, seed %s, workload %s" % (
            r["dataset"]["events"], len(r["dataset"]["tenants"]), r["dataset"]["seed"], r["dataset"]["workload_sha256"][:12]),
        "  offered %.1f/s; cohort completed %.1f/s; actually sent in window %.1f/s; completed in window %.1f/s "
        "(as expected %.1f/s) [delivery throughput]" % (
            t["offered_per_s"], t["cohort_completed_per_s"], t["sent_in_window_per_s"], t["completed_in_window_per_s"],
            t["completed_as_expected_in_window_per_s"]),
        "  backlog: start %s, end %s, max %s, slope %s/s, stable=%s" % (
            b.get("at_window_start"), b.get("at_window_end"), b.get("max_in_window"), b.get("slope_per_s"), b.get("stable")),
        "  financial operations started in window (transaction-start proxy): %.1f/s; allocations %s; payments %s; invoices %s" % (
            w["financial_operations_started_per_s_proxy"], w["allocations"], w["payments"], w["invoices"]),
        "  HTTP latency of the window's arrival cohort, from send (ms): p50 %s p95 %s p99 %s max %s" % tuple(
            l["service_cohort"].get(k) for k in ("p50", "p95", "p99", "max")),
        "  from scheduled arrival (ms):  p50 %s p95 %s p99 %s max %s" % tuple(
            l["scheduled_cohort"].get(k) for k in ("p50", "p95", "p99", "max")),
        "  accounting: %s" % g["delivery_accounting"]["accounting"],
        "  drain: %ss after the last arrival (generator %ss + database %ss); outstanding at end: %s" % (
            r["drain"]["total_after_last_arrival_s"], g["timing"]["drain_after_last_arrival_s"], r["drain"]["seconds"],
            r["drain"]["final"]),
        "  correctness: dashboard differences %s; java findings %s" % (
            r["correctness"]["dashboard_differences"], r["correctness"]["java_total_findings"]),
        "  cleanup verified: %s; eligible for publication: %s" % (r.get("cleanup_verified"), r.get("eligible_for_publication")),
    ]
    return "\n".join(lines)
