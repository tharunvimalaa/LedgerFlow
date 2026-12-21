"""Verdicts. A benchmark result is VALID only if every correctness check passed AND the environment was cleaned up
and verified gone; otherwise nothing in it may be quoted as performance. SUSTAINED additionally requires that the
offered rate really was offered and served and that the backlog was stable."""

from . import kafkacheck, progress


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
    reasons.extend(_host_reasons(result))
    reasons.extend(_steady_state_reasons(result))
    reasons.extend(_progress_reasons(result))
    d = result.get("distributed")
    if d:
        reasons.extend(_distributed_reasons(d, result["drain"]))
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
    if d:
        notes.extend(_distributed_notes(d, result.get("progress") or {}))
    sustained = valid and not notes
    return {"valid": valid, "invalid_reasons": reasons, "sustained": sustained, "not_sustained_because": notes,
            "verdict": ("INVALID: " + "; ".join(reasons)) if reasons else
                       ("VALID, sustained" if sustained else "VALID, not sustained: " + "; ".join(notes))}


def _host_reasons(result):
    host = result.get("host") or {}
    out = []
    events = host.get("sleep_events")
    if events:
        # Any of Sleep, Wake or DarkWake means the host left (or was leaving) full operation during the trial.
        by_type = {}
        for e in events:
            by_type[e.get("type")] = by_type.get(e.get("type"), 0) + 1
        out.append("the host slept or woke during the trial (power log: %s; first: %s %s)"
                   % (", ".join("%d %s" % (n, t) for t, n in sorted(by_type.items())), events[0].get("type"),
                      events[0].get("detail")))
    if host.get("required"):
        if host.get("problems"):
            out.append("host conditions not met at the start: " + "; ".join(host["problems"]))
        if "problems_at_end" not in host:
            out.append("host conditions were not checked at the end of the trial")
        elif host.get("problems_at_end"):
            out.append("host conditions not met at the end: " + "; ".join(host["problems_at_end"]))
        if events is None:
            out.append("the power log could not be read, so a host sleep or wake cannot be ruled out")
    return out


def _progress_reasons(result):
    """A headline (`benchmark`) result quotes committed-state throughput, so its samples must be usable: enough of
    them, no long gap, both window boundaries tightly bracketed, almost no failed query (progress.usability_problems).
    Recomputed from the recorded observer summary."""
    if result.get("kind") != "benchmark":
        return []
    p = result.get("progress")
    if not p:
        return ["no committed-state observation was recorded, so committed throughput cannot be reported"]
    problems = progress.usability_problems(p.get("observer"))
    eff = p.get("unique_financial_effects_committed_in_window") or {}
    if not eff.get("available"):
        problems.append("committed effects in the window unavailable (%s)" % eff.get("reason"))
    return ["committed-state samples not usable for a headline result: " + "; ".join(problems)] if problems else []


def _steady_state_reasons(result):
    """The 2H protocol measures past the startup transient (1H.1 section 5): the first autoanalyze of `allocations`
    must be observed before the measurement window starts."""
    proto = result.get("protocol") or {}
    if not proto.get("require_steady_state"):
        return []
    fa = ((result.get("progress") or {}).get("first_autoanalyze") or {}).get("allocations")
    if not fa or fa.get("before_window") is not True:
        return ["the measurement window did not start after the first autoanalyze of allocations (%s): the trial "
                "measured the startup transient, which the protocol excludes" % (fa or "never observed")]
    return []


def _distributed_reasons(d, drain):
    out = []
    if d.get("components_exited"):
        out.append("components exited during the trial: %s" % ", ".join(d["components_exited"]))
    if drain.get("blocked_by") and drain.get("blocked_by") != "timeout":
        out.append("the drain was blocked: %s" % drain["blocked_by"])
    cov = d.get("coverage") or {}
    if cov.get("coverage_findings"):
        out.append("notification coverage incomplete: %s" % "; ".join(cov["coverage_findings"][:5]))
    if cov.get("parked"):
        out.append("%d notifications were parked (unexpected in an ordinary performance trial)" % cov["parked"])
    if cov.get("quarantined"):
        out.append("%d notifications were quarantined (unexpected in an ordinary performance trial)" % cov["quarantined"])
    # Recomputed from the recorded sample, so the verdict does not trust a stored conclusion.
    problems = kafkacheck.final_offsets_problems(d.get("kafka_final"), (d.get("kafka") or {}).get("topic_ids_at_creation"))
    if problems:
        out.append("Kafka offsets were not drained and verified (%d problems: %s)" % (
            len(problems), "; ".join(problems[:4])))
    audit = d.get("sweeper_audit") or {}
    if audit.get("ran") and not audit.get("clean"):
        out.append("the post-drain sweeper audit found work the Kafka path had not completed (%s)" % audit.get("stats"))
    if d.get("sweeper_role") == "audit" and not audit.get("ran"):
        out.append("the post-drain sweeper audit did not run (%s)" % audit.get("skipped", "unknown"))
    return out


def _distributed_notes(d, progress):
    notes = []
    cov = d.get("coverage") or {}
    if cov.get("retry_attempts"):
        notes.append("notifications needed retries (%s attempts: %s)" % (cov["retry_attempts"],
                                                                        cov.get("retry_attempts_by_category")))
    e2e = progress.get("end_to_end_backlog") or {}
    if not e2e.get("stable"):
        notes.append("the end-to-end backlog (accepted minus completed notifications) was not stable (%s)" % (
            e2e.get("reason") or "growth %s, slope %s/s, allowance %s" % (e2e.get("growth_over_window"),
                                                                         e2e.get("slope_per_s"), e2e.get("allowance"))))
    acc, done = progress.get("notifications_accepted_in_window") or {}, progress.get("notifications_completed_in_window") or {}
    if acc.get("available") and done.get("available") and done["per_s"] < 0.98 * acc["per_s"]:
        notes.append("notifications completed %.1f/s in the window < 98%% of accepted %.1f/s" % (done["per_s"], acc["per_s"]))
    if d.get("sweeper_role") == "concurrent":
        notes.append("the sweeper ran concurrently (production composition): some reconciliation may not have come "
                     "through Kafka; exploratory only")
    return notes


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
        for name, rec in sorted(((api.get("pipeline") or {}) if isinstance(api, dict) else {}).items()):
            if not isinstance(rec, dict) or rec.get("stopped") is not True:
                problems.append("process %s was not confirmed stopped (%s)" % (name, rec))
        if cl.get("jar_copy_removed") not in (True, None):
            problems.append("the private jar copy was not removed (%s)" % cl.get("jar_copy_removed"))
        for name, rep in sorted((cl.get("other_disposables") or {}).items()):
            if not isinstance(rep, dict) or rep.get("verified_gone") is not True:
                problems.append("benchmark %s container/volume not verified removed (%s)" % (
                    name, rep.get("error") if isinstance(rep, dict) else rep))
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
        "  drain: %ss after the last arrival (generator %ss + %s %ss); outstanding at end: %s" % (
            r["drain"]["total_after_last_arrival_s"], g["timing"]["drain_after_last_arrival_s"],
            "pipeline (outbox, Kafka, workers)" if r.get("distributed") is not None else "database",
            r["drain"]["seconds"], r["drain"]["final"]),
        "  correctness: dashboard differences %s; java findings %s" % (
            r["correctness"]["dashboard_differences"], r["correctness"]["java_total_findings"]),
    ] + _progress_lines(r) + [
        "  cleanup verified: %s; eligible for publication: %s" % (r.get("cleanup_verified"), r.get("eligible_for_publication")),
    ]
    return "\n".join(lines)


def _r(v):
    return round(v, 1) if isinstance(v, float) else v


def _progress_lines(r):
    p = r.get("progress") or {}
    lines = []
    eff = p.get("unique_financial_effects_committed_in_window") or {}
    if eff.get("available"):
        lines.append("  durable financial effects committed in window (observed): %.1f/s (bounds %s)" % (
            eff["per_s"], eff["per_s_bounds"]))
        parts = []
        for key in ("invoices", "payments", "allocations"):
            c = p.get(key + "_committed_in_window") or {}
            if c.get("available"):
                parts.append("%s %.1f/s %s" % (key, c["per_s"], c["per_s_bounds"]))
        if parts:
            lines.append("    of which: " + "; ".join(parts))
    obs = p.get("observer") or {}
    if obs:
        lines.append("  committed-state observer: %s samples in window (coverage %s), max gap %ss, rtt p95 %sms, "
                     "database %sms p95, busy %s of the run; usable: %s" % (
                         obs.get("samples_in_window"), obs.get("window_coverage"), obs.get("gap_max_in_window_s"),
                         (obs.get("rtt_ms") or {}).get("p95"), (obs.get("server_ms") or {}).get("p95"),
                         (obs.get("overhead") or {}).get("host_busy_fraction"),
                         "yes" if not obs.get("usability_problems") else "; ".join(obs["usability_problems"])))
    done = p.get("notifications_completed_in_window") or {}
    if done.get("available"):
        e2e = p.get("end_to_end_backlog") or {}
        lines.append("  notifications completed in window (observed): %.1f/s; end-to-end backlog start %s end %s "
                     "max %s slope %s/s stable=%s" % (done["per_s"], _r(e2e.get("at_window_start")), _r(e2e.get("at_window_end")),
                                                      e2e.get("max_in_window"), e2e.get("slope_per_s"), e2e.get("stable")))
    d = r.get("distributed") or {}
    if d:
        k = d.get("kafka_final") or {}
        a = d.get("sweeper_audit") or {}
        lines.append("  distributed: replicas %s; final Kafka lag %s; sweeper %s (audit clean=%s); parked %s; quarantined %s"
                     % (d.get("replicas"), k.get("lag_total"), d.get("sweeper_role"), a.get("clean"),
                        (d.get("coverage") or {}).get("parked"), (d.get("coverage") or {}).get("quarantined")))
    res = ((r.get("resources") or {}).get("during_measurement_window") or {})
    if isinstance(res.get("sut_cpu_cores"), dict):
        lines.append("  whole system under test in window: CPU %.2f cores mean (max %.2f); memory max %.0f MiB" % (
            res["sut_cpu_cores"]["mean"], res["sut_cpu_cores"]["max"], res["sut_memory_bytes"]["max"] / 2 ** 20))
    return lines
