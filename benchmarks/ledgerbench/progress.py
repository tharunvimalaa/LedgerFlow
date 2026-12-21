"""Committed-state progress observation (Stage 2H.0, ADR-0023).

Every `interval` seconds, ONE SQL statement reads, in one MVCC snapshot, how much committed state exists: invoices,
payments, allocations (each one durable financial effect with its own journal), payments still PENDING_EVALUATION,
outbox rows (accepted notifications) and those still PENDING, processed-event markers of the trial's group (completed
notifications), database connections, and each relevant table's autoanalyze counter. Rows only exist for committed
transactions, so these are observations of committed state at the sample's database time, not transaction-start
proxies. Their time resolution is the sampling interval: a figure "in the window" is given with the bounds implied by
the samples on each side of each boundary.

The statement is identical for the synchronous and the distributed system (in the synchronous system the outbox and
the markers are simply empty), so the observer's own load on the database is the same in both.
"""

import threading
import time

ANALYZED_TABLES = ("allocations", "payments", "invoices", "journal_transactions", "journal_lines", "payment_ingest",
                   "outbox", "consumer_processed_events")
MAX_SAMPLES = 20000


def progress_sql(group):
    if not group.replace(".", "").replace("-", "").replace("_", "").isalnum():
        raise ValueError("invalid group %r" % group)
    tables = ", ".join("'%s'" % t for t in ANALYZED_TABLES)
    # MATERIALIZED: the snapshot is computed first, so `server_ms` (statement start to after the snapshot, on the
    # database's clock) is the observer's own execution time on the database, reported per sample.
    return """WITH snap AS MATERIALIZED (SELECT json_build_object(
        't_db', extract(epoch FROM clock_timestamp()),
        'invoices', (SELECT count(*) FROM invoices),
        'payments', (SELECT count(*) FROM payments),
        'allocations', (SELECT count(*) FROM allocations),
        'pending_evaluation', (SELECT count(*) FROM payments WHERE reconciliation_state = 'PENDING_EVALUATION'),
        'outbox', (SELECT count(*) FROM outbox),
        'outbox_pending', (SELECT count(*) FROM outbox WHERE status = 'PENDING'),
        'markers', (SELECT count(*) FROM consumer_processed_events WHERE consumer_group = '%s'),
        'connections', (SELECT count(*) FROM pg_stat_activity WHERE datname = 'ledgerflow' AND backend_type = 'client backend'
                          AND pid <> pg_backend_pid()),
        'connections_active', (SELECT count(*) FROM pg_stat_activity WHERE datname = 'ledgerflow'
                          AND backend_type = 'client backend' AND state <> 'idle' AND pid <> pg_backend_pid()),
        'analyze', (SELECT json_object_agg(relname, json_build_object('autoanalyze_count', autoanalyze_count,
                          'last_autoanalyze', extract(epoch FROM last_autoanalyze), 'n_live_tup', n_live_tup))
                    FROM pg_stat_user_tables WHERE relname IN (%s)))::jsonb AS j)
    SELECT (j || jsonb_build_object('server_ms',
            round((extract(epoch FROM clock_timestamp() - statement_timestamp()) * 1000)::numeric, 3)))::text
    FROM snap""" % (group, tables)


class ProgressSampler:
    def __init__(self, db, group, interval=1.0, clock=time.time):
        self.db, self.group, self.interval, self.clock = db, group, interval, clock
        self.sql = progress_sql(group)
        self.samples = []
        self.errors = 0
        self.truncated = False
        self._stop = threading.Event()
        self._thread = None

    def sample_once(self):
        a = self.clock()
        try:
            d = self.db.psql_json(self.sql, timeout=15)
        except Exception:
            self.errors += 1
            return None
        b = self.clock()
        d["t"] = (a + b) / 2.0              # host epoch (midpoint of the round trip)
        d["rtt"] = round(b - a, 4)
        if len(self.samples) < MAX_SAMPLES:
            self.samples.append(d)
        else:
            self.truncated = True
        return d

    def start(self):
        self._thread = threading.Thread(target=self._loop, name="bench-progress", daemon=True)
        self._thread.start()

    def _loop(self):
        while not self._stop.is_set():
            started = time.monotonic()
            self.sample_once()
            self._stop.wait(max(0.05, self.interval - (time.monotonic() - started)))

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=30)

    def latest(self):
        return self.samples[-1] if self.samples else None


def _bracket(samples, t):
    """(last sample at or before t, first sample at or after t)."""
    before = after = None
    for s in samples:
        if s["t"] <= t:
            before = s
        if s["t"] >= t and after is None:
            after = s
    return before, after


def _value(s, key):
    if key == "effects":
        return s["invoices"] + s["payments"] + s["allocations"]
    if key == "backlog_end_to_end":
        return s["outbox"] - s["markers"]
    return s[key]


def interpolate(samples, key, t):
    before, after = _bracket(samples, t)
    if before is None or after is None:
        return None
    if after["t"] == before["t"]:
        return float(_value(before, key))
    f = (t - before["t"]) / (after["t"] - before["t"])
    return _value(before, key) + f * (_value(after, key) - _value(before, key))


def committed_in_window(samples, key, w0, w1):
    """Committed between w0 and w1 (host epoch), from monotone committed counts: an interpolated estimate and the
    bounds the samples allow (lower: from the samples inside the window; upper: from those outside it)."""
    b0, a0 = _bracket(samples, w0)
    b1, a1 = _bracket(samples, w1)
    if None in (b0, a0, b1, a1):
        return {"available": False, "reason": "no samples on both sides of both window boundaries"}
    est = interpolate(samples, key, w1) - interpolate(samples, key, w0)
    window = w1 - w0
    lower = max(0, _value(b1, key) - _value(a0, key))
    upper = _value(a1, key) - _value(b0, key)
    return {"available": True, "estimate": round(est, 1), "lower_bound": lower, "upper_bound": upper,
            "per_s": round(est / window, 3), "per_s_bounds": [round(lower / window, 3), round(upper / window, 3)],
            "boundary_resolution_s": round(max(a0["t"] - b0["t"], a1["t"] - b1["t"]), 3)}


def series_summary(samples, key, w0, w1):
    """Boundary values, max, mean and trend of a committed-state series inside the window."""
    inside = [s for s in samples if w0 <= s["t"] < w1]
    if len(inside) < 4:
        return {"available": False, "reason": "too few samples in the window (%d)" % len(inside)}
    vals = [(s["t"] - w0, _value(s, key)) for s in inside]
    n = len(vals)
    k = max(1, n // 10)
    first = sum(v for _, v in vals[:k]) / k
    last = sum(v for _, v in vals[-k:]) / k
    mt = sum(t for t, _ in vals) / n
    mv = sum(v for _, v in vals) / n
    var = sum((t - mt) ** 2 for t, _ in vals)
    slope = sum((t - mt) * (v - mv) for t, v in vals) / var if var else 0.0
    start, end = interpolate(samples, key, w0), interpolate(samples, key, w1)
    start, end = (None if v is None else round(v, 3) for v in (start, end))
    edges = [v for v in (start, end) if v is not None]
    return {"available": True, "at_window_start": start, "at_window_end": end,
            "max_in_window": max([v for _, v in vals] + edges),     # samples inside and the interpolated boundaries
            "mean_in_window": round(mv, 2), "mean_first_tenth": round(first, 2),
            "mean_last_tenth": round(last, 2), "growth_over_window": round(last - first, 2), "slope_per_s": round(slope, 3),
            "samples": n}


def stable(summary, allowance, window):
    """The 1H backlog rule applied to a committed-state backlog: neither growth nor slope x window above `allowance`."""
    if not summary.get("available"):
        return False
    return summary["growth_over_window"] <= allowance and summary["slope_per_s"] * window <= allowance


def first_autoanalyze(samples, offset):
    """For each observed table, the host epoch of its first autoanalyze (from `last_autoanalyze`, the database's own
    timestamp, converted with the measured clock offset), or None if none was observed."""
    out = {}
    for s in samples:
        for table, a in (s.get("analyze") or {}).items():
            if table in out or not a or not a.get("autoanalyze_count"):
                continue
            last = a.get("last_autoanalyze")
            out[table] = None if last is None else last - offset
    return out


def _pct(values, p):
    if not values:
        return None
    v = sorted(values)
    return v[min(len(v) - 1, max(0, int(round(p / 100.0 * len(v) + 0.5)) - 1))]


def observer_summary(samples, w0, w1, interval, errors=0, truncated=False, run_s=None):
    """How well the committed-state observer saw the window, and what it cost.

    - latency: host round trip of one snapshot (`docker exec psql`), and its database-side execution (`server_ms`);
      a sample's time is the midpoint of its round trip, so its time uncertainty is +/- rtt/2;
    - gaps: spacing of consecutive samples inside the window, and the distance from each window boundary to the
      samples on either side of it (the width of the bounds on every count "in the window");
    - overhead: the share of the run the observer spent in queries (host and database side), and the query count.
    """
    inside = [s for s in samples if w0 <= s["t"] < w1]
    times = [s["t"] for s in samples]
    gaps = [b["t"] - a["t"] for a, b in zip(inside, inside[1:])]

    def boundary(t):
        before, after = _bracket(samples, t)
        return None if before is None or after is None else round(after["t"] - before["t"], 3)

    rtt = [s["rtt"] for s in samples if isinstance(s.get("rtt"), (int, float))]
    srv = [float(s["server_ms"]) for s in samples if s.get("server_ms") is not None]
    expected = (w1 - w0) / interval if interval else None
    span = run_s if run_s else ((times[-1] - times[0]) if len(times) >= 2 else None)
    return {
        "interval_s": interval,
        "samples_total": len(samples), "samples_in_window": len(inside),
        "expected_in_window": round(expected, 1) if expected else None,
        "window_coverage": round(len(inside) / expected, 3) if expected else None,
        "errors": errors, "truncated": truncated,
        "gap_max_in_window_s": round(max(gaps), 3) if gaps else None,
        "gaps_over_2x_interval": sum(1 for g in gaps if g > 2 * interval),
        "boundary_bracket_s": {"window_start": boundary(w0), "window_end": boundary(w1)},
        "rtt_ms": {"p50": _ms(_pct(rtt, 50)), "p95": _ms(_pct(rtt, 95)), "max": _ms(max(rtt) if rtt else None)},
        "server_ms": {"p50": _pct(srv, 50), "p95": _pct(srv, 95), "max": max(srv) if srv else None,
                      "available": bool(srv)},
        "overhead": {"queries": len(samples) + errors,
                     "host_busy_fraction": round(sum(rtt) / span, 4) if span and rtt else None,
                     "database_busy_fraction": round(sum(srv) / 1000.0 / span, 4) if span and srv else None,
                     "note": "one `docker exec psql` and one snapshot statement per sample, identical for both systems; "
                             "the database part is included in the database container's measured CPU"},
    }


def _ms(seconds):
    return None if seconds is None else round(seconds * 1000.0, 1)


# Usable committed-state samples (required for `benchmark` results, ADR-0023 section 8):
MIN_WINDOW_COVERAGE = 0.9                  # at least 90% of the expected samples inside the window
MAX_GAP_INTERVALS = 3.0                    # no gap in the window longer than 3 sampling intervals
MAX_BOUNDARY_INTERVALS = 2.0               # each window boundary bracketed within 2 intervals
MAX_ERROR_FRACTION = 0.01                  # at most 1% of the queries failed


def usability_problems(obs):
    """Every reason the committed-state samples cannot support a headline figure; [] if they can."""
    if not obs:
        return ["no committed-state observation was recorded"]
    out = []
    iv = obs.get("interval_s") or 0
    if obs.get("truncated"):
        out.append("the sample buffer was truncated")
    cov = obs.get("window_coverage")
    if cov is None or cov < MIN_WINDOW_COVERAGE:
        out.append("window coverage %s < %s of the expected samples" % (cov, MIN_WINDOW_COVERAGE))
    gap = obs.get("gap_max_in_window_s")
    if gap is None or gap > MAX_GAP_INTERVALS * iv:
        out.append("largest gap in the window %ss > %s intervals" % (gap, MAX_GAP_INTERVALS))
    for side, width in (obs.get("boundary_bracket_s") or {}).items():
        if width is None or width > MAX_BOUNDARY_INTERVALS * iv:
            out.append("%s bracketed by samples %ss apart (> %s intervals, or missing)" % (side, width,
                                                                                          MAX_BOUNDARY_INTERVALS))
    q = (obs.get("overhead") or {}).get("queries") or 0
    if q == 0 or obs.get("errors", 0) > MAX_ERROR_FRACTION * q:
        out.append("%s of %s observer queries failed" % (obs.get("errors"), q))
    return out


def summarize(samples, w0, w1, offset, t0, allowance, distributed, interval=1.0, errors=0, truncated=False,
              run_s=None):
    """Everything the result keeps from the progress samples (the series itself downsampled to <= 2000 points)."""
    window = w1 - w0
    out = {"interval_samples": len(samples),
           "basis": "committed-state counts read in one snapshot per sample; resolution = the sampling interval"}
    out["observer"] = observer_summary(samples, w0, w1, interval, errors, truncated, run_s)
    out["observer"]["usability_problems"] = usability_problems(out["observer"])
    out["unique_financial_effects_committed_in_window"] = committed_in_window(samples, "effects", w0, w1)
    for key in ("invoices", "payments", "allocations"):
        out[key + "_committed_in_window"] = committed_in_window(samples, key, w0, w1)
    if distributed:
        out["notifications_accepted_in_window"] = committed_in_window(samples, "outbox", w0, w1)
        out["notifications_completed_in_window"] = committed_in_window(samples, "markers", w0, w1)
        e2e = series_summary(samples, "backlog_end_to_end", w0, w1)
        e2e["allowance"] = allowance
        e2e["stable"] = stable(e2e, allowance, window)
        out["end_to_end_backlog"] = dict(e2e, definition="outbox rows (committed acceptances) minus processed-event "
                                                         "markers of the trial's group (committed completions), one snapshot")
        out["outbox_backlog"] = series_summary(samples, "outbox_pending", w0, w1)
        done = out["notifications_completed_in_window"]
        if e2e.get("available") and done.get("available") and done["per_s"] > 0:
            out["littles_law_mean_completion_delay_s"] = {
                "estimate": round(e2e["mean_in_window"] / done["per_s"], 3),
                "basis": "mean end-to-end backlog / completion rate in the window (Little's law): an aggregate mean, "
                         "not a per-notification percentile"}
    out["pending_evaluation"] = series_summary(samples, "pending_evaluation", w0, w1)
    conns = [s["connections"] for s in samples if w0 <= s["t"] < w1]
    act = [s["connections_active"] for s in samples if w0 <= s["t"] < w1]
    out["database_connections_in_window"] = {"max": max(conns) if conns else None,
                                             "mean": round(sum(conns) / len(conns), 2) if conns else None,
                                             "active_max": max(act) if act else None,
                                             "active_mean": round(sum(act) / len(act), 2) if act else None}
    fa = first_autoanalyze(samples, offset)
    out["first_autoanalyze"] = {t: {"seconds_after_first_arrival": None if v is None else round(v - t0, 2),
                                    "before_window": None if v is None else v < w0}
                                for t, v in sorted(fa.items())}
    out["first_autoanalyze"]["_window_starts_after_first_arrival_s"] = round(w0 - t0, 2)
    step = max(1, -(-len(samples) // 2000))
    keys = ("invoices", "payments", "allocations", "pending_evaluation", "outbox", "outbox_pending", "markers",
            "connections", "connections_active")
    out["series"] = [[round(s["t"] - t0, 2)] + [s.get(k) for k in keys] for s in samples[::step]]
    out["series_columns"] = ["t_after_first_arrival_s"] + list(keys)
    return out
