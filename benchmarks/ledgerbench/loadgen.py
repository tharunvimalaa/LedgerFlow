"""Constant-arrival-rate (open-loop) load generator over a LedgerSim dataset.

Arrival i of the dataset is *scheduled* at start + i / rate, whatever the system does. A request is never
postponed because an earlier one is slow, and its latency is measured from its scheduled time as well as from
its actual send time. That is the difference between an open-loop and a closed-loop tool, and it is what
avoids coordinated omission: a stalled server makes later arrivals *wait*, and the wait is charged to them.

Order and ground truth. A scenario's events must reach the system in dataset order, or LedgerSim's sequential
expectation no longer holds. Each scenario is therefore owned by one worker (scenario % workers), as in keyed
replay; workers run concurrently. A worker that is busy delays only the arrivals queued behind it, and that
delay is measured (`dispatch_lag`, `scheduled latency`).

Bounds. In-flight requests: one per worker. Queued arrivals: at most `max_backlog` in all. Memory: a fixed-size
histogram per metric, a per-second counter array, and a shed list capped at `max_shed`. If an arrival finds its
worker queue full it is SHED, not silently dropped and not buffered without bound: it is recorded, and so is
every later arrival of its scenario (to keep order). Shed events are delivered after the measured run, in the
catch-up phase, so the dataset still completes and can be verified; the run is flagged saturated. If more than
`max_shed` events would be shed, the run is aborted as invalid.

Deadline. `max_run_s` is a wall-clock bound measured from the first scheduled arrival and enforced in every phase:
while scheduling (sleeps are sliced), while the queues drain and during catch-up (no unbounded `Queue.join`). When it
passes, the run is aborted: workers stop sending and discard what is queued, and only requests already on the wire
can still finish, bounded by the request timeout. The result says so (`deadline.exceeded`) and is incomplete.
A worker that raises, or cannot create its client, aborts the run too, but keeps consuming its queue so nothing blocks.

Cohorts. "Measurement cohort" = arrivals whose scheduled index falls in the measurement window. "In the window" =
by the actual time a request was sent or completed. They differ whenever the system lags, and both are reported.

Backlog. Sampled every `BACKLOG_SAMPLE_S`: arrivals enqueued minus requests finished (queued plus in flight). Shed
arrivals are counted separately. See `backlog` in the result for the boundary values and the trend.
"""

import json
import queue
import threading
import time
from collections import Counter

from ledgersim.replay import Client, Stats, _path

from .histogram import LatencyHistogram

WARMUP, MEASURE, TAIL, CATCHUP = "warmup", "measure", "tail", "catchup"
BACKLOG_SAMPLE_S = 0.25
MAX_BACKLOG_SERIES = 2000
POLL_S = 0.02


class LoadConfig:
    def __init__(self, rate, warmup_s, duration_s, workers=16, max_backlog=2000, max_shed=100000, retries=0,
                 backoff=0.2, timeout=30.0, max_problems=50, max_run_s=None, processing="synchronous"):
        if rate <= 0 or warmup_s < 0 or duration_s <= 0 or not 1 <= workers <= 256 or max_backlog < workers:
            raise ValueError("rate > 0, warmup >= 0, duration > 0, 1 <= workers <= 256, max_backlog >= workers")
        self.rate, self.warmup_s, self.duration_s = float(rate), float(warmup_s), float(duration_s)
        self.workers, self.max_backlog, self.max_shed = workers, max_backlog, max_shed
        self.retries, self.backoff, self.timeout, self.max_problems = retries, backoff, timeout, max_problems
        self.warmup_n = int(round(self.rate * self.warmup_s))
        self.measure_n = int(round(self.rate * self.duration_s))
        if max_run_s is not None and max_run_s <= 0:
            raise ValueError("max_run_s must be positive")
        self.max_run_s = max_run_s                      # None: run_load derives schedule length + a grace period
        if processing not in ("synchronous", "asynchronous"):
            raise ValueError("processing must be synchronous or asynchronous")
        # How each response is judged against expected.jsonl: asynchronous requires DEFERRED reconciliation and
        # exact ingestion (LedgerSim's classifier, Stage 2C.1).
        self.processing = processing

    def phase(self, i):
        if i < self.warmup_n:
            return WARMUP
        return MEASURE if i < self.warmup_n + self.measure_n else TAIL

    def as_dict(self):
        return {k: getattr(self, k) for k in ("rate", "warmup_s", "duration_s", "workers", "max_backlog", "max_shed",
                                              "retries", "backoff", "timeout", "max_problems", "warmup_n", "measure_n", "max_run_s",
                                              "processing")}


class _Item:
    __slots__ = ("i", "ev", "exp", "due", "phase", "body")

    def __init__(self, i, ev, exp, due, phase):
        self.i, self.ev, self.exp, self.due, self.phase = i, ev, exp, due, phase
        self.body = None


class _WorkerStats:
    """Written by one worker thread only; merged after the workers have stopped, so no locking is needed."""

    def __init__(self, cfg):
        self.stats = Stats(processing=cfg.processing)          # correctness accounting of every delivery
        self.service = {p: LatencyHistogram() for p in (WARMUP, MEASURE, TAIL, CATCHUP)}
        self.scheduled = {p: LatencyHistogram() for p in (WARMUP, MEASURE, TAIL, CATCHUP)}
        self.dispatch_lag = {p: LatencyHistogram() for p in (WARMUP, MEASURE, TAIL, CATCHUP)}
        self.cohort_sent = Counter()                           # by the arrival's phase
        self.cohort_completed = Counter()
        self.sent_in_window = 0                                # by the actual send time
        self.completed_in_window = 0                           # by the actual completion time
        self.ok_in_window = 0
        self.bad_in_window = 0
        self.completions_per_s = Counter()                     # second since start -> completions (any phase)
        self.http_status_measure = Counter()
        self.done = 0                                          # items finished or discarded (backlog accounting)
        self.first_completion = None
        self.last_completion = None


def backlog_summary(samples, window_start, window_end, workers, measure_n, rate):
    """Boundary values and trend of the backlog (queued + in flight) over the measurement window.

    `samples` is [(t_seconds_since_start, backlog, shed_so_far)]. A value "at" a boundary is the last sample at or
    before it. Growth is the mean of the last tenth of the window minus the mean of the first tenth. The backlog is
    STABLE if neither that growth nor the fitted slope times the window exceeds an allowance of max(workers, 0.5% of
    the window's arrivals); that allowance is about one full set of in-flight requests."""
    out = {"sample_interval_s": BACKLOG_SAMPLE_S, "samples": len(samples)}
    inside = [x for x in samples if window_start <= x[0] < window_end]
    if len(inside) < 4:
        return dict(out, stable=False, reason="too few samples in the measurement window (%d)" % len(inside))

    def at(t):
        prior = [x for x in samples if x[0] <= t]
        return prior[-1][1] if prior else 0
    n = len(inside)
    k = max(1, n // 10)
    first = sum(x[1] for x in inside[:k]) / k
    last = sum(x[1] for x in inside[-k:]) / k
    mt = sum(x[0] for x in inside) / n
    mb = sum(x[1] for x in inside) / n
    var = sum((x[0] - mt) ** 2 for x in inside)
    slope = sum((x[0] - mt) * (x[1] - mb) for x in inside) / var if var else 0.0
    window = window_end - window_start
    allowance = max(workers, 0.005 * measure_n)
    growth = last - first
    stable = growth <= allowance and slope * window <= allowance
    out.update({"at_window_start": at(window_start), "at_window_end": at(window_end),
                "max_in_window": max(x[1] for x in inside), "mean_in_window": round(mb, 2),
                "mean_first_tenth": round(first, 2), "mean_last_tenth": round(last, 2),
                "growth_over_window": round(growth, 2), "slope_per_s": round(slope, 3),
                "allowance": allowance, "stable": stable,
                "criterion": "growth and slope x window must not exceed max(workers, 0.5% of window arrivals)",
                "shed_at_window_end": next((x[2] for x in reversed(inside)), 0)})
    return out


def run_load(pairs, total, cfg, base_host, base_port, on_start=None, time_fn=time.monotonic, sleep_fn=time.sleep,
             client_factory=None):
    """Deliver `pairs` (event, expectation) at cfg.rate and return a result dict. `total` is the dataset size."""
    client_factory = client_factory or (lambda: Client(base_host, base_port, cfg.timeout, cfg.retries, cfg.backoff))
    per_queue = max(1, cfg.max_backlog // cfg.workers)
    queues = [queue.Queue(maxsize=per_queue) for _ in range(cfg.workers)]
    stats = [_WorkerStats(cfg) for _ in range(cfg.workers)]
    abort = threading.Event()
    problems = [0]
    problems_lock = threading.Lock()
    errors = []                                        # unexpected exceptions in workers or the scheduler (capped)
    t0_box = []
    max_run = cfg.max_run_s if cfg.max_run_s is not None else total / cfg.rate + 120.0
    state = {"deadline_exceeded": False, "deadline_phase": None, "stuck_workers": 0}

    def fail(where, exc):
        with problems_lock:
            if len(errors) < 20:
                errors.append("%s: %s: %s" % (where, type(exc).__name__, str(exc)[:200]))
        abort.set()

    def work(w):
        st = stats[w]
        client = None
        try:
            client = client_factory()
        except Exception as e:                         # no client: still consume the queue so nothing blocks
            fail("worker %d start" % w, e)
        try:
            while True:
                item = queues[w].get()
                try:
                    if item is None:
                        return
                    st.done += 1
                    if abort.is_set() or client is None:
                        continue                        # abort: stop sending and discard, never block the scheduler
                    try:
                        _deliver(w, st, client, item)
                    except Exception as e:             # a bug or an unexpected failure must abort, not hang
                        fail("worker %d" % w, e)
                finally:
                    queues[w].task_done()
        finally:
            if client is not None:
                try:
                    client.close()
                except Exception:
                    pass

    def _deliver(w, st, client, item):
        body = json.dumps(item.ev["body"]).encode("utf-8")
        ts = time_fn()
        reply = client.send("POST", _path(item.ev), item.ev["tenant"], body)
        te = time_fn()
        p = item.phase
        t0 = t0_box[0]
        w_start = t0 + cfg.warmup_n / cfg.rate
        w_end = w_start + cfg.measure_n / cfg.rate
        st.cohort_sent[p] += 1
        st.cohort_completed[p] += 1
        if w_start <= ts < w_end:
            st.sent_in_window += 1
        st.service[p].record(te - ts)
        st.scheduled[p].record(te - item.due)
        st.dispatch_lag[p].record(ts - item.due)
        cls = st.stats.record(item.ev, item.exp, reply)
        st.completions_per_s[int(te - t0)] += 1
        if st.first_completion is None:
            st.first_completion = te
        st.last_completion = te
        if w_start <= te < w_end:
            st.completed_in_window += 1
            if cls in ("ok", "expected_conflict"):
                st.ok_in_window += 1
            else:
                st.bad_in_window += 1
        if p == MEASURE:
            st.http_status_measure[str(reply.status)] += 1
        if cls in ("mismatch", "unexpected_failure"):
            with problems_lock:
                problems[0] += 1
                if problems[0] > cfg.max_problems:
                    abort.set()

    threads = [threading.Thread(target=work, args=(w,), name="bench-worker-%d" % w, daemon=True)
               for w in range(cfg.workers)]
    for t in threads:
        t.start()

    sched_lag = LatencyHistogram()              # scheduler's own lateness: enqueue time - due time
    shed = []                                   # (i, ev, exp, phase) in dataset order
    shed_scenarios = set()
    shed_in_window = 0
    shed_total = 0
    enqueued = [0]
    arrivals = Counter()
    overloaded_abort = False
    t0 = time_fn() + 0.25
    t0_box.append(t0)
    deadline_at = t0 + max_run
    wall_start = time.time()

    # Backlog sampler: queued + in flight = enqueued - finished.
    series = []
    sampler_stop = threading.Event()

    def sample_backlog():
        while not sampler_stop.is_set():
            now = time_fn()
            if now >= t0:
                series.append((now - t0, enqueued[0] - sum(st.done for st in stats), shed_total))
            sampler_stop.wait(BACKLOG_SAMPLE_S)
    sampler = threading.Thread(target=sample_backlog, name="bench-backlog", daemon=True)
    sampler.start()

    def past_deadline(phase):
        if time_fn() > deadline_at and not state["deadline_exceeded"]:
            state.update(deadline_exceeded=True, deadline_phase=phase)
            abort.set()
        return state["deadline_exceeded"]

    def wait_idle(phase):
        """Wait for every queue to be fully processed, but never past the deadline (no unbounded Queue.join)."""
        while any(q.unfinished_tasks for q in queues):
            if past_deadline(phase):
                break
            time.sleep(POLL_S)
        if abort.is_set():                              # aborted: workers discard queued items; wait for the in-flight
            grace_end = time_fn() + cfg.timeout + 5
            while any(q.unfinished_tasks for q in queues) and time_fn() < grace_end:
                time.sleep(POLL_S)
            state["stuck_workers"] = sum(1 for q in queues if q.unfinished_tasks)

    scheduled_n = 0
    t_last_arrival = t0
    catchup_n = 0
    t_queues_empty = t_done = t0
    try:
        if on_start:
            on_start(t0)
        for i, (ev, exp) in enumerate(pairs):
            if abort.is_set() or past_deadline("scheduling"):
                break
            due = t0 + i / cfg.rate
            while True:                                 # sliced sleep: notices an abort or the deadline within 0.2 s
                now = time_fn()
                if due <= now or abort.is_set() or past_deadline("scheduling"):
                    break
                sleep_fn(min(due - now, 0.2))
            if abort.is_set():
                break
            now = time_fn()
            item = _Item(i, ev, exp, due, cfg.phase(i))
            scheduled_n += 1
            arrivals[item.phase] += 1
            sched_lag.record(max(0.0, now - due))
            scen = ev["scenario"]
            q = queues[scen % cfg.workers]
            if scen in shed_scenarios:
                shed.append((i, ev, exp, item.phase))
            else:
                try:
                    q.put_nowait(item)
                    enqueued[0] += 1
                except queue.Full:
                    shed_scenarios.add(scen)
                    shed.append((i, ev, exp, item.phase))
            if shed and shed[-1][0] == i:
                shed_total += 1
                if item.phase == MEASURE:
                    shed_in_window += 1
                if shed_total > cfg.max_shed:
                    overloaded_abort = True
                    abort.set()
                    break
        t_last_arrival = time_fn()
        wait_idle("queue drain")
        t_queues_empty = time_fn()
        # Catch-up: deliver the shed arrivals (unmeasured, in dataset order per scenario) so the dataset completes.
        if shed and not abort.is_set():
            for i, ev, exp, _phase in shed:
                item = _Item(i, ev, exp, time_fn(), CATCHUP)
                q = queues[ev["scenario"] % cfg.workers]
                while not abort.is_set() and not past_deadline("catch-up"):
                    try:
                        q.put(item, timeout=0.1)
                        enqueued[0] += 1
                        catchup_n += 1
                        break
                    except queue.Full:
                        continue
                if abort.is_set():
                    break
            wait_idle("catch-up")
    except Exception as e:                              # e.g. the dataset iterator failed
        fail("scheduler", e)
        wait_idle("error shutdown")
    finally:
        t_done = time_fn()
        sampler_stop.set()
        # Stop the workers: sentinels go in with a bound, because a dead or stuck worker must not hang the run.
        for q in queues:
            end = time_fn() + 2.0
            while time_fn() < end:
                try:
                    q.put(None, timeout=0.1)
                    break
                except queue.Full:
                    abort.set()
        for t in threads:
            t.join(timeout=2.0 if abort.is_set() else cfg.timeout + 5)
        sampler.join(timeout=2.0)

    merged = Stats(processing=cfg.processing)
    hist = {m: {p: LatencyHistogram() for p in (WARMUP, MEASURE, TAIL, CATCHUP)}
            for m in ("service", "scheduled", "dispatch_lag")}
    cohort_sent, cohort_completed = Counter(), Counter()
    sent_window = in_window = ok_window = bad_window = 0
    per_s = Counter()
    status_measure = Counter()
    for st in stats:
        merged.merge(st.stats)
        for p in (WARMUP, MEASURE, TAIL, CATCHUP):
            hist["service"][p].merge(st.service[p])
            hist["scheduled"][p].merge(st.scheduled[p])
            hist["dispatch_lag"][p].merge(st.dispatch_lag[p])
        cohort_sent.update(st.cohort_sent)
        cohort_completed.update(st.cohort_completed)
        sent_window += st.sent_in_window
        in_window += st.completed_in_window
        ok_window += st.ok_in_window
        bad_window += st.bad_in_window
        per_s.update(st.completions_per_s)
        status_measure.update(st.http_status_measure)
    delivered = sum(cohort_completed.values())
    window_s = cfg.measure_n / cfg.rate
    svc, sch, lag = (hist["service"][MEASURE].summary_ms(), hist["scheduled"][MEASURE].summary_ms(),
                     hist["dispatch_lag"][MEASURE].summary_ms())
    # Coordinated-omission evidence. A closed-loop tool would report `service`; the open-loop figure charges the
    # wait of late arrivals. `generator_lag` is the scheduler's own lateness: if it is large the *generator* is the
    # bottleneck and the offered rate was not really offered.
    co = {
        "method": "open-loop: latency measured from the scheduled arrival time as well as from the actual send time",
        "naive_closed_loop_p99_ms": svc.get("p99"),
        "corrected_scheduled_p99_ms": sch.get("p99"),
        "understatement_factor_p99": (round(sch["p99"] / svc["p99"], 2) if svc.get("p99") else None),
        "generator_lag_ms": sched_lag.summary_ms(),
        "generator_lag_warning": bool(sched_lag.count and (sched_lag.percentile(99) > 0.010 or sched_lag.max > 0.100)),
    }
    ws = cfg.warmup_n / cfg.rate
    backlog = backlog_summary(series, ws, ws + window_s, cfg.workers, cfg.measure_n, cfg.rate)
    if len(series) > MAX_BACKLOG_SERIES:
        step = -(-len(series) // MAX_BACKLOG_SERIES)
        shown = series[::step]
    else:
        shown = series
    backlog["series"] = [[round(t, 2), b, sh] for t, b, sh in shown]
    backlog["series_downsampled_by"] = (-(-len(series) // MAX_BACKLOG_SERIES)) if len(series) > MAX_BACKLOG_SERIES else 1
    backlog["window_seconds"] = [round(ws, 3), round(ws + window_s, 3)]
    return {
        "config": cfg.as_dict(),
        "events_in_dataset": total,
        "arrivals": {"scheduled": scheduled_n, **{p: arrivals[p] for p in (WARMUP, MEASURE, TAIL)}},
        "delivered": {"total": delivered, "by_phase": {p: cohort_completed[p] for p in (WARMUP, MEASURE, TAIL, CATCHUP)}},
        "complete": delivered == total and not abort.is_set() and not errors,
        "aborted": abort.is_set(),
        "aborted_for_overload": overloaded_abort,
        "deadline": {"max_run_s": round(max_run, 3), "exceeded": state["deadline_exceeded"],
                     "exceeded_during": state["deadline_phase"], "stuck_workers_after_grace": state["stuck_workers"],
                     "enforcement": "checked while scheduling (sliced sleeps), draining and catching up; a request already "
                                    "on the wire can outlive it by at most the request timeout"},
        "errors": errors,
        "shed": {"arrivals_shed": shed_total, "shed_in_measure_window": shed_in_window,
                 "scenarios_shed": len(shed_scenarios), "delivered_in_catchup": catchup_n,
                 "saturated": shed_total > 0},
        "backlog": backlog,
        "throughput": {
            "offered_per_s": cfg.rate,
            "cohort_arrivals_per_s": round(arrivals[MEASURE] / window_s, 3),
            "cohort_completed_per_s": round(cohort_completed[MEASURE] / window_s, 3),
            "sent_in_window_per_s": round(sent_window / window_s, 3),
            "completed_in_window_per_s": round(in_window / window_s, 3),
            "completed_as_expected_in_window_per_s": round(ok_window / window_s, 3),
            "window_seconds": window_s,
            "note": "Cohort = arrivals scheduled in the window; 'in window' = by the time the request was actually sent "
                    "or completed. They differ when the system lags. This is delivery throughput (HTTP), NOT "
                    "completed financial operations per second; see `database`.",
        },
        "latency_ms": {"service_cohort": svc, "scheduled_cohort": sch, "dispatch_lag_cohort": lag,
                       "service_warmup": hist["service"][WARMUP].summary_ms(),
                       "service_tail": hist["service"][TAIL].summary_ms(),
                       "note": "latency of the requests that belong to the measurement-window arrival cohort"},
        "coordinated_omission": co,
        "http_status_measure": dict(sorted(status_measure.items())),
        "delivery_accounting": merged.report(),
        "completions_per_second": [per_s.get(x, 0) for x in range(max(per_s) + 1)] if per_s else [],
        "timing": {"t0_epoch": wall_start + 0.25, "t0_to_last_arrival_s": round(t_last_arrival - t0, 3),
                   "queues_empty_after_s": round(t_queues_empty - t0, 3),
                   "dispatch_complete_after_s": round(t_done - t0, 3),
                   "drain_after_last_arrival_s": round(t_done - t_last_arrival, 3),
                   "elapsed_s": round(t_done - t0, 3), "t0_monotonic": t0},
    }
