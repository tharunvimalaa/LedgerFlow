"""Streaming dataset generation: scenarios -> bounded reorder buffer -> oracle -> JSONL files.

Memory is bounded by the reorder window and the largest scenario, not by the event count:
  * scenarios are generated lazily, one at a time;
  * the reorder buffer is a heap that never holds more than ``reorder_window + 1`` events;
  * a scenario's oracle state is dropped as soon as its last event has been delivered;
  * output is written through a small buffer while the SHA-256 is updated incrementally.
"""

import hashlib
import heapq
import json
import os
from pathlib import Path

from . import FORMAT_VERSION, GENERATOR_NAME, GENERATOR_VERSION
from .config import ConfigError
from .oracle import Oracle
from .rng import STREAM_JITTER, Rng, mix
from .scenarios import LABELS, TAIL_KINDS, Tables, build_scenario

EVENTS_FILE = "events.jsonl"
EXPECTED_FILE = "expected.jsonl"
TRUTH_FILE = "truth.json"
MANIFEST_FILE = "manifest.json"
OWN_FILES = (EVENTS_FILE, EXPECTED_FILE, TRUTH_FILE, MANIFEST_FILE)

_FLUSH_BYTES = 1 << 20


class HashedFile:
    """Append-only binary file with an incrementally computed SHA-256, written in large chunks."""

    def __init__(self, path):
        self._f = open(path, "wb")
        self._h = hashlib.sha256()
        self._chunks = []
        self._pending = 0
        self.lines = 0
        self.bytes = 0

    def write_line(self, text):
        data = text.encode("utf-8") + b"\n"
        self._chunks.append(data)
        self._pending += len(data)
        self.lines += 1
        self.bytes += len(data)
        if self._pending >= _FLUSH_BYTES:
            self._flush()

    def _flush(self):
        blob = b"".join(self._chunks)
        self._f.write(blob)
        self._h.update(blob)
        self._chunks.clear()
        self._pending = 0

    def close(self):
        self._flush()
        self._f.close()
        return {"sha256": self._h.hexdigest(), "bytes": self.bytes, "lines": self.lines}


def _dumps(obj):
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=True)


def scenarios(tables, total_events):
    """Scenarios in index order; the last ones are 1-event scenarios so the count is exact."""
    generated = index = 0
    while generated < total_events:
        scenario = build_scenario(tables, index)
        if generated + len(scenario.events) > total_events:
            scenario = build_scenario(tables, index, anomalies=False, kind=TAIL_KINDS[index % 2])
        generated += len(scenario.events)
        index += 1
        yield scenario


def delivery_order(cfg, scenario_iter, on_scenario, stats):
    """Yield events in delivery order through a bounded reorder buffer.

    An event generated at position g is released no earlier than g and no later than g + window.
    A duplicate or conflicting variant is never released before its original, so injected anomalies
    stay anomalies (the original always wins); everything else may be reordered, including payments
    arriving before their invoice. The heap holds only events whose release is still in the future,
    so it never exceeds window + 1 events.
    """
    window = cfg.reorder_window
    heap = []
    gen = 0
    for scenario in scenario_iter:
        on_scenario(scenario)
        for ev in scenario.events:
            jitter = Rng(mix(cfg.seed, STREAM_JITTER, gen)).below(window + 1) if window else 0
            release = gen + jitter
            if ev.after is not None and ev.after.release > release:
                release = ev.after.release
            ev.gen, ev.release = gen, release
            heapq.heappush(heap, (release, gen, ev))
            stats["peak_buffered"] = max(stats["peak_buffered"], len(heap))
            while heap and heap[0][0] <= gen:
                yield heapq.heappop(heap)[2]
            gen += 1
    while heap:
        yield heapq.heappop(heap)[2]


def prepare_output(out_dir, force):
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    present = [n for n in OWN_FILES if (out / n).exists()]
    if present and not force:
        raise ConfigError("%s already holds LedgerSim files (%s); use --force to replace them"
                          % (out, ", ".join(present)))
    for n in present:
        os.remove(out / n)
    return out


def generate(cfg, out_dir, force=False, progress=None):
    """Write events.jsonl, expected.jsonl, truth.json and manifest.json; return the manifest."""
    cfg.validate()
    out = prepare_output(out_dir, force)
    tables = Tables(cfg)
    oracle = Oracle(tables.tenants)
    events_file = HashedFile(out / EVENTS_FILE)
    expected_file = HashedFile(out / EXPECTED_FILE)

    stats = {"peak_buffered": 0}
    counts = {"scenarios": 0, "by_kind": {}, "early_scenarios": 0, "intent": {}}
    injected = dict.fromkeys(LABELS, 0)
    by_tenant = dict.fromkeys(tables.tenants, 0)
    ops = {"invoice": 0, "payment-event": 0}
    out_of_order = 0          # events delivered after an event that was generated later than they were
    newest_gen = -1
    invariants = {t: {"invoices": 0, "invoiced": 0, "payments": 0, "received": 0, "allocated": 0}
                  for t in tables.tenants}

    def on_scenario(sc):
        oracle.register(sc)
        counts["scenarios"] += 1
        counts["by_kind"][sc.kind] = counts["by_kind"].get(sc.kind, 0) + 1
        if sc.early:
            counts["early_scenarios"] += 1
        inv = invariants[sc.tenant]
        a = sc.intent["invoice"]
        if a is not None:
            inv["invoices"] += 1
            inv["invoiced"] += a
        matchable = 0
        for amount, ok in sc.intent["payments"]:
            inv["payments"] += 1
            inv["received"] += amount
            if ok:
                matchable += amount
        if a is not None:
            inv["allocated"] += min(a, matchable)

    seq = 0
    try:
        for ev in delivery_order(cfg, scenarios(tables, cfg.events), on_scenario, stats):
            seq += 1
            if ev.gen < newest_gen:
                out_of_order += 1
            else:
                newest_gen = ev.gen
            expected = oracle.deliver(ev)
            ops[ev.op] += 1
            by_tenant[ev.tenant] += 1
            if ev.injected:
                injected[ev.injected] += 1
            events_file.write_line(_dumps({"seq": seq, "tenant": ev.tenant, "scenario": ev.scenario, "op": ev.op,
                                           "injected": ev.injected, "body": ev.body}))
            line = {"seq": seq}
            line.update(expected)
            expected_file.write_line(_dumps(line))
            if progress and seq % progress == 0:
                print("  generated %d events" % seq, flush=True)
    except BaseException:
        events_file.close()
        expected_file.close()
        raise
    events_info = events_file.close()
    expected_info = expected_file.close()
    if oracle.open:
        raise RuntimeError("scenarios left open: generator bug")

    tenants_truth = {t: oracle.tenants[t].truth() for t in tables.tenants}
    truth = {
        "truth_version": FORMAT_VERSION,
        "money": "decimal strings of integer minor units (USD cents)",
        "basis": "sequential expectation: every delivery applied in events.jsonl line order; scenarios never "
                 "interact, so the same expectation holds when scenarios are replayed concurrently with "
                 "per-scenario order preserved",
        "tenants": tenants_truth,
        "invariants": _invariants(invariants),
    }
    truth_text = json.dumps(truth, indent=1, sort_keys=True) + "\n"
    (out / TRUTH_FILE).write_bytes(truth_text.encode("utf-8"))
    truth_info = {"sha256": hashlib.sha256(truth_text.encode("utf-8")).hexdigest(),
                  "bytes": len(truth_text.encode("utf-8")), "lines": truth_text.count("\n")}

    payments_total = sum(t["unique_business"]["payments"] for t in tenants_truth.values())
    invoices_total = sum(t["unique_business"]["invoices"] for t in tenants_truth.values())
    allocations_total = sum(t["financial_effects"]["allocation_journals"] for t in tenants_truth.values())
    manifest = {
        "format_version": FORMAT_VERSION,
        "generator": {"name": GENERATOR_NAME, "version": GENERATOR_VERSION},
        "seed": cfg.seed,
        "workload": cfg.to_dict(),
        "workload_sha256": cfg.sha256(),
        "api_contract": {"spec": "docs/api/openapi.yaml", "invoice_endpoint": "POST /v1/invoices",
                         "payment_endpoint": "POST /v1/payment-events",
                         "tenant_header": "X-LedgerFlow-Tenant", "payment_schema_version": 1},
        "tenants": tables.tenants,
        "delivery_order": "line order of events.jsonl (seq); expected.jsonl is aligned line for line",
        "counts": {
            "events": seq,
            "invoice_requests": ops["invoice"],
            "payment_events": ops["payment-event"],
            "scenarios": counts["scenarios"],
            "scenarios_by_kind": dict(sorted(counts["by_kind"].items())),
            "events_by_tenant": by_tenant,
        },
        "injected": {
            "events_by_anomaly": injected,
            "events_total": sum(injected.values()),
            "scenarios_with_payments_before_invoice": counts["early_scenarios"],
            "events_delivered_after_a_later_generated_event": out_of_order,
        },
        "expected": {
            "unique_invoices": invoices_total,
            "unique_business_payments": payments_total,
            "allocations": allocations_total,
            "note": "deliveries (counts.events) are not business payments: duplicates and conflicts are "
                    "deliveries with no new financial effect; allocations are fewer than payments "
                    "(see truth.json)",
        },
        "streaming": {"reorder_window": cfg.reorder_window, "peak_buffered_events": stats["peak_buffered"],
                      "peak_open_scenarios": oracle.peak_open},
        "files": {EVENTS_FILE: events_info, EXPECTED_FILE: expected_info, TRUTH_FILE: truth_info},
    }
    (out / MANIFEST_FILE).write_text(json.dumps(manifest, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    return manifest


def _invariants(per_tenant):
    """Order-independent quantities derived from the templates (never from the oracle)."""
    def fmt(v):
        return {k: (str(x) if k in ("invoiced", "received", "allocated", "unapplied") else x) for k, x in v.items()}

    tenants = {}
    for t, v in per_tenant.items():
        v = dict(v)
        v["unapplied"] = v["received"] - v["allocated"]
        tenants[t] = fmt(v)
    total = {k: 0 for k in ("invoices", "invoiced", "payments", "received", "allocated", "unapplied")}
    for v in per_tenant.values():
        for k in ("invoices", "invoiced", "payments", "received", "allocated"):
            total[k] += v[k]
        total["unapplied"] += v["received"] - v["allocated"]
    return {
        "rule": "invoices, invoiced, payments (unique business payments) and received are fixed by the "
                "workload; allocated per invoice = min(invoice amount, sum of unique payments that name it by "
                "(source, reference)); unapplied = received - allocated. These hold in every delivery "
                "order that delivers each original before its duplicates and conflicts. Allocation counts, "
                "which payment carries a residual, and review items for overpayment are order-dependent "
                "and are not invariants.",
        "tenants": tenants,
        "total": fmt(total),
    }
