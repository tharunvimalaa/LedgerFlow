"""Scenario templates: one invoice (or none) with its payments and injected anomalies.

A scenario is self-contained: every reference and event id embeds the scenario index, so scenarios
never interact. That is what makes streaming ground truth possible with bounded memory: a
scenario's expected outcome depends only on the order of its own events.

The ground truth is NOT computed here (see oracle.py). This module only records, per scenario, the
*intent* of the template, from which order-independent invariants are derived separately.
"""

import bisect
from datetime import datetime, timedelta, timezone

from .config import MIN_SUPPORTED_AMOUNT, ConfigError, parse_instant
from .rng import STREAM_SCENARIO, Rng, mix, threshold

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

LABEL_DUP_EVENT = "duplicate_event"
LABEL_DUP_PAYMENT = "duplicate_payment"
LABEL_CONFLICT_EVENT = "conflicting_event_id"
LABEL_CONFLICT_PAYMENT = "conflicting_payment_ref"
LABEL_DUP_INVOICE = "duplicate_invoice"
LABEL_CONFLICT_INVOICE = "conflicting_invoice"
LABELS = (LABEL_DUP_EVENT, LABEL_DUP_PAYMENT, LABEL_CONFLICT_EVENT, LABEL_CONFLICT_PAYMENT, LABEL_DUP_INVOICE,
          LABEL_CONFLICT_INVOICE)

# One-event scenarios used to fill an exact event count at the end of a stream.
TAIL_KINDS = ("invoice_only", "missing_ref")


def fmt_micros(micros):
    sec, us = divmod(micros, 1_000_000)
    return (_EPOCH + timedelta(seconds=sec)).strftime("%Y-%m-%dT%H:%M:%S") + ".%06dZ" % us


def to_micros(text):
    return int((parse_instant(text) - _EPOCH).total_seconds()) * 1_000_000


class Ev:
    """One delivery to the API, in generation order."""

    __slots__ = ("op", "scenario", "tenant", "body", "injected", "after", "gen", "release")

    def __init__(self, op, scenario, tenant, body, injected=None, after=None):
        self.op = op                  # "invoice" | "payment-event"
        self.scenario = scenario      # scenario index
        self.tenant = tenant
        self.body = body              # exactly the JSON request body
        self.injected = injected      # anomaly label, or None for a clean delivery
        self.after = after            # the delivery this one must follow (its original), or None
        self.gen = -1
        self.release = -1


class Scenario:
    __slots__ = ("id", "tenant", "kind", "events", "intent", "early")

    def __init__(self, sid, tenant, kind, events, intent, early):
        self.id = sid
        self.tenant = tenant
        self.kind = kind
        self.events = events
        # Template intent, independent of delivery order and of the oracle:
        # {"invoice": amount | None, "payments": [(amount, matchable)]}
        self.intent = intent
        self.early = early


class Tables:
    """Precomputed integer tables for one workload."""

    def __init__(self, cfg):
        self.cfg = cfg
        self.tenants = cfg.tenant_ids()
        n = cfg.tenants
        if cfg.distribution == "uniform":
            weights = [1] * n
        else:
            weights = [10 ** 12 // ((r + 1) ** cfg.skew) for r in range(n)]
        self.tenant_cum = _cumulative(weights)
        self.tenant_weights = weights
        self.kinds = [k for k, w in cfg.kind_weights if w > 0]
        self.kind_cum = _cumulative([w for _, w in cfg.kind_weights if w > 0])
        self.start_micros = to_micros(cfg.start)
        self.window_seconds = cfg.days * 86400
        self.t_large = threshold(cfg.large_amount_rate)
        self.t_early = threshold(cfg.early_rate)
        self.t_dup_event = threshold(cfg.duplicate_event_rate)
        self.t_dup_payment = threshold(cfg.duplicate_payment_rate)
        self.t_conf_event = threshold(cfg.conflict_event_rate)
        self.t_conf_payment = threshold(cfg.conflict_payment_rate)
        self.t_dup_invoice = threshold(cfg.duplicate_invoice_rate)
        self.t_conf_invoice = threshold(cfg.conflict_invoice_rate)
        self.t_due = threshold(0.8)
        self.t_half = threshold(0.5)

    def pick_tenant(self, rng):
        return bisect.bisect_right(self.tenant_cum, rng.below(self.tenant_cum[-1]))

    def pick_kind(self, rng):
        return self.kinds[bisect.bisect_right(self.kind_cum, rng.below(self.kind_cum[-1]))]


def _cumulative(weights):
    out, total = [], 0
    for w in weights:
        total += w
        out.append(total)
    return out


def _amount(rng, t):
    cfg = t.cfg
    if rng.chance(t.t_large):
        return rng.between((1 << 53) + 1, 1 << 62)
    u = rng.below(10 ** 6)
    return cfg.min_amount_minor + (u * u * (cfg.max_amount_minor - cfg.min_amount_minor)) // 10 ** 12


def _split(rng, total, n):
    """total as n positive integers."""
    parts, rem = [], total
    for i in range(n - 1):
        part = rng.between(1, rem - (n - 1 - i))
        parts.append(part)
        rem -= part
    parts.append(rem)
    return parts


def build_scenario(t, index, anomalies=True, kind=None):
    cfg = t.cfg
    rng = Rng(mix(cfg.seed, STREAM_SCENARIO, index))
    tenant_idx = t.pick_tenant(rng)
    tenant = t.tenants[tenant_idx]
    drawn_kind = t.pick_kind(rng)
    kind = kind or drawn_kind
    inv_src_idx = rng.below(len(cfg.invoice_sources))
    inv_source = cfg.invoice_sources[inv_src_idx]
    pay_source = cfg.payment_sources[rng.below(len(cfg.payment_sources))]
    early = rng.chance(t.t_early)
    A = _amount(rng, t)
    if A < MIN_SUPPORTED_AMOUNT:  # unreachable for a validated workload; fail loudly, never divide by zero
        raise ConfigError("invoice amount %d is below the supported minimum %d" % (A, MIN_SUPPORTED_AMOUNT))
    issued = t.start_micros + rng.below(t.window_seconds) * 1_000_000 + rng.below(1_000_000)
    due = issued + 30 * 86400 * 1_000_000 if rng.chance(t.t_due) else None
    full_payment = rng.chance(t.t_half)       # multi: installments sum to exactly the invoice
    wrong_source = rng.chance(t.t_half)       # no_invoice: right reference, wrong source

    inv_ref = "inv-%09d" % index
    has_invoice = kind not in ("missing_ref",) and not (kind == "no_invoice" and not wrong_source)
    if kind == "no_invoice" and wrong_source and len(cfg.invoice_sources) < 2:
        has_invoice = False
        wrong_source = False

    # payment specs: (amount, inv_source | None, inv_ref | None, matchable)
    specs = []
    if kind == "exact":
        specs = [(A, inv_source, inv_ref, True)]
    elif kind == "partial":
        specs = [(rng.between(1, A - 1), inv_source, inv_ref, True)]
    elif kind == "multi":
        n = rng.between(2, 4)
        total = A if full_payment else rng.between(n, A - 1)
        specs = [(p, inv_source, inv_ref, True) for p in _split(rng, total, n)]
    elif kind == "multi_over":
        n = rng.between(2, 3)
        extra = rng.between(1, max(1, A // 2))
        specs = [(p, inv_source, inv_ref, True) for p in _split(rng, A + extra, n)]
    elif kind == "overpay":
        specs = [(A + rng.between(1, max(1, A // 2)), inv_source, inv_ref, True)]
    elif kind == "missing_ref":
        specs = [(A, None, None, False)]
    elif kind == "unqualified_ref":
        specs = [(A, None, inv_ref, False)]
    elif kind == "no_invoice":
        if wrong_source:
            other = cfg.invoice_sources[(inv_src_idx + 1) % len(cfg.invoice_sources)]
            specs = [(A, other, inv_ref, False)]
        else:
            specs = [(A, inv_source, inv_ref, False)]
    elif kind == "invoice_only":
        specs = []
    else:
        raise ValueError("unknown kind " + kind)

    evs = []
    invoice_ev = None
    if has_invoice:
        body = {"source": inv_source, "external_ref": inv_ref, "amount_minor": A, "currency": "USD",
                "issued_at": fmt_micros(issued)}
        if due is not None:
            body["due_at"] = fmt_micros(due)
        invoice_ev = Ev("invoice", index, tenant, body)

    pay_evs = []
    occurred = issued
    for k, (amount, isrc, iref, _matchable) in enumerate(specs, start=1):
        occurred += (1 + rng.below(3 * 86400)) * 1_000_000 + rng.below(1_000_000)
        eid = "evt-%09d-%d" % (index, k)
        body = {"event_id": eid, "schema_version": 1, "type": "payment.received", "source": pay_source,
                "payment_ref": "pay-%09d-%d" % (index, k)}
        if isrc is not None:
            body["invoice_source"] = isrc
        if iref is not None:
            body["invoice_ref"] = iref
        body["amount_minor"] = amount
        body["currency"] = "USD"
        body["occurred_at"] = fmt_micros(occurred)
        orig = Ev("payment-event", index, tenant, body)
        group = [orig]
        if anomalies:
            if rng.chance(t.t_dup_event):
                group.append(Ev("payment-event", index, tenant, dict(body), LABEL_DUP_EVENT, orig))
            if rng.chance(t.t_dup_payment):
                b = dict(body)
                b["event_id"] = eid + "-dp"
                group.append(Ev("payment-event", index, tenant, b, LABEL_DUP_PAYMENT, orig))
            if rng.chance(t.t_conf_event):
                b = dict(body)
                b["amount_minor"] = amount + 1
                group.append(Ev("payment-event", index, tenant, b, LABEL_CONFLICT_EVENT, orig))
            if rng.chance(t.t_conf_payment):
                b = dict(body)
                b["event_id"] = eid + "-cp"
                b["amount_minor"] = amount + 1
                group.append(Ev("payment-event", index, tenant, b, LABEL_CONFLICT_PAYMENT, orig))
        pay_evs.append(group)

    inv_group = []
    if invoice_ev is not None:
        inv_group.append(invoice_ev)
        if anomalies:
            if rng.chance(t.t_dup_invoice):
                inv_group.append(Ev("invoice", index, tenant, dict(invoice_ev.body), LABEL_DUP_INVOICE, invoice_ev))
            if rng.chance(t.t_conf_invoice):
                b = dict(invoice_ev.body)
                b["amount_minor"] = A + 1
                inv_group.append(Ev("invoice", index, tenant, b, LABEL_CONFLICT_INVOICE, invoice_ev))

    is_early = early and bool(inv_group) and bool(pay_evs)
    ordered = ([e for g in pay_evs for e in g] + inv_group) if is_early else (
        inv_group + [e for g in pay_evs for e in g])
    intent = {"invoice": A if has_invoice else None, "payments": [(s[0], s[3]) for s in specs]}
    return Scenario(index, tenant, kind, ordered, intent, is_early)
