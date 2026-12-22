"""The curated demo dataset (Stage 3E.1, ADR-0029): two fictional businesses, one quarter of business-looking activity.

Unlike ``generate`` (a random scenario stream for volume), this module authors a small, readable storyline and then
runs it through the same independent ``Oracle`` and the same file formats, so ``replay`` and ``verify`` work on it
unchanged. Nothing here talks to LedgerFlow, and nothing is inserted into a database: the dataset is a list of exactly
the requests a client would send to ``POST /v1/invoices`` and ``POST /v1/payment-events``.

The two tenants (synthetic, not real companies):

* ``demo-a``: a small subscription-software vendor. Invoices come from ``billing`` (``INV-2026-0001``...), payments
  from a bank statement feed (``BNK-<date>-<n>``) and a card processor (``CH-<code>``), usually net-30.
* ``demo-b``: a hardware wholesaler. Invoices come from ``legacy-erp`` (``ERP-<n>``) until a migration to the same
  ``billing`` system in November, whose numbering starts again at ``INV-2026-0001``: both tenants therefore hold
  invoices with the SAME reference and DIFFERENT amounts, which is what tenant isolation has to survive.

The storyline covers fully paid, instalment-paid, partly paid, unpaid and overpaid invoices, payments that arrive
before their invoice, payments with no or an unqualified invoice reference, payments for invoices that do not exist,
a payment in one tenant that names (and exactly matches the amount of) an invoice that exists only in the other,
transport duplicates, re-sent bank lines, conflicting payloads and a corrected invoice.

Reproducibility: every number comes from LedgerSim's integer SplitMix64 streams keyed by (DEMO_SEED, tenant, spec),
so the bytes depend only on this file's content and the generator version. A test pins the committed copy.

``recovery.json`` is a small second batch (late payments for invoices that were still unpaid) used by the failure and
recovery walkthrough: it is delivered through the same API after the base dataset, and its end state has its own
independently computed expectation.
"""

import hashlib
import json
from datetime import datetime, timedelta, timezone

from . import FORMAT_VERSION, GENERATOR_NAME, GENERATOR_VERSION
from .config import Workload
from .generate import (EVENTS_FILE, EXPECTED_FILE, MANIFEST_FILE, TRUTH_FILE, HashedFile, _dumps, _invariants,
                       prepare_output)
from .oracle import Oracle
from .rng import Rng, mix
from .scenarios import (LABEL_CONFLICT_EVENT, LABEL_CONFLICT_INVOICE, LABEL_CONFLICT_PAYMENT, LABEL_DUP_EVENT,
                        LABEL_DUP_INVOICE, LABEL_DUP_PAYMENT, LABELS, Ev, Scenario)

DEMO_SEED = 20261201
STREAM_DEMO = 3
TENANTS = ("demo-a", "demo-b")
RECOVERY_FILE = "recovery.json"
DAY = 86400
START = datetime(2026, 10, 1, tzinfo=timezone.utc)
CUTOFF_DAY = 78                       # the base dataset ends on 2026-12-18
LATE_DAY = 80                         # recovery payments are dated 2026-12-20

BILLING, LEGACY = "billing", "legacy-erp"
BANK, CARD = "bank-feed", "card-processor"
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"

PLANS_A = [4_900, 4_900, 9_900, 14_900, 24_900, 24_900, 49_900, 119_000, 249_000, 485_000]

# (kind, count): the storyline of each tenant. Invoice-bearing kinds first, then payments with no invoice of their own.
STORY = {
    "demo-a": (("exact", 30), ("installments", 4), ("partial", 5), ("unpaid", 8), ("overdue", 2), ("overpaid", 3),
               ("early", 3), ("unqualified", 2), ("orphan", 2), ("missing", 3)),
    "demo-b": (("exact", 12), ("installments", 2), ("partial", 3), ("unpaid", 5), ("overdue", 1), ("overpaid", 1),
               ("early", 2), ("unqualified", 1), ("orphan", 1), ("missing", 1), ("cross", 2)),
}

# Anomalies attach to the n-th 'exact' scenario of a tenant (by position), so each is a clean, explainable case.
ANOMALIES = {
    "demo-a": {2: (LABEL_DUP_INVOICE,), 3: (LABEL_DUP_EVENT,), 5: (LABEL_DUP_PAYMENT,), 7: (LABEL_DUP_EVENT,),
               8: (LABEL_DUP_INVOICE,), 9: (LABEL_CONFLICT_EVENT,), 11: (LABEL_DUP_EVENT,), 12: (LABEL_DUP_PAYMENT,),
               14: (LABEL_CONFLICT_PAYMENT,), 15: (LABEL_DUP_EVENT,), 17: (LABEL_CONFLICT_INVOICE,),
               19: (LABEL_DUP_EVENT,), 21: (LABEL_DUP_PAYMENT,), 23: (LABEL_CONFLICT_EVENT,),
               25: (LABEL_CONFLICT_PAYMENT,)},
    "demo-b": {1: (LABEL_DUP_INVOICE,), 3: (LABEL_DUP_EVENT,), 5: (LABEL_DUP_PAYMENT,), 7: (LABEL_CONFLICT_EVENT,),
               9: (LABEL_CONFLICT_PAYMENT,), 10: (LABEL_DUP_EVENT,)},
}
LATE_PICKS = {"demo-a": 3, "demo-b": 2}   # unpaid invoices that receive a payment in the recovery batch


def iso(seconds):
    return (START + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _code(rng):
    return "".join(CODE_ALPHABET[rng.below(len(CODE_ALPHABET))] for _ in range(8))


class _Spec:
    """One scenario's plan, before references exist."""

    def __init__(self, tenant, kind, position, rng):
        self.tenant, self.kind, self.position = tenant, kind, position
        self.rng = rng
        self.issue = 0
        self.amount = 0
        self.source = None
        self.ref = None
        self.deliver_invoice = 0
        self.late = False


def _day(rng, lo, hi):
    return rng.between(lo, hi) * DAY + 8 * 3600 + rng.below(9 * 3600)


def _amount_a(rng):
    amount = PLANS_A[rng.below(len(PLANS_A))]
    if rng.below(100) < 28:                  # usage-based top-up on the plan: odd cents
        amount += rng.between(1_200, 190_000)
    return amount


def _amount_b(rng):
    if rng.below(100) < 12:                  # a round purchase-order total
        return rng.between(3, 40) * 10_000
    return rng.between(48_000, 2_850_000)


class Story:
    """Builds every scenario of the demo. ``with_late`` appends the recovery batch's payments to their scenarios."""

    def __init__(self, with_late):
        self.with_late = with_late
        self.scenarios = []
        self.deliveries = []        # (deliver_second, scenario id, order in scenario, Ev, is_late)
        self.refs_by_tenant = {t: {} for t in TENANTS}
        self.late_events = []
        self.used = set()
        self.day_counter = {}
        self._plan()
        self._build()

    # ---- planning: kinds, amounts, issue times, then references in issue order ----

    def _plan(self):
        self.specs = {t: [] for t in TENANTS}
        for ti, tenant in enumerate(TENANTS):
            position = 0
            for kind, count in STORY[tenant]:
                for _ in range(count):
                    rng = Rng(mix(DEMO_SEED, STREAM_DEMO, ti, position))
                    s = _Spec(tenant, kind, position, rng)
                    position += 1
                    amount = _amount_a if tenant == "demo-a" else _amount_b
                    s.amount = amount(rng)
                    if kind in ("orphan", "missing", "cross"):
                        s.issue = _day(rng, 10, 70)
                    elif kind == "overdue":
                        s.issue = _day(rng, 2, 18)
                    elif kind == "unpaid":
                        s.issue = _day(rng, 52, 76)
                    elif kind == "early":
                        s.issue = _day(rng, 20, 68)
                    elif kind == "installments":
                        s.issue = _day(rng, 0, 40)
                    elif kind == "exact":
                        s.issue = _day(rng, 0, 58)
                    else:
                        s.issue = _day(rng, 8, 58)
                    s.deliver_invoice = s.issue + rng.below(45)
                    if kind == "early":
                        s.deliver_invoice = s.issue + 3 * DAY + rng.below(DAY)   # the billing sync lags the customer
                    self.specs[tenant].append(s)
            if tenant == "demo-b":                           # one large wholesale order, paid by a 30% deposit
                big = next(s for s in self.specs[tenant] if s.kind == "partial")
                big.amount = 12_500_000
            # references are assigned in issue order, like a real numbering sequence
            invoiced = sorted((s for s in self.specs[tenant] if s.kind not in ("orphan", "missing", "cross")),
                              key=lambda s: (s.issue, s.position))
            billing_n, legacy_n = 0, 40212
            for s in invoiced:
                if tenant == "demo-a" or s.issue >= 31 * DAY:        # demo-b moves to `billing` on 2026-11-01
                    billing_n += 1
                    s.source, s.ref = BILLING, "INV-2026-%04d" % billing_n
                else:
                    legacy_n += 1 + s.rng.below(4)
                    s.source, s.ref = LEGACY, "ERP-%05d" % legacy_n
            unpaid = [s for s in invoiced if s.kind == "unpaid"]
            for s in unpaid[:LATE_PICKS[tenant]]:
                s.late = True

    # ---- building events ----

    def _new_ref(self, tenant, method, when, rng):
        if method == CARD:
            while True:
                ref = "CH-" + _code(rng)
                if ref not in self.used:
                    break
        else:
            prefix = "BNK" if tenant == "demo-a" else rng_choice(rng, ("WIRE", "ACH"))
            stamp = iso(when)[:10].replace("-", "")
            key = (tenant, prefix, stamp)
            self.day_counter[key] = self.day_counter.get(key, 100 + rng.below(300)) + 1 + rng.below(7)
            ref = "%s-%s-%04d" % (prefix, stamp, self.day_counter[key])
        self.used.add(ref)
        return ref

    def _payment(self, sid, tenant, rng, amount, occurred, method, invoice_source, invoice_ref, label=None,
                 event_suffix="", ref=None, delay=None):
        """The Ev for one payment delivery, and its (payment ref, original body)."""
        ref = ref or self._new_ref(tenant, method, occurred, rng)
        latency = (20 + rng.below(280)) if method == CARD else (6 * 3600 + rng.below(24 * 3600))
        body = {"event_id": "evt-" + ref + event_suffix, "schema_version": 1, "type": "payment.received",
                "source": method, "payment_ref": ref}
        if invoice_source is not None:
            body["invoice_source"] = invoice_source
        if invoice_ref is not None:
            body["invoice_ref"] = invoice_ref
        body["amount_minor"] = amount
        body["currency"] = "USD"
        body["occurred_at"] = iso(occurred)
        at = occurred + (latency if delay is None else delay)
        return Ev("payment-event", sid, tenant, body, label), at, ref

    def _invoice(self, sid, s):
        body = {"source": s.source, "external_ref": s.ref, "amount_minor": s.amount, "currency": "USD",
                "issued_at": iso(s.issue)}
        terms = (30, 30, 30, 15, 45)[s.rng.below(5)]
        body["due_at"] = iso(s.issue + terms * DAY)
        return Ev("invoice", sid, s.tenant, body), s.deliver_invoice

    def _build(self):
        exact_seen = {t: 0 for t in TENANTS}
        for tenant in TENANTS:
            for s in self.specs[tenant]:
                self._scenario(s, exact_seen)
        # order of arrival: time first, then scenario, then the order inside the scenario
        self.deliveries.sort(key=lambda d: (d[0], d[1], d[2]))
        for sc in self.scenarios:
            mine = [d for d in self.deliveries if d[1] == sc.id]          # already in delivery order
            sc.events = [d[3] for d in mine if not d[4]] + [d[3] for d in mine if d[4]]

    def _scenario(self, s, exact_seen):
        sid = len(self.scenarios)
        tenant, kind, rng, A = s.tenant, s.kind, s.rng, s.amount
        evs = []                       # (deliver_t, order, Ev, late)
        intent_payments = []

        def add(ev, at, late=False):
            evs.append((at, len(evs), ev, late))

        has_invoice = kind not in ("orphan", "missing", "cross")
        if has_invoice:
            inv, at = self._invoice(sid, s)
            add(inv, at)

        def pay(amount, occurred, method, source, ref, matchable, **kw):
            ev, at, pref = self._payment(sid, tenant, rng, amount, occurred, method, source, ref, **kw)
            add(ev, at)
            intent_payments.append((amount, matchable))
            return ev, at, pref

        def method_for(amount):
            return CARD if tenant == "demo-a" and amount <= 49_900 and rng.below(100) < 70 else BANK

        def lag(lo, hi):
            return min(rng.between(lo, hi) * DAY + rng.below(DAY // 2), (CUTOFF_DAY - 1) * DAY - s.issue)

        if kind == "exact":
            exact_seen[tenant] += 1
            m = method_for(A)
            ev, at, pref = pay(A, s.issue + lag(1, 38), m, s.source, s.ref, True)
            for label in ANOMALIES[tenant].get(exact_seen[tenant], ()):
                self._anomaly(sid, s, evs, label, ev, at, inv if has_invoice else None, m)
        elif kind == "installments":
            n = 2 + rng.below(2)
            parts = [A // 2, A - A // 2] if n == 2 else [A * 4 // 10, A * 3 // 10, A - A * 4 // 10 - A * 3 // 10]
            t = s.issue
            for part in parts:
                t += lag(5, 14)
                pay(part, min(t, (CUTOFF_DAY - 1) * DAY), BANK, s.source, s.ref, True)
        elif kind == "partial":
            pct = (25, 30, 40, 50, 60, 75)[rng.below(6)] if A != 12_500_000 else 30
            pay(A * pct // 100, s.issue + lag(5, 30), BANK, s.source, s.ref, True)
        elif kind in ("unpaid", "overdue"):
            if s.late and self.with_late:
                ev, at, pref = self._payment(sid, tenant, Rng(mix(DEMO_SEED, STREAM_DEMO, 9, TENANTS.index(tenant), s.position)),
                                             A, LATE_DAY * DAY + 9 * 3600 + s.position * 600, BANK, s.source, s.ref)
                add(ev, at, True)
                intent_payments.append((A, True))
        elif kind == "overpaid":
            rounded = (A + 9_999) // 10_000 * 10_000
            paid = rounded if rounded > A else A + 5_000
            pay(paid, s.issue + lag(2, 30), BANK, s.source, s.ref, True)
        elif kind == "early":
            pay(A, s.issue + DAY // 2 + rng.below(DAY), method_for(A), s.source, s.ref, True)
        elif kind == "unqualified":
            pay(A, s.issue + lag(3, 25), BANK, None, s.ref, False)
        elif kind == "orphan":
            pay(A, s.issue, BANK, BILLING, "INV-2025-%04d" % rng.between(300, 460), False)
        elif kind == "missing":
            pay(A, s.issue, BANK, None, None, False)
        elif kind == "cross":
            other = self._foreign_invoice(tenant, rng)
            pay(other.amount, s.issue, BANK, other.source, other.ref, False)
        else:
            raise ValueError(kind)

        for at, order, ev, late in evs:
            self.deliveries.append((at, sid, order, ev, late))
        intent = {"invoice": A if has_invoice else None, "payments": intent_payments}
        self.scenarios.append(Scenario(sid, tenant, kind, [], intent, kind == "early"))
        s.scenario = sid

    def _foreign_invoice(self, tenant, rng):
        """An exact-paid invoice of ANOTHER tenant whose reference does not exist in this one."""
        other = "demo-a" if tenant == "demo-b" else "demo-b"
        mine = {(s.source, s.ref) for s in self.specs[tenant] if s.ref}
        candidates = [s for s in self.specs[other] if s.kind == "exact" and s.source == BILLING
                      and (s.source, s.ref) not in mine]
        return candidates[-1 - rng.below(3)]

    def _anomaly(self, sid, s, evs, label, ev, at, inv, method):
        rng = s.rng
        body = ev.body
        if label == LABEL_DUP_EVENT:                                   # the feed delivered the same line twice
            evs.append((at + 60 + rng.below(600), len(evs), Ev("payment-event", sid, s.tenant, dict(body), label), False))
        elif label == LABEL_DUP_PAYMENT:                               # the bank re-sent the line under a new id
            b = dict(body)
            b["event_id"] = body["event_id"] + "-r1"
            evs.append((at + DAY + rng.below(3 * 3600), len(evs), Ev("payment-event", sid, s.tenant, b, label), False))
        elif label == LABEL_CONFLICT_EVENT:                            # the same id arrives with a different amount
            b = dict(body)
            b["amount_minor"] = body["amount_minor"] + 2_500
            evs.append((at + 2 * 3600, len(evs), Ev("payment-event", sid, s.tenant, b, label), False))
        elif label == LABEL_CONFLICT_PAYMENT:                          # the same payment ref, a different amount
            b = dict(body)
            b["event_id"] = body["event_id"] + "-c1"
            b["amount_minor"] = body["amount_minor"] + 2_500
            evs.append((at + DAY + 3 * 3600, len(evs), Ev("payment-event", sid, s.tenant, b, label), False))
        elif label == LABEL_DUP_INVOICE:                               # the billing system retried the same invoice
            evs.append((s.deliver_invoice + 1_200, len(evs), Ev("invoice", sid, s.tenant, dict(inv.body), label), False))
        elif label == LABEL_CONFLICT_INVOICE:                          # an edited copy of an issued invoice
            b = dict(inv.body)
            b["amount_minor"] = inv.body["amount_minor"] - 5_000 if inv.body["amount_minor"] > 10_000 \
                else inv.body["amount_minor"] + 5_000
            evs.append((s.deliver_invoice + 2 * DAY, len(evs), Ev("invoice", sid, s.tenant, b, label), False))
        else:
            raise ValueError(label)


def rng_choice(rng, items):
    return items[rng.below(len(items))]


# ---- writing -----------------------------------------------------------------------------------------------------

def workload(events):
    return Workload(seed=DEMO_SEED, events=events, tenants=len(TENANTS), tenant_names=TENANTS,
                    start="2026-10-01T00:00:00Z", days=79).validate()


def _run(story, oracle, deliveries, sink=None):
    """Deliver in order through the oracle; sink(seq, ev, expected) is called for every delivery."""
    invariants = {t: {"invoices": 0, "invoiced": 0, "payments": 0, "received": 0, "allocated": 0} for t in TENANTS}
    for sc in story.scenarios:
        oracle.register(sc)
    for seq, ev in enumerate(deliveries, start=1):
        expected = oracle.deliver(ev)
        if sink:
            sink(seq, ev, expected)
    for sc in story.scenarios:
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
    return invariants


def _ordered(story, late):
    return [d[3] for d in story.deliveries if d[4] == late]


def generate_demo(out_dir, force=False):
    """Write events.jsonl, expected.jsonl, truth.json, manifest.json and recovery.json; return the manifest."""
    out = prepare_output(out_dir, force)
    rec = out / RECOVERY_FILE
    if rec.exists():
        if not force:
            raise ValueError("%s already exists; use --force" % rec)
        rec.unlink()
    base = Story(with_late=False)
    full = Story(with_late=True)
    base_events = _ordered(base, False)
    batch_events = _ordered(full, True)

    events_file = HashedFile(out / EVENTS_FILE)
    expected_file = HashedFile(out / EXPECTED_FILE)
    counts = {"by_kind": {}}
    injected = dict.fromkeys(LABELS, 0)
    by_tenant = dict.fromkeys(TENANTS, 0)
    ops = {"invoice": 0, "payment-event": 0}

    def sink(seq, ev, expected):
        ops[ev.op] += 1
        by_tenant[ev.tenant] += 1
        if ev.injected:
            injected[ev.injected] += 1
        events_file.write_line(_dumps({"seq": seq, "tenant": ev.tenant, "scenario": ev.scenario, "op": ev.op,
                                       "injected": ev.injected, "body": ev.body}))
        line = {"seq": seq}
        line.update(expected)
        expected_file.write_line(_dumps(line))

    oracle = Oracle(list(TENANTS))
    invariants = _run(base, oracle, base_events, sink)
    if oracle.open:
        raise RuntimeError("scenarios left open: demo bug")
    events_info, expected_info = events_file.close(), expected_file.close()
    for sc in base.scenarios:
        counts["by_kind"][sc.kind] = counts["by_kind"].get(sc.kind, 0) + 1

    tenants_truth = {t: oracle.tenants[t].truth() for t in TENANTS}
    truth = {
        "truth_version": FORMAT_VERSION,
        "money": "decimal strings of integer minor units (USD cents)",
        "basis": "sequential expectation: every delivery applied in events.jsonl line order (the curated demo "
                 "dataset; scenarios never interact)",
        "tenants": tenants_truth,
        "invariants": _invariants(invariants),
    }
    truth_text = json.dumps(truth, indent=1, sort_keys=True) + "\n"
    (out / TRUTH_FILE).write_bytes(truth_text.encode("utf-8"))
    truth_info = {"sha256": hashlib.sha256(truth_text.encode("utf-8")).hexdigest(),
                  "bytes": len(truth_text.encode("utf-8")), "lines": truth_text.count("\n")}

    # the recovery batch: expectations come from a second, independent oracle run over base + batch
    full_oracle = Oracle(list(TENANTS))
    batch_expected = {}

    def batch_sink(seq, ev, expected):
        if seq > len(base_events):
            batch_expected[seq - len(base_events)] = expected

    _run(full, full_oracle, base_events + batch_events, batch_sink)
    if full_oracle.open:
        raise RuntimeError("scenarios left open in the recovery run: demo bug")
    recovery = {
        "description": "Late payments for invoices that were still unpaid. Deliver them with `demo.py recovery-batch` "
                       "AFTER the base dataset; expected_after is the independently computed end state of base + batch.",
        "events": [{"seq": i, "tenant": ev.tenant, "scenario": ev.scenario, "op": ev.op, "body": ev.body,
                    "expected": batch_expected[i]} for i, ev in enumerate(batch_events, start=1)],
        "expected_after": {t: full_oracle.tenants[t].dashboard() for t in TENANTS},
    }
    recovery_text = json.dumps(recovery, indent=1, sort_keys=True) + "\n"
    rec.write_bytes(recovery_text.encode("utf-8"))

    wl = workload(len(base_events))
    manifest = {
        "format_version": FORMAT_VERSION,
        "generator": {"name": GENERATOR_NAME, "version": GENERATOR_VERSION},
        "profile": "demo",
        "seed": DEMO_SEED,
        "workload": wl.to_dict(),
        "workload_sha256": wl.sha256(),
        "api_contract": {"spec": "docs/api/openapi.yaml", "invoice_endpoint": "POST /v1/invoices",
                         "payment_endpoint": "POST /v1/payment-events",
                         "tenant_header": "X-LedgerFlow-Tenant", "payment_schema_version": 1},
        "tenants": list(TENANTS),
        "stories": {
            "demo-a": "a small subscription-software vendor: invoices from `billing`, payments from a bank feed and "
                      "a card processor",
            "demo-b": "a hardware wholesaler: invoices from `legacy-erp`, then from `billing` (numbering restarts at "
                      "INV-2026-0001, so refs collide with demo-a's)",
        },
        "delivery_order": "line order of events.jsonl (seq): chronological arrival, two tenants interleaved; "
                          "expected.jsonl is aligned line for line",
        "counts": {
            "events": len(base_events),
            "invoice_requests": ops["invoice"],
            "payment_events": ops["payment-event"],
            "scenarios": len(base.scenarios),
            "scenarios_by_kind": dict(sorted(counts["by_kind"].items())),
            "events_by_tenant": by_tenant,
        },
        "injected": {"events_by_anomaly": injected, "events_total": sum(injected.values())},
        "expected": {
            "unique_invoices": sum(t["unique_business"]["invoices"] for t in tenants_truth.values()),
            "unique_business_payments": sum(t["unique_business"]["payments"] for t in tenants_truth.values()),
            "allocations": sum(t["financial_effects"]["allocation_journals"] for t in tenants_truth.values()),
            "note": "deliveries are not business payments: duplicates and conflicts are deliveries with no new "
                    "financial effect; see truth.json",
        },
        "recovery_batch": {"file": RECOVERY_FILE, "events": len(batch_events),
                           "sha256": hashlib.sha256(recovery_text.encode("utf-8")).hexdigest(),
                           "bytes": len(recovery_text.encode("utf-8"))},
        "files": {EVENTS_FILE: events_info, EXPECTED_FILE: expected_info, TRUTH_FILE: truth_info},
    }
    (out / MANIFEST_FILE).write_text(json.dumps(manifest, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    return manifest
