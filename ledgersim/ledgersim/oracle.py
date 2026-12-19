"""Independent ground truth: expected outcomes and financial totals.

This module re-states the *documented* behaviour of the LedgerFlow API (docs/api/openapi.yaml,
ADR-0006, ADR-0007) as a small simulator over plain Python integers. It imports nothing from
LedgerFlow and calls no LedgerFlow code; the only things shared with the system under test are the
written rules. Where the rules are order-dependent, the oracle replays the exact delivery order the
dataset specifies (the "sequential expectation"). See ledgersim/README.md for the rules.

One simulator exists per *open* scenario. A scenario is finalised, and its state dropped, when its
last event has been delivered, so memory is bounded by the number of scenarios in flight.
"""

STATES = ("PENDING_EVALUATION", "AWAITING_INVOICE", "RECONCILED", "NEEDS_REVIEW")
INVOICE_STATUSES = ("OPEN", "PARTIALLY_PAID", "PAID")
INGEST_STATUSES = ("RECEIVED", "PROCESSED", "DUPLICATE_PAYMENT", "CONFLICT")
REASONS = ("MISSING_REFERENCE", "UNQUALIFIED_REFERENCE", "OVERPAYMENT", "CONFLICTING_DUPLICATE",
           "EVENT_ID_CONFLICT")


class _Invoice:
    __slots__ = ("content", "amount", "allocated")

    def __init__(self, body):
        self.content = (body["amount_minor"], body["currency"], body["issued_at"], body.get("due_at"))
        self.amount = body["amount_minor"]
        self.allocated = 0


class _Payment:
    __slots__ = ("key", "fields", "amount", "invoice", "occurred_at", "arrival", "state", "applied", "unapplied")

    def __init__(self, key, body, arrival):
        self.key = key
        self.invoice = (body.get("invoice_source"), body.get("invoice_ref"))
        self.amount = body["amount_minor"]
        self.occurred_at = body["occurred_at"]
        # The business fields (everything but the event id): equality decides duplicate vs conflict.
        self.fields = (self.invoice[0], self.invoice[1], self.amount, body["currency"], self.occurred_at)
        self.arrival = arrival
        self.state = "PENDING_EVALUATION"
        self.applied = 0
        self.unapplied = self.amount


class ScenarioSim:
    def __init__(self, tenant, event_count):
        self.tenant = tenant
        self.remaining = event_count
        self.invoices = {}
        self.payments = {}
        self.events = {}          # (source, event_id) -> (body, stored status, payment key)
        self.event_conflicts = set()
        self.reviews = set()      # (payment key, reason): one open item per payment and reason
        self.allocations = 0
        self.allocated_total = 0
        self.ingest = {"PROCESSED": 0, "DUPLICATE_PAYMENT": 0, "CONFLICT": 0}
        self.woken = 0
        self._arrivals = 0

    # ---- deliveries --------------------------------------------------------------------------

    def deliver(self, op, body):
        return self._invoice(body) if op == "invoice" else self._payment(body)

    def _invoice(self, body):
        key = (body["source"], body["external_ref"])
        existing = self.invoices.get(key)
        if existing is None:
            self.invoices[key] = _Invoice(body)
            self._wake(key)
            return {"status": 201, "outcome": "CREATED"}
        same = existing.content == (body["amount_minor"], body["currency"], body["issued_at"], body.get("due_at"))
        if same:
            self._wake(key)
            return {"status": 200, "outcome": "REPLAYED"}
        return {"status": 409, "code": "INVOICE_CONFLICT"}

    def _payment(self, body):
        source = body["source"]
        event_key = (source, body["event_id"])
        payment_key = (source, body["payment_ref"])
        original = self.events.get(event_key)
        if original is not None:
            original_body, status, original_payment = original
            if original_body == body:
                # Identical redelivery: the original ingestion result, no new effect.
                if status == "CONFLICT":
                    return {"status": 409, "code": "PAYMENT_CONFLICT", "outcome": "PAYMENT_CONFLICT",
                            "replayed": True}
                outcome = "ACCEPTED" if status == "PROCESSED" else status
                return self._accepted(outcome, True, self.payments[original_payment])
            attempt = (event_key, repr(sorted(body.items())))
            if attempt not in self.event_conflicts:
                self.event_conflicts.add(attempt)
                self.reviews.add((original_payment, "EVENT_ID_CONFLICT"))
            return {"status": 409, "code": "EVENT_ID_CONFLICT", "outcome": "EVENT_CONFLICT", "replayed": False}

        payment = self.payments.get(payment_key)
        if payment is None:
            self._arrivals += 1
            payment = _Payment(payment_key, body, self._arrivals)
            self.payments[payment_key] = payment
            self.events[event_key] = (body, "PROCESSED", payment_key)
            self.ingest["PROCESSED"] += 1
            return self._accepted("ACCEPTED", False, payment)
        fields = (body.get("invoice_source"), body.get("invoice_ref"), body["amount_minor"], body["currency"],
                  body["occurred_at"])
        if fields == payment.fields:
            self.events[event_key] = (body, "DUPLICATE_PAYMENT", payment_key)
            self.ingest["DUPLICATE_PAYMENT"] += 1
            return self._accepted("DUPLICATE_PAYMENT", False, payment)
        self.events[event_key] = (body, "CONFLICT", payment_key)
        self.ingest["CONFLICT"] += 1
        self.reviews.add((payment_key, "CONFLICTING_DUPLICATE"))
        return {"status": 409, "code": "PAYMENT_CONFLICT", "outcome": "PAYMENT_CONFLICT", "replayed": False}

    def _accepted(self, outcome, replayed, payment):
        expected = {"status": 202, "outcome": outcome, "replayed": replayed,
                    "effect": "RECEIPT_POSTED" if outcome == "ACCEPTED" and not replayed else "NONE"}
        expected.update(self._reconcile(payment))
        return expected

    # ---- matching ----------------------------------------------------------------------------

    def _wake(self, invoice_key):
        waiting = [p for p in self.payments.values()
                   if p.state == "AWAITING_INVOICE" and p.invoice == invoice_key]
        waiting.sort(key=lambda p: (p.occurred_at, p.arrival))
        for p in waiting:
            self._reconcile(p)
            self.woken += 1

    def _reconcile(self, p):
        if p.state in ("RECONCILED", "NEEDS_REVIEW"):
            return {"reconciliation": "UNCHANGED_" + p.state}
        source, ref = p.invoice
        if ref is None:
            return self._review(p, "MISSING_REFERENCE")
        if source is None:
            return self._review(p, "UNQUALIFIED_REFERENCE")
        invoice = self.invoices.get(p.invoice)
        if invoice is None:
            p.state = "AWAITING_INVOICE"
            return {"reconciliation": "AWAITING_INVOICE"}
        outstanding = invoice.amount - invoice.allocated
        if outstanding == 0:
            return self._review(p, "OVERPAYMENT")
        applied = min(p.amount, outstanding)
        invoice.allocated += applied
        self.allocations += 1
        self.allocated_total += applied
        p.applied = applied
        p.unapplied = p.amount - applied
        if p.unapplied > 0:
            self.reviews.add((p.key, "OVERPAYMENT"))
            p.state = "NEEDS_REVIEW"
            code = "MATCHED_WITH_RESIDUAL"
        else:
            p.state = "RECONCILED"
            code = "MATCHED"
        return {"reconciliation": code, "applied_minor": str(applied), "residual_minor": str(p.unapplied)}

    def _review(self, p, reason):
        self.reviews.add((p.key, reason))
        p.state = "NEEDS_REVIEW"
        return {"reconciliation": "NEEDS_REVIEW_" + reason}


class TenantTruth:
    """Running totals for one tenant, in the shape of GET /v1/dashboard/summary."""

    def __init__(self):
        self.deliveries = {"total": 0, "invoice_requests": 0, "payment_events": 0, "by_status": {}, "by_outcome": {}}
        self.invoices = {"count": 0, "amount": 0, "allocated": 0, "by_status": dict.fromkeys(INVOICE_STATUSES, 0)}
        self.payments = {"count": 0, "received": 0, "applied": 0, "unapplied": 0,
                         "by_state": dict.fromkeys(STATES, 0)}
        self.allocations = {"count": 0, "amount": 0}
        self.ingest = dict.fromkeys(INGEST_STATUSES, 0)
        self.event_id_reuses = 0
        self.review = dict.fromkeys(REASONS, 0)
        self.woken = 0

    def record_delivery(self, op, expected):
        d = self.deliveries
        d["total"] += 1
        d["invoice_requests" if op == "invoice" else "payment_events"] += 1
        status = str(expected["status"])
        d["by_status"][status] = d["by_status"].get(status, 0) + 1
        outcome = expected.get("outcome") or expected["code"]
        d["by_outcome"][outcome] = d["by_outcome"].get(outcome, 0) + 1

    def absorb(self, sim):
        inv = self.invoices
        for i in sim.invoices.values():
            inv["count"] += 1
            inv["amount"] += i.amount
            inv["allocated"] += i.allocated
            status = "OPEN" if i.allocated == 0 else ("PAID" if i.allocated == i.amount else "PARTIALLY_PAID")
            inv["by_status"][status] += 1
        pay = self.payments
        for p in sim.payments.values():
            pay["count"] += 1
            pay["received"] += p.amount
            pay["applied"] += p.applied
            pay["unapplied"] += p.unapplied
            pay["by_state"][p.state] += 1
        self.allocations["count"] += sim.allocations
        self.allocations["amount"] += sim.allocated_total
        for k, v in sim.ingest.items():
            self.ingest[k] += v
        self.event_id_reuses += len(sim.event_conflicts)
        for _key, reason in sim.reviews:
            self.review[reason] += 1
        self.woken += sim.woken

    def dashboard(self):
        """The expected GET /v1/dashboard/summary values (money as decimal strings)."""
        i, p = self.invoices, self.payments
        return {
            "invoices": {"count": i["count"], "by_status": dict(i["by_status"]), "amount_minor": str(i["amount"]),
                         "allocated_minor": str(i["allocated"]), "outstanding_minor": str(i["amount"] - i["allocated"])},
            "payments": {"count": p["count"], "by_reconciliation_state": dict(p["by_state"]),
                         "received_minor": str(p["received"]), "applied_minor": str(p["applied"]),
                         "unapplied_minor": str(p["unapplied"])},
            "allocations": {"count": self.allocations["count"], "amount_minor": str(self.allocations["amount"])},
            "payment_events": {"stored": sum(self.ingest.values()), "by_status": dict(self.ingest),
                               "rejected_event_id_reuses": self.event_id_reuses},
            "review_items": {"open": sum(self.review.values()), "open_by_reason": dict(self.review)},
        }

    def truth(self):
        i, p, a = self.invoices, self.payments, self.allocations
        return {
            "deliveries": {k: (dict(sorted(v.items())) if isinstance(v, dict) else v)
                           for k, v in self.deliveries.items()},
            "unique_business": {"invoices": i["count"], "payments": p["count"]},
            "financial_effects": {
                "invoice_issuance_journals": i["count"],
                "payment_receipt_journals": p["count"],
                "allocation_journals": a["count"],
                "journals_total": i["count"] + p["count"] + a["count"],
            },
            "payments_matched_on_invoice_arrival": self.woken,
            "dashboard": self.dashboard(),
        }


class Oracle:
    def __init__(self, tenants):
        self.open = {}
        # Every tenant of the workload has ground truth, including those that never receive a delivery:
        # their expected state is "nothing", and a verifier must be able to check that nothing leaked in.
        self.tenants = {t: TenantTruth() for t in tenants}
        self.peak_open = 0

    def register(self, scenario):
        self.open[scenario.id] = ScenarioSim(scenario.tenant, len(scenario.events))
        self.peak_open = max(self.peak_open, len(self.open))

    def deliver(self, ev):
        sim = self.open[ev.scenario]
        expected = sim.deliver(ev.op, ev.body)
        truth = self.tenants[sim.tenant]
        truth.record_delivery(ev.op, expected)
        sim.remaining -= 1
        if sim.remaining == 0:
            truth.absorb(sim)
            del self.open[ev.scenario]
        return expected
