"""Stage 2C.1 (ADR-0016): replay classification and verification under asynchronous processing.

The order-dependence claims are tested against the oracle itself: the same deliveries reconciled in different
orders must agree on every figure the async check compares exactly, and may differ only where it says they can.
"""

import itertools
import json
import os
import subprocess
import sys
import unittest

from helpers import TempDirCase
from fake_api import FakeApi
from ledgersim.oracle import ScenarioSim, TenantTruth
from ledgersim.replay import async_differences, classify, run_replay, verify, MISMATCH, OK, EXPECTED_CONFLICT

ROOT = os.path.join(os.path.dirname(__file__), "..")


def invoice(amount, ref="inv-1"):
    return {"source": "billing", "external_ref": ref, "amount_minor": amount, "currency": "USD",
            "issued_at": "2026-01-01T00:00:00.000000Z"}


def payment(n, amount, ref="inv-1", source="billing"):
    body = {"event_id": "evt-%d" % n, "schema_version": 1, "type": "payment.received", "source": "ledgersim",
            "payment_ref": "pay-%d" % n}
    if source is not None:
        body["invoice_source"] = source
    if ref is not None:
        body["invoice_ref"] = ref
    body.update(amount_minor=amount, currency="USD", occurred_at="2026-01-02T00:00:%02d.000000Z" % n)
    return body


def dashboard(deliveries):
    sim = ScenarioSim("t", 99)
    for op, body in deliveries:
        sim.deliver(op, body)
    truth = TenantTruth()
    truth.absorb(sim)
    return truth.dashboard()


def deferred_payment(outcome="ACCEPTED", replayed=False, effect="RECEIPT_POSTED"):
    return {"ingestion": {"outcome": outcome, "replayed": replayed, "financial_effect": effect},
            "reconciliation": {"status": "DEFERRED", "outcome": None, "applied_minor": None, "residual_minor": None,
                               "failure_kind": None, "recovery": "..."}}


class AsyncClassificationTest(unittest.TestCase):
    EXPECTED = {"status": 202, "outcome": "ACCEPTED", "replayed": False, "effect": "RECEIPT_POSTED",
                "reconciliation": "MATCHED", "applied_minor": "500", "residual_minor": "0"}

    def test_ingestion_is_exact_and_reconciliation_must_be_deferred(self):
        a = "asynchronous"
        self.assertEqual(classify(self.EXPECTED, 202, deferred_payment(), processing=a)[0], OK)
        wrong_effect = deferred_payment(effect="NONE")
        self.assertEqual(classify(self.EXPECTED, 202, wrong_effect, processing=a)[0], MISMATCH)
        duplicate = deferred_payment(outcome="DUPLICATE_PAYMENT", effect="NONE")
        self.assertEqual(classify(self.EXPECTED, 202, duplicate, processing=a)[0], MISMATCH)
        reconciled = deferred_payment()
        reconciled["reconciliation"] = {"status": "COMPLETED", "outcome": "MATCHED", "applied_minor": "500",
                                        "residual_minor": "0"}
        cls, reason, _ = classify(self.EXPECTED, 202, reconciled, processing=a)
        self.assertEqual(cls, MISMATCH)
        self.assertIn("DEFERRED", reason)
        # The synchronous classification of the same deferred response is a mismatch too: the modes are not mixed.
        self.assertEqual(classify(self.EXPECTED, 202, deferred_payment())[0], MISMATCH)

    def test_a_deferred_response_may_not_carry_an_outcome(self):
        doc = deferred_payment()
        doc["reconciliation"]["outcome"] = "MATCHED"
        self.assertEqual(classify(self.EXPECTED, 202, doc, processing="asynchronous")[0], MISMATCH)

    def test_status_codes_and_conflicts_are_unchanged(self):
        conflict = {"status": 409, "code": "PAYMENT_CONFLICT", "outcome": "PAYMENT_CONFLICT", "replayed": False}
        doc = {"code": "PAYMENT_CONFLICT", "ingestion": {"outcome": "PAYMENT_CONFLICT"}}
        self.assertEqual(classify(conflict, 409, doc, processing="asynchronous")[0], EXPECTED_CONFLICT)
        self.assertEqual(classify(self.EXPECTED, 409, doc, processing="asynchronous")[0], MISMATCH)

    def test_an_invoice_wake_up_must_be_deferred(self):
        want = {"status": 201, "outcome": "CREATED"}
        deferred = {"outcome": "CREATED", "wake_up": {"status": "DEFERRED", "reconciled": 0, "failed": 0}}
        completed = {"outcome": "CREATED", "wake_up": {"status": "COMPLETED", "reconciled": 1, "failed": 0}}
        self.assertEqual(classify(want, 201, deferred, processing="asynchronous")[0], OK)
        self.assertEqual(classify(want, 201, completed, processing="asynchronous")[0], MISMATCH)
        # Synchronous classification never accepts DEFERRED: the request was supposed to wake the payments.
        self.assertNotEqual(classify(want, 201, deferred)[0], OK)
        self.assertEqual(classify(want, 201, completed)[0], OK)

    def test_a_recovered_resubmission_may_see_its_own_replay_with_no_new_effect(self):
        replay = deferred_payment(replayed=True, effect="NONE")
        cls, _, via_replay = classify(self.EXPECTED, 202, replay, recovered=True, processing="asynchronous")
        self.assertEqual((cls, via_replay), (OK, True))
        self.assertEqual(classify(self.EXPECTED, 202, replay, processing="asynchronous")[0], MISMATCH)
        twice = deferred_payment(replayed=True, effect="RECEIPT_POSTED")
        self.assertEqual(classify(self.EXPECTED, 202, twice, recovered=True, processing="asynchronous")[0], MISMATCH)


class AsyncVerificationTest(unittest.TestCase):
    """Order-dependence, established with the oracle: every order of the same deliveries."""

    def orders(self, invoices, payments):
        for perm in itertools.permutations(payments):
            yield dashboard([("invoice", b) for b in invoices] + [("payment", b) for b in perm])

    def test_every_reconciliation_order_agrees_on_what_the_async_check_compares(self):
        invoices = [invoice(1_000), invoice(250, "inv-2")]
        payments = [payment(1, 600), payment(2, 400), payment(3, 300), payment(4, 100, "inv-2"),
                    payment(5, 500, "inv-2"), payment(6, 50, None), payment(7, 70, "inv-9")]
        boards = list(self.orders(invoices, payments))
        reference = boards[0]
        full_differs = 0
        for b in boards:
            self.assertEqual(async_differences(reference, b), [], json.dumps(b))
            if reference != b:
                full_differs += 1
        # The point of the async check: the orders genuinely differ in the sequential figures.
        self.assertGreater(full_differs, 0)
        counts = {b["allocations"]["count"] for b in boards}
        self.assertGreater(len(counts), 1, "allocation counts depend on the order")

    def test_it_still_catches_wrong_money_states_and_pending_work(self):
        want = dashboard([("invoice", invoice(1_000)), ("payment", payment(1, 600)), ("payment", payment(2, 600))])
        for field, mutate in (
                ("payments.applied_minor", lambda d: d["payments"].update(applied_minor="1")),
                ("invoices.by_status.PAID", lambda d: d["invoices"]["by_status"].update(PAID=0, PARTIALLY_PAID=1)),
                ("allocations.amount_minor", lambda d: d["allocations"].update(amount_minor="999")),
                ("payments.by_reconciliation_state.RECONCILED+NEEDS_REVIEW",
                 lambda d: d["payments"]["by_reconciliation_state"].update(RECONCILED=0)),
                ("payments.by_reconciliation_state.PENDING_EVALUATION",
                 lambda d: d["payments"]["by_reconciliation_state"].update(PENDING_EVALUATION=1)),
                ("allocations.count", lambda d: d["allocations"].update(count=3)),
                ("review_items.open_by_reason.MISSING_REFERENCE",
                 lambda d: d["review_items"]["open_by_reason"].update(MISSING_REFERENCE=1)),
                ("payment_events.stored", lambda d: d["payment_events"].update(stored=9))):
            got = json.loads(json.dumps(want))
            mutate(got)
            found = [d["field"] for d in async_differences(want, got)]
            self.assertIn(field, found, field)


class AsyncReplayAgainstFakeApiTest(TempDirCase):
    """The replay client end to end against a stand-in that answers DEFERRED, as an asynchronous API does."""

    def test_an_asynchronous_replay_classifies_every_delivery_and_verify_async_accepts_a_reordering(self):
        out, manifest = self.dataset(events=400, tenants=2)
        with open(os.path.join(out, "truth.json"), encoding="utf-8") as f:
            truth = json.load(f)
        with FakeApi(out, processing="asynchronous") as api:
            report = run_replay(out, "127.0.0.1", api.port, processing="asynchronous")
        self.assertTrue(report["complete"])
        self.assertEqual(report["processing"], "asynchronous")
        self.assertEqual(report["classes"]["mismatch"], 0, report["mismatch_examples"])
        self.assertEqual(report["classes"]["unexpected_failure"], 0)
        with FakeApi(out) as api:                   # synchronous answers are mismatches in asynchronous mode
            sync = run_replay(out, "127.0.0.1", api.port, processing="asynchronous", max_problems=10**6)
        self.assertGreater(sync["classes"]["mismatch"], 0)

        from fake_api import api_shape
        shifted = {}
        for t in manifest["tenants"]:
            d = json.loads(json.dumps(truth["tenants"][t]["dashboard"]))
            states = d["payments"]["by_reconciliation_state"]
            if states["NEEDS_REVIEW"]:
                states["NEEDS_REVIEW"] -= 1         # a payment fully matched in another order...
                states["RECONCILED"] += 1
                d["review_items"]["open_by_reason"]["OVERPAYMENT"] = max(
                    0, d["review_items"]["open_by_reason"]["OVERPAYMENT"] - 1)
                d["review_items"]["open"] -= 1
            shifted[t] = api_shape(d)
        with FakeApi(out, dashboards=shifted) as api:
            self.assertEqual(verify(out, "127.0.0.1", api.port, "async")["differences"], 0)
        broken = json.loads(json.dumps(shifted))
        broken[manifest["tenants"][0]]["payments"]["totals"]["USD"]["applied_minor"] = "1"
        with FakeApi(out, dashboards=broken) as api:
            self.assertGreater(verify(out, "127.0.0.1", api.port, "async")["differences"], 0)

    def test_the_cli_refuses_immediate_verification_of_an_asynchronous_replay(self):
        out, _ = self.dataset(events=100, tenants=1)
        r = subprocess.run([sys.executable, "-m", "ledgersim", "replay", out, "--base-url", "http://127.0.0.1:9",
                            "--execute", "--target-is-disposable-database", "--processing", "asynchronous",
                            "--verify"], cwd=ROOT, capture_output=True, text=True, timeout=60)
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("verify --check async", r.stdout + r.stderr)


if __name__ == "__main__":
    unittest.main()
