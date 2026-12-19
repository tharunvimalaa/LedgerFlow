"""The oracle against hand-computed outcomes. Nothing here imports LedgerFlow or the generator's templates."""

import unittest

from helpers import TempDirCase  # noqa: F401
from ledgersim.oracle import ScenarioSim, TenantTruth

INV = ("billing", "inv-1")


def invoice(amount, ref="inv-1", source="billing"):
    return {"source": source, "external_ref": ref, "amount_minor": amount, "currency": "USD",
            "issued_at": "2026-01-01T00:00:00.000000Z"}


def payment(n, amount, ref="inv-1", source="billing", at=None, eid=None, pref=None):
    body = {"event_id": eid or "evt-%d" % n, "schema_version": 1, "type": "payment.received", "source": "ledgersim",
            "payment_ref": pref or "pay-%d" % n}
    if source is not None:
        body["invoice_source"] = source
    if ref is not None:
        body["invoice_ref"] = ref
    body.update(amount_minor=amount, currency="USD", occurred_at=at or "2026-01-02T00:00:%02d.000000Z" % n)
    return body


def run(*deliveries):
    sim = ScenarioSim("t", 99)
    out = [sim.deliver(op, body) for op, body in deliveries]
    truth = TenantTruth()
    truth.absorb(sim)
    return sim, out, truth.dashboard()


class OracleTest(unittest.TestCase):
    def test_exact_match(self):
        _, out, d = run(("invoice", invoice(1000)), ("payment-event", payment(1, 1000)))
        self.assertEqual(out[0], {"status": 201, "outcome": "CREATED"})
        self.assertEqual(out[1]["reconciliation"], "MATCHED")
        self.assertEqual(out[1]["effect"], "RECEIPT_POSTED")
        self.assertEqual(d["invoices"]["by_status"]["PAID"], 1)
        self.assertEqual(d["allocations"], {"count": 1, "amount_minor": "1000"})
        self.assertEqual(d["review_items"]["open"], 0)

    def test_partial_payments_then_overpaying_installment(self):
        _, out, d = run(("invoice", invoice(1000)), ("payment-event", payment(1, 400)),
                        ("payment-event", payment(2, 400)), ("payment-event", payment(3, 400)))
        self.assertEqual([o["reconciliation"] for o in out[1:]], ["MATCHED", "MATCHED", "MATCHED_WITH_RESIDUAL"])
        self.assertEqual(out[3]["applied_minor"], "200")
        self.assertEqual(out[3]["residual_minor"], "200")
        self.assertEqual(d["invoices"]["by_status"]["PAID"], 1)
        self.assertEqual(d["payments"]["unapplied_minor"], "200")
        self.assertEqual(d["review_items"]["open_by_reason"]["OVERPAYMENT"], 1)
        self.assertEqual(d["allocations"]["count"], 3)

    def test_order_dependence_same_totals_different_payments_carry_the_residual(self):
        a = run(("invoice", invoice(1000)), ("payment-event", payment(1, 1500)), ("payment-event", payment(2, 100)))
        b = run(("invoice", invoice(1000)), ("payment-event", payment(2, 100)), ("payment-event", payment(1, 1500)))
        # Sequential expectation differs per delivery order ...
        self.assertEqual([o["reconciliation"] for o in a[1][1:]], ["MATCHED_WITH_RESIDUAL", "NEEDS_REVIEW_OVERPAYMENT"])
        self.assertEqual([o["reconciliation"] for o in b[1][1:]], ["MATCHED", "MATCHED_WITH_RESIDUAL"])
        self.assertNotEqual(a[2]["allocations"]["count"], b[2]["allocations"]["count"])
        # ... the order-independent quantities do not.
        for d in (a[2], b[2]):
            self.assertEqual(d["invoices"]["allocated_minor"], "1000")
            self.assertEqual(d["payments"]["received_minor"], "1600")
            self.assertEqual(d["payments"]["unapplied_minor"], "600")
            self.assertEqual(d["allocations"]["amount_minor"], "1000")

    def test_payments_before_the_invoice_are_woken_in_occurred_at_order(self):
        sim, out, d = run(("payment-event", payment(2, 700, at="2026-01-05T00:00:00.000000Z")),
                          ("payment-event", payment(1, 700, at="2026-01-03T00:00:00.000000Z")),
                          ("invoice", invoice(1000)))
        self.assertEqual([o["reconciliation"] for o in out[:2]], ["AWAITING_INVOICE", "AWAITING_INVOICE"])
        self.assertEqual(sim.woken, 2)
        states = {k[1]: p.state for k, p in sim.payments.items()}
        self.assertEqual(states, {"pay-1": "RECONCILED", "pay-2": "NEEDS_REVIEW"})  # earliest occurred_at wins
        self.assertEqual(sim.payments[("ledgersim", "pay-2")].applied, 300)
        self.assertEqual(d["invoices"]["by_status"]["PAID"], 1)

    def test_unmatched_references(self):
        _, out, d = run(("invoice", invoice(1000)),
                        ("payment-event", payment(1, 10, ref=None, source=None)),
                        ("payment-event", payment(2, 10, source=None)),
                        ("payment-event", payment(3, 10, source="legacy-erp")),
                        ("payment-event", payment(4, 10, ref="other")))
        self.assertEqual([o["reconciliation"] for o in out[1:]],
                         ["NEEDS_REVIEW_MISSING_REFERENCE", "NEEDS_REVIEW_UNQUALIFIED_REFERENCE",
                          "AWAITING_INVOICE", "AWAITING_INVOICE"])
        self.assertEqual(d["invoices"]["by_status"]["OPEN"], 1)
        self.assertEqual(d["payments"]["by_reconciliation_state"]["AWAITING_INVOICE"], 2)
        self.assertEqual(d["allocations"]["count"], 0)
        self.assertEqual(d["payments"]["unapplied_minor"], "40")

    def test_duplicates_and_conflicts(self):
        original = payment(1, 500)
        same_event = dict(original)
        new_event_same_payment = dict(original, event_id="evt-1-dp")
        other_amount_same_event = dict(original, amount_minor=501)
        other_amount_new_event = dict(original, event_id="evt-1-cp", amount_minor=501)
        sim, out, d = run(("invoice", invoice(1000)), ("payment-event", original), ("payment-event", same_event),
                          ("payment-event", new_event_same_payment), ("payment-event", other_amount_same_event),
                          ("payment-event", other_amount_new_event), ("payment-event", other_amount_same_event),
                          ("payment-event", other_amount_new_event), ("invoice", invoice(1000)),
                          ("invoice", invoice(1001)))
        o = out
        self.assertEqual((o[2]["outcome"], o[2]["replayed"], o[2]["effect"], o[2]["reconciliation"]),
                         ("ACCEPTED", True, "NONE", "UNCHANGED_RECONCILED"))
        self.assertEqual((o[3]["outcome"], o[3]["replayed"], o[3]["effect"]), ("DUPLICATE_PAYMENT", False, "NONE"))
        self.assertEqual((o[4]["status"], o[4]["code"], o[4]["outcome"]), (409, "EVENT_ID_CONFLICT", "EVENT_CONFLICT"))
        self.assertEqual((o[5]["status"], o[5]["code"]), (409, "PAYMENT_CONFLICT"))
        self.assertEqual(o[6]["code"], "EVENT_ID_CONFLICT")                      # repeating a conflict: same answer
        self.assertEqual((o[7]["code"], o[7]["replayed"]), ("PAYMENT_CONFLICT", True))
        self.assertEqual((o[8]["status"], o[9]["status"], o[9]["code"]), (200, 409, "INVOICE_CONFLICT"))
        # One financial effect; evidence and review items are counted once per (payment, reason).
        self.assertEqual(d["payments"]["count"], 1)
        self.assertEqual(d["payments"]["received_minor"], "500")
        self.assertEqual(d["payment_events"]["by_status"], {"RECEIVED": 0, "PROCESSED": 1, "DUPLICATE_PAYMENT": 1,
                                                            "CONFLICT": 1})
        self.assertEqual(d["payment_events"]["stored"], 3)
        self.assertEqual(d["payment_events"]["rejected_event_id_reuses"], 1)
        self.assertEqual(d["review_items"]["open_by_reason"]["CONFLICTING_DUPLICATE"], 1)
        self.assertEqual(d["review_items"]["open_by_reason"]["EVENT_ID_CONFLICT"], 1)
        self.assertEqual(d["invoices"]["amount_minor"], "1000")

    def test_amounts_beyond_javascript_and_int64_sums_stay_exact(self):
        big = (1 << 62)
        _, _, d = run(("invoice", invoice(big)), ("payment-event", payment(1, big)))
        self.assertEqual(d["invoices"]["allocated_minor"], str(big))
        t = TenantTruth()
        for _ in range(4):
            sim = ScenarioSim("t", 99)
            sim.deliver("invoice", invoice(big))
            t.absorb(sim)
        self.assertEqual(t.dashboard()["invoices"]["amount_minor"], str(4 * big))   # > 2^63 - 1


if __name__ == "__main__":
    unittest.main()
