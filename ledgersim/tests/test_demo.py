"""The curated demo dataset (Stage 3E.1, ADR-0029): determinism, shape, coverage and independent totals."""

import json
import os
import unittest
from collections import Counter
from pathlib import Path

from helpers import TempDirCase, lines, load_json, read_bytes
from ledgersim.demo import TENANTS, generate_demo
from ledgersim.replay import check_dataset

REPO = Path(__file__).resolve().parents[2]
COMMITTED = REPO / "deploy" / "demo" / "dataset"
FILES = ("events.jsonl", "expected.jsonl", "truth.json", "manifest.json", "recovery.json")


class DemoDatasetTest(TempDirCase):
    def setUp(self):
        super().setUp()
        self.out = os.path.join(self.tmp, "demo")
        self.manifest = generate_demo(self.out)
        self.events = list(lines(os.path.join(self.out, "events.jsonl")))
        self.expected = list(lines(os.path.join(self.out, "expected.jsonl")))
        self.truth = load_json(os.path.join(self.out, "truth.json"))
        self.recovery = load_json(os.path.join(self.out, "recovery.json"))

    def test_it_is_a_valid_ledgersim_dataset_of_the_requested_size(self):
        manifest = check_dataset(self.out)             # checksums, alignment, truth for every tenant, workload hash
        self.assertEqual(manifest["tenants"], list(TENANTS))
        self.assertTrue(100 <= manifest["counts"]["events"] <= 300, manifest["counts"])
        self.assertEqual(len(self.events), manifest["counts"]["events"])
        self.assertEqual(set(Counter(e["tenant"] for e in self.events)), set(TENANTS))

    def test_the_same_bytes_every_time_and_the_committed_copy_is_current(self):
        second = os.path.join(self.tmp, "again")
        generate_demo(second)
        for name in FILES:
            self.assertEqual(read_bytes(os.path.join(self.out, name)), read_bytes(os.path.join(second, name)), name)
        if not COMMITTED.is_dir():
            self.fail("deploy/demo/dataset is missing: python3 -m ledgersim generate-demo --out deploy/demo/dataset")
        for name in FILES:
            self.assertEqual(read_bytes(os.path.join(self.out, name)), read_bytes(str(COMMITTED / name)),
                             "%s differs from the committed demo dataset (regenerate it, review the diff)" % name)

    def test_every_outcome_the_demo_promises_is_present_in_the_expected_results(self):
        for tenant in TENANTS:
            d = self.truth["tenants"][tenant]["dashboard"]
            statuses = d["invoices"]["by_status"]
            self.assertTrue(all(statuses[s] > 0 for s in ("OPEN", "PARTIALLY_PAID", "PAID")), (tenant, statuses))
            states = d["payments"]["by_reconciliation_state"]
            self.assertTrue(all(states[s] > 0 for s in ("AWAITING_INVOICE", "NEEDS_REVIEW", "RECONCILED")), (tenant, states))
            self.assertEqual(set(d["review_items"]["open_by_reason"]),
                             {"MISSING_REFERENCE", "UNQUALIFIED_REFERENCE", "OVERPAYMENT", "CONFLICTING_DUPLICATE",
                              "EVENT_ID_CONFLICT"}, tenant)
            ingest = d["payment_events"]["by_status"]
            self.assertTrue(ingest["DUPLICATE_PAYMENT"] > 0 and ingest["CONFLICT"] > 0, (tenant, ingest))
            self.assertTrue(int(d["payments"]["unapplied_minor"]) > 0, tenant)          # overpayments and unmatched money
        injected = self.manifest["injected"]["events_by_anomaly"]
        self.assertTrue(all(n > 0 for n in injected.values()), injected)               # all six anomaly kinds are present
        self.assertEqual(Counter(e["injected"] for e in self.events if e["injected"]), Counter(
            {k: v for k, v in injected.items() if v}))

    def test_a_payment_can_arrive_before_its_invoice_and_is_matched_when_the_invoice_arrives(self):
        first_seen, early = {}, []
        for e, x in zip(self.events, self.expected):
            b = e["body"]
            if e["op"] == "invoice":
                first_seen[(e["tenant"], b["source"], b["external_ref"])] = e["seq"]
            elif b.get("invoice_source") and b.get("invoice_ref") and x.get("reconciliation") == "AWAITING_INVOICE":
                early.append((e["tenant"], b["invoice_source"], b["invoice_ref"], e["seq"]))
        later_invoice = [k for k in early if (k[0], k[1], k[2]) in first_seen and first_seen[(k[0], k[1], k[2])] > k[3]]
        self.assertTrue(len(later_invoice) >= 4, "payments delivered before their invoice: %d" % len(later_invoice))
        woken = sum(t["payments_matched_on_invoice_arrival"] for t in self.truth["tenants"].values())
        self.assertEqual(woken, len(later_invoice))

    def test_tenant_isolation_cases_are_in_the_data(self):
        invoices = {}
        for e in self.events:
            if e["op"] == "invoice":
                invoices.setdefault((e["body"]["source"], e["body"]["external_ref"]), {})[e["tenant"]] = e["body"]["amount_minor"]
        same_ref = [k for k, v in invoices.items() if len(v) == 2]
        self.assertTrue(len(same_ref) >= 5, "references used by both tenants: %d" % len(same_ref))
        self.assertTrue(any(len(set(invoices[k].values())) == 2 for k in same_ref), "same ref, different amounts")
        cross = [e for e in self.events if e["op"] == "payment-event" and e["tenant"] == "demo-b"
                 and (e["body"].get("invoice_source"), e["body"].get("invoice_ref")) in invoices
                 and "demo-b" not in invoices[(e["body"]["invoice_source"], e["body"]["invoice_ref"])]]
        self.assertEqual(len(cross), 2)
        for e in cross:                                  # exact amount of another tenant's invoice, and it must not match
            mine = invoices[(e["body"]["invoice_source"], e["body"]["invoice_ref"])]["demo-a"]
            self.assertEqual(e["body"]["amount_minor"], mine)
            self.assertEqual(self.expected[e["seq"] - 1]["reconciliation"], "AWAITING_INVOICE")

    def test_the_totals_follow_from_the_raw_events_without_the_oracle(self):
        """A second, deliberately naive derivation: first delivery of each business key wins."""
        invoices, payments = {}, {}
        for e in self.events:
            b = e["body"]
            if e["op"] == "invoice":
                invoices.setdefault((e["tenant"], b["source"], b["external_ref"]), b["amount_minor"])
            else:
                payments.setdefault((e["tenant"], b["source"], b["payment_ref"]), b)
        for tenant in TENANTS:
            d = self.truth["tenants"][tenant]["dashboard"]
            mine_i = {k: v for k, v in invoices.items() if k[0] == tenant}
            mine_p = {k: v for k, v in payments.items() if k[0] == tenant}
            self.assertEqual(d["invoices"]["count"], len(mine_i))
            self.assertEqual(int(d["invoices"]["amount_minor"]), sum(mine_i.values()))
            self.assertEqual(d["payments"]["count"], len(mine_p))
            self.assertEqual(int(d["payments"]["received_minor"]), sum(b["amount_minor"] for b in mine_p.values()))
            allocated = 0
            for (t, src, ref), amount in mine_i.items():
                paid = sum(b["amount_minor"] for b in mine_p.values()
                           if b.get("invoice_source") == src and b.get("invoice_ref") == ref)
                allocated += min(amount, paid)
            self.assertEqual(int(d["allocations"]["amount_minor"]), allocated, tenant)
            self.assertEqual(int(d["invoices"]["allocated_minor"]), allocated, tenant)

    def test_the_recovery_batch_pays_invoices_that_are_still_open_and_ends_in_the_expected_state(self):
        batch = self.recovery["events"]
        self.assertTrue(3 <= len(batch) <= 10)
        open_invoices = {}
        for e in self.events:
            if e["op"] == "invoice":
                open_invoices[(e["tenant"], e["body"]["source"], e["body"]["external_ref"])] = e["body"]["amount_minor"]
        paid_before = {(e["tenant"], e["body"].get("invoice_source"), e["body"]["invoice_ref"]) for e in self.events
                       if e["op"] == "payment-event" and e["body"].get("invoice_ref")}
        for e in batch:
            key = (e["tenant"], e["body"]["invoice_source"], e["body"]["invoice_ref"])
            self.assertIn(key, open_invoices)
            self.assertNotIn(key, paid_before, "the recovery batch must pay an invoice nobody paid yet")
            self.assertEqual(e["body"]["amount_minor"], open_invoices[key])
            self.assertEqual(e["expected"]["reconciliation"], "MATCHED")
        for tenant in TENANTS:
            n = sum(1 for e in batch if e["tenant"] == tenant)
            before = self.truth["tenants"][tenant]["dashboard"]
            after = self.recovery["expected_after"][tenant]
            self.assertEqual(after["invoices"]["by_status"]["PAID"], before["invoices"]["by_status"]["PAID"] + n)
            self.assertEqual(after["invoices"]["by_status"]["OPEN"], before["invoices"]["by_status"]["OPEN"] - n)
            self.assertEqual(after["payments"]["count"], before["payments"]["count"] + n)
            self.assertEqual(after["allocations"]["count"], before["allocations"]["count"] + n)

    def test_nothing_in_the_dataset_is_real(self):
        text = (Path(self.out) / "events.jsonl").read_text()
        for marker in ("@", "http", "iban", "ssn", "password"):
            self.assertNotIn(marker, text.lower(), marker)
        self.assertEqual({e["body"]["currency"] for e in self.events}, {"USD"})


if __name__ == "__main__":
    unittest.main()
