import json
import os
import unittest
from collections import defaultdict

from fake_api import FakeApi, api_shape
from helpers import TempDirCase, lines, load_json
from ledgersim.replay import Client, Refused, ensure_clean_tenants, parse_target, run_replay, verify


class TargetGuardTest(unittest.TestCase):
    def test_only_loopback_http_is_accepted(self):
        self.assertEqual(parse_target("http://127.0.0.1:8080"), ("127.0.0.1", 8080))
        self.assertEqual(parse_target("http://localhost:9"), ("localhost", 9))
        for bad in ("https://127.0.0.1:8080", "http://example.com", "http://192.168.1.5:8080", "http://0.0.0.0:8080",
                    "http://127.0.0.1:8080/v1", "127.0.0.1:8080", "http://user@127.0.0.1:8080", "ftp://127.0.0.1"):
            with self.subTest(bad), self.assertRaises(Refused):
                parse_target(bad)


class ReplayAgainstFakeApiTest(TempDirCase):
    def setUp(self):
        super().setUp()
        self.out, self.manifest = self.dataset(events=3000, seed=12, tenants=3)
        truth = load_json(os.path.join(self.out, "truth.json"))
        self.dashboards = {t: api_shape(b["dashboard"]) for t, b in truth["tenants"].items()}

    def test_sequential_replay_preserves_order_and_classifies_every_delivery(self):
        with FakeApi(self.out, dashboards=self.dashboards) as api:
            report = run_replay(self.out, "127.0.0.1", api.port, "sequential")
            self.assertEqual(report["sent"], 3000)
            c = report["classes"]
            self.assertEqual((c["mismatch"], c["unexpected_failure"]), (0, 0))
            expected_409 = sum(1 for x in lines(os.path.join(self.out, "expected.jsonl")) if x["status"] == 409)
            self.assertGreater(expected_409, 20)
            self.assertEqual(c["expected_conflict"], expected_409)           # distinct from failures
            self.assertEqual(c["ok"] + c["expected_conflict"], 3000)
            self.assertEqual(report["http_status"].get("409"), expected_409)
            # The exact delivery order and tenant header of events.jsonl.
            sent = [(r[0], r[1], r[2]) for r in api.requests]
            want = [(e["tenant"], "/v1/invoices" if e["op"] == "invoice" else "/v1/payment-events", e["body"])
                    for e in lines(os.path.join(self.out, "events.jsonl"))]
            self.assertEqual(sent, want)
            self.assertEqual(verify(self.out, "127.0.0.1", api.port)["differences"], 0)
            self.assertEqual(verify(self.out, "127.0.0.1", api.port, "invariants")["differences"], 0)
            by_label = report["by_injected_anomaly"]
            self.assertIn("conflicting_event_id", by_label)
            self.assertEqual(by_label["conflicting_event_id"].get("expected_conflict", 0),
                             sum(by_label["conflicting_event_id"].values()))

    def test_unexpected_failures_and_mismatches_are_not_confused_with_expected_conflicts(self):
        exps = list(lines(os.path.join(self.out, "expected.jsonl")))
        ok_seq = next(x["seq"] for x in exps if x["status"] == 202)
        conflict_seq = next(x["seq"] for x in exps if x["status"] == 409 and x.get("outcome") == "PAYMENT_CONFLICT")
        other = [x["seq"] for x in exps if x["status"] == 201][:3]
        faults = {ok_seq: ("status", 500),                                                    # server error
                  conflict_seq: ("swap", 202, {"ingestion": {"outcome": "ACCEPTED", "replayed": False,
                                                              "financial_effect": "RECEIPT_POSTED"},
                                               "reconciliation": {"status": "COMPLETED", "outcome": "MATCHED"}}),
                  other[0]: ("status", 400), other[1]: ("swap", 202, {"outcome": "CREATED"}),
                  other[2]: ("swap", 200, {"outcome": "CREATED", "wake_up": {"status": "COMPLETED"}})}
        with FakeApi(self.out, faults=faults) as api:
            report = run_replay(self.out, "127.0.0.1", api.port, "sequential", max_problems=100)
        c = report["classes"]
        self.assertEqual(c["unexpected_failure"], 2)      # HTTP 500 and HTTP 400
        self.assertEqual(c["mismatch"], 3)                # 409 expected but 202; 201 expected but 202; wrong outcome
        self.assertEqual(len(report["failure_examples"]), 2)
        self.assertEqual({m["seq"] for m in report["mismatch_examples"]}, {conflict_seq, other[1], other[2]})

    def test_reconciliation_failure_after_acceptance_is_an_unexpected_failure_not_a_rollback(self):
        exps = list(lines(os.path.join(self.out, "expected.jsonl")))
        seq = next(x["seq"] for x in exps if x["status"] == 202)
        doc = {"ingestion": {"outcome": "ACCEPTED"}, "reconciliation": {"status": "FAILED", "failure_kind": "UNEXPECTED"}}
        with FakeApi(self.out, faults={seq: ("swap", 202, doc)}) as api:
            report = run_replay(self.out, "127.0.0.1", api.port, "sequential", max_problems=100)
        self.assertEqual(report["classes"]["unexpected_failure"], 1)
        self.assertIn("reconciliation FAILED", report["failure_examples"][0]["reason"])

    def test_transport_errors_are_retried_then_reported(self):
        exps = list(lines(os.path.join(self.out, "expected.jsonl")))
        seq = exps[10]["seq"]
        with FakeApi(self.out, faults={seq: ("transport",)}) as api:
            # The fake drops the connection once; the client retries the same idempotent request.
            report = run_replay(self.out, "127.0.0.1", api.port, "sequential", max_problems=1000)
        self.assertEqual(report["transport_retries"], 1)
        self.assertEqual(report["classes"]["unexpected_failure"], 0)
        self.assertEqual(report["classes"]["mismatch"], 0)

    def test_the_run_aborts_after_too_many_problems(self):
        faults = {x["seq"]: ("status", 500) for x in lines(os.path.join(self.out, "expected.jsonl"))}
        with FakeApi(self.out, faults=faults) as api:
            report = run_replay(self.out, "127.0.0.1", api.port, "sequential", max_problems=5)
        self.assertTrue(report["aborted_after_too_many_problems"])
        self.assertEqual(report["sent"], 6)

    def test_keyed_concurrency_keeps_each_scenario_in_order(self):
        with FakeApi(self.out, dashboards=self.dashboards) as api:
            report = run_replay(self.out, "127.0.0.1", api.port, "keyed", workers=6)
            c = report["classes"]
            self.assertEqual((c["mismatch"], c["unexpected_failure"]), (0, 0))
            self.assertEqual(report["sent"], 3000)
            self.assertEqual(verify(self.out, "127.0.0.1", api.port)["differences"], 0)
            order = defaultdict(list)
            for _tenant, _path, body in api.requests:
                order[(body.get("external_ref") or body["payment_ref"]).split("-")[1]].append(body)
            file_order = defaultdict(list)
            for e in lines(os.path.join(self.out, "events.jsonl")):
                b = e["body"]
                file_order[(b.get("external_ref") or b["payment_ref"]).split("-")[1]].append(b)
            self.assertEqual(order, file_order)

    def test_verify_reports_differences_and_invariants_survive_a_different_order(self):
        wrong = json.loads(json.dumps(self.dashboards))
        tenant = next(iter(wrong))
        wrong[tenant]["invoices"]["totals"]["USD"]["amount_minor"] = "1"
        with FakeApi(self.out, dashboards=wrong) as api:
            result = verify(self.out, "127.0.0.1", api.port)
        self.assertEqual(result["differences"], 1)
        self.assertEqual(result["examples"][0]["field"], "invoices.amount_minor")
        # Same invariants, different allocation counts/states (as after a different delivery order).
        shifted = json.loads(json.dumps(self.dashboards))
        for d in shifted.values():
            d["allocations"]["count"] += 1
            d["payments"]["by_reconciliation_state"]["RECONCILED"] += 1
            d["payments"]["by_reconciliation_state"]["NEEDS_REVIEW"] -= 1
        with FakeApi(self.out, dashboards=shifted) as api:
            self.assertGreater(verify(self.out, "127.0.0.1", api.port, "full")["differences"], 0)
            self.assertEqual(verify(self.out, "127.0.0.1", api.port, "invariants")["differences"], 0)

    def test_tenants_must_exist_and_be_empty(self):
        with FakeApi(self.out) as api:                      # no dashboards: every tenant is unknown
            c = Client("127.0.0.1", api.port)
            self.addCleanup(c.close)
            with self.assertRaises(Refused) as ctx:
                ensure_clean_tenants(c, self.manifest["tenants"])
            self.assertIn("does not exist", str(ctx.exception))
        dirty = json.loads(json.dumps(self.dashboards))
        for d in dirty.values():
            d["invoices"]["count"] = 0
            d["payments"]["count"] = 0
            d["payment_events"] = dict(d["payment_events"], stored=0)
        first = next(iter(dirty))
        dirty[first]["payments"]["count"] = 3
        with FakeApi(self.out, dashboards=dirty) as api:
            c = Client("127.0.0.1", api.port)
            self.addCleanup(c.close)
            with self.assertRaises(Refused) as ctx:
                ensure_clean_tenants(c, self.manifest["tenants"])
            self.assertIn("not empty", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
