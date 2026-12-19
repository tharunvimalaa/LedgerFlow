import json
import os
import unittest
from collections import defaultdict

from fake_api import FakeApi, api_shape
from helpers import TempDirCase, lines, load_json
from ledgersim.replay import (MISMATCH, OK, Client, Refused, classify, ensure_clean_tenants, parse_target, run_replay,
                              verify)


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


class RetryAccountingTest(TempDirCase):
    """First-attempt success, success after retry, expected conflict and genuine failure are kept apart.

    The stand-in server can lose a response after committing the request, so the client's identical resubmission
    is answered as a replay, exactly as the real API does (see LedgerSimFixtureIT for the real system)."""

    def setUp(self):
        super().setUp()
        self.out, self.manifest = self.dataset(events=2000, seed=21, tenants=3)
        self.exps = list(lines(os.path.join(self.out, "expected.jsonl")))
        truth = load_json(os.path.join(self.out, "truth.json"))
        self.dashboards = {t: api_shape(b["dashboard"]) for t, b in truth["tenants"].items()}

    def first_time_payment_per_reconciliation_outcome(self):
        seen = {}
        for x in self.exps:
            if x["status"] == 202 and not x["replayed"] and x["effect"] == "RECEIPT_POSTED":
                seen.setdefault(x["reconciliation"], x["seq"])
        return seen

    def replay(self, faults, mode="sequential", retries=3, **kw):
        with FakeApi(self.out, faults=faults, dashboards=self.dashboards) as api:
            report = run_replay(self.out, "127.0.0.1", api.port, mode, workers=4, max_problems=1000,
                                retries=retries, backoff=0, **kw)
            return report, api, verify(self.out, "127.0.0.1", api.port)

    def assert_partition(self, report):
        self.assertEqual(sum(report["accounting"].values()), report["sent"])

    def test_a_lost_response_after_acceptance_is_recovered_by_an_identical_resubmission_not_a_new_effect(self):
        by_outcome = self.first_time_payment_per_reconciliation_outcome()
        self.assertGreaterEqual(len(by_outcome), 4)           # matched, residual, awaiting invoice, several reviews
        invoice_seq = next(x["seq"] for x in self.exps if x["status"] == 201)
        lost = set(by_outcome.values()) | {invoice_seq}
        report, api, verification = self.replay({seq: ("lose_response",) for seq in lost})
        rec = report["recovery"]
        self.assertEqual(rec["recovered_by_idempotent_retry"], len(lost))
        self.assertEqual(rec["confirmed_replay"], len(lost))
        self.assertEqual(rec["success_after_retry"], 0)
        self.assertEqual(api.replays, len(lost))                  # each was answered once, as a replay
        # Not first-attempt successes, not mismatches, not failures.
        self.assertEqual(report["accounting"]["first_attempt_success"] + report["accounting"]["expected_conflict"],
                         report["sent"] - len(lost))
        self.assertEqual((report["classes"]["mismatch"], report["classes"]["unexpected_failure"]), (0, 0))
        self.assert_partition(report)
        listed = {d["seq"]: d for d in rec["deliveries"]}
        self.assertEqual(set(listed), lost)
        self.assertTrue(all(d["result"] == "confirmed_replay" and d["attempts"] == 2
                            and d["failed_attempts"] == ["transport:RemoteDisconnected"] for d in listed.values()))
        self.assertEqual(verification["differences"], 0)          # the totals are those of exactly one effect each

    def test_temporary_503s_then_success_is_labelled_success_after_retry_not_a_first_commit(self):
        seqs = [x["seq"] for x in self.exps if x["status"] == 202][:2] + [next(x["seq"] for x in self.exps if x["status"] == 201)]
        report, api, verification = self.replay({seq: ("unavailable", 2) for seq in seqs})
        rec = report["recovery"]
        self.assertEqual(rec["recovered_by_idempotent_retry"], 3)
        self.assertEqual(rec["confirmed_replay"], 0)            # no replay was reported
        self.assertEqual(rec["success_after_retry"], 3)         # when the effect committed is not established
        self.assertEqual(api.replays, 0)
        self.assertEqual(report["transport_retries"], 6)
        for d in rec["deliveries"]:
            self.assertEqual((d["attempts"], d["failed_attempts"], d["result"]),
                             (3, ["http:503", "http:503"], "success_after_retry"))
        self.assertEqual((report["classes"]["mismatch"], report["classes"]["unexpected_failure"]), (0, 0))
        self.assert_partition(report)
        self.assertEqual(verification["differences"], 0)

    def test_a_transport_error_on_an_expected_conflict_is_a_recovery_and_stays_a_conflict(self):
        conflict = next(x["seq"] for x in self.exps if x["status"] == 409)
        report, _api, _ = self.replay({conflict: ("lose_response",)})
        self.assertEqual(report["recovery"]["expected_rejection_after_retry"], 1)
        self.assertEqual(report["accounting"]["recovered_by_idempotent_retry"], 1)
        expected_409 = sum(1 for x in self.exps if x["status"] == 409)
        self.assertEqual(report["accounting"]["expected_conflict"], expected_409 - 1)    # first-attempt conflicts only
        self.assertEqual(report["classes"]["expected_conflict"], expected_409)           # the class is unchanged
        self.assertEqual(report["classes"]["unexpected_failure"], 0)
        self.assert_partition(report)

    def test_retry_exhaustion_is_a_genuine_failure_with_an_unknown_outcome_never_a_success(self):
        unavailable, lost = [x["seq"] for x in self.exps if x["status"] == 202][:2]
        faults = {unavailable: ("unavailable", 99), lost: ("lose_response", 99)}
        report, api, _ = self.replay(faults, retries=2)
        self.assertEqual(report["classes"]["unexpected_failure"], 2)
        self.assertEqual(report["accounting"]["genuine_failure"], 2)
        self.assertEqual(report["accounting"]["recovered_by_idempotent_retry"], 0)
        rec = report["recovery"]
        self.assertEqual(rec["retry_exhausted"], 2)
        self.assertEqual(rec["unknown_outcome"], 2)
        self.assertEqual({d["seq"]: d["attempts"] for d in rec["deliveries"]}, {unavailable: 3, lost: 3})
        self.assertTrue(all(d["result"] == "unknown_outcome" for d in rec["deliveries"]))
        self.assertTrue(all(f["retry_exhausted"] and len(f["attempt_history"]) == 3 for f in report["failure_examples"]))
        self.assertEqual(report["http_status"].get("503"), 1)
        self.assertEqual(report["http_status"].get("0"), 1)
        self.assert_partition(report)
        self.assertTrue(report["complete"])

    def test_zero_retries_means_the_first_ambiguous_failure_is_final(self):
        seq = next(x["seq"] for x in self.exps if x["status"] == 202)
        report, _api, _ = self.replay({seq: ("transport",)}, retries=0)
        self.assertEqual(report["accounting"]["genuine_failure"], 1)
        self.assertEqual(report["recovery"]["retry_exhausted"], 1)
        self.assertEqual(report["recovery"]["unknown_outcome"], 1)
        self.assertEqual(report["recovery"]["deliveries"][0]["attempts"], 1)

    def test_accounting_adds_up_under_keyed_concurrency(self):
        pays = [x["seq"] for x in self.exps if x["status"] == 202][:30]
        faults = {seq: ("lose_response",) if i % 2 else ("unavailable", 1) for i, seq in enumerate(pays)}
        report, _api, verification = self.replay(faults, mode="keyed")
        self.assertEqual(report["accounting"]["recovered_by_idempotent_retry"], 30)
        self.assertEqual(report["recovery"]["confirmed_replay"], 15)
        self.assertEqual(report["recovery"]["success_after_retry"], 15)
        self.assertEqual(report["accounting"]["genuine_failure"] + report["accounting"]["mismatch"], 0)
        self.assert_partition(report)
        self.assertEqual(verification["differences"], 0)

    def test_a_wrong_answer_after_a_retry_is_a_mismatch_and_never_a_recovery(self):
        seq = next(x["seq"] for x in self.exps if x["status"] == 202 and not x["replayed"])
        wrong = ("swap", 202, {"ingestion": {"outcome": "ACCEPTED", "replayed": True, "financial_effect": "RECEIPT_POSTED"},
                               "reconciliation": {"status": "COMPLETED", "outcome": "UNCHANGED_RECONCILED"}})
        # The first attempt failed ambiguously; the retry answers with a second posting: wrong, whatever the history.
        from ledgersim.replay import Reply, Stats
        stats = Stats()
        ev = {"seq": seq, "tenant": "t", "op": "payment-event", "injected": None}
        exp = next(x for x in self.exps if x["seq"] == seq)
        stats.record(ev, exp, Reply(wrong[1], wrong[2], ["transport:RemoteDisconnected"]))
        r = stats.report()
        self.assertEqual((r["accounting"]["mismatch"], r["accounting"]["recovered_by_idempotent_retry"]), (1, 0))
        self.assertEqual(r["recovery"]["mismatch_after_retry"], 1)
        self.assertEqual(r["recovery"]["deliveries"][0]["result"], "mismatch_after_retry")

    def test_the_replay_allowance_is_narrow(self):
        """Only a retried delivery may see its own replay, and only the exact replay of what was expected."""
        exp = next(x for x in self.exps if x["status"] == 202 and not x["replayed"] and x["reconciliation"] == "MATCHED")
        replay = {"ingestion": {"outcome": exp["outcome"], "replayed": True, "financial_effect": "NONE"},
                  "reconciliation": {"status": "COMPLETED", "outcome": "UNCHANGED_RECONCILED"}}
        self.assertEqual(classify(exp, 202, replay, recovered=True), (OK, None, True))
        self.assertEqual(classify(exp, 202, replay)[0], MISMATCH)                    # an ordinary delivery: no excuse
        for name, change in (("a second receipt posted", ("ingestion", "financial_effect", "RECEIPT_POSTED")),
                             ("another outcome", ("ingestion", "outcome", "DUPLICATE_PAYMENT")),
                             ("another reconciliation", ("reconciliation", "outcome", "UNCHANGED_NEEDS_REVIEW")),
                             ("an unknown reconciliation", ("reconciliation", "outcome", "MATCHED_WITH_RESIDUAL"))):
            with self.subTest(name):
                doc = json.loads(json.dumps(replay))
                doc[change[0]][change[1]] = change[2]
                self.assertEqual(classify(exp, 202, doc, recovered=True)[0], MISMATCH)
        # A retried delivery that still reports a first-time posting is also fine (nothing had been committed) ...
        first = {"ingestion": {"outcome": exp["outcome"], "replayed": False, "financial_effect": "RECEIPT_POSTED"},
                 "reconciliation": {"status": "COMPLETED", "outcome": "MATCHED"}}
        first["reconciliation"].update(applied_minor=exp["applied_minor"], residual_minor=exp["residual_minor"])
        self.assertEqual(classify(exp, 202, first, recovered=True), (OK, None, False))
        # ... but a wrong applied amount is not.
        first["reconciliation"]["applied_minor"] = "1"
        self.assertEqual(classify(exp, 202, first, recovered=True)[0], MISMATCH)
        # An invoice created on the first attempt answers its resubmission 200 REPLAYED; nothing else is accepted.
        inv = next(x for x in self.exps if x["status"] == 201)
        self.assertEqual(classify(inv, 200, {"outcome": "REPLAYED"}, recovered=True), (OK, None, True))
        self.assertEqual(classify(inv, 200, {"outcome": "REPLAYED"})[0], MISMATCH)
        self.assertEqual(classify(inv, 200, {"outcome": "CREATED"}, recovered=True)[0], MISMATCH)
        # 5xx and transport errors are never successes, whatever the history.
        self.assertEqual(classify(exp, 503, {}, recovered=True)[0], "unexpected_failure")
        self.assertEqual(classify(exp, 0, {}, recovered=True)[0], "unexpected_failure")


if __name__ == "__main__":
    unittest.main()
