"""1F review corrections: dataset integrity, replay completeness, amount limits, zero-activity tenants."""

import contextlib
import hashlib
import io
import json
import os
import subprocess
import sys
import unittest

from fake_api import FakeApi, api_shape
from helpers import TempDirCase, lines, load_json, read_bytes
from ledgersim import cli
from ledgersim.config import ConfigError, MIN_SUPPORTED_AMOUNT, Workload
from ledgersim.generate import generate
from ledgersim.replay import Refused, check_dataset, run_replay, validate_manifest, verify

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))


def rewrite(out, name, data, manifest_too=True):
    """Replace a dataset file; optionally make the manifest agree (so only the structural checks can object)."""
    with open(os.path.join(out, name), "wb") as f:
        f.write(data)
    if manifest_too:
        m = load_json(os.path.join(out, "manifest.json"))
        m["files"][name] = {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data),
                            "lines": data.count(b"\n")}
        save_manifest(out, m)


def save_manifest(out, m):
    with open(os.path.join(out, "manifest.json"), "w", encoding="utf-8") as f:
        json.dump(m, f)


class DatasetIntegrityTest(TempDirCase):
    def setUp(self):
        super().setUp()
        self.out, self.m = self.dataset(events=600, seed=31)

    def refused(self, fragment):
        with self.assertRaises(Refused) as ctx:
            check_dataset(self.out)
        self.assertIn(fragment, str(ctx.exception))

    def test_a_complete_dataset_passes(self):
        self.assertEqual(check_dataset(self.out)["counts"]["events"], 600)

    def test_the_complete_file_set_is_required(self):
        m = load_json(os.path.join(self.out, "manifest.json"))
        del m["files"]["truth.json"]
        save_manifest(self.out, m)
        self.refused("exactly")
        m["files"]["truth.json"] = self.m["files"]["truth.json"]
        m["files"]["../escape.txt"] = self.m["files"]["truth.json"]
        save_manifest(self.out, m)
        self.refused("exactly")

    def test_a_missing_file_is_refused(self):
        os.remove(os.path.join(self.out, "expected.jsonl"))
        self.refused("expected.jsonl is missing")

    def test_a_truncated_expectation_file_is_refused_even_with_a_matching_manifest(self):
        data = read_bytes(os.path.join(self.out, "expected.jsonl")).splitlines(keepends=True)
        rewrite(self.out, "expected.jsonl", b"".join(data[:-1]))
        self.refused("must be equal")

    def test_misaligned_sequence_numbers_are_refused_before_anything_is_sent(self):
        data = read_bytes(os.path.join(self.out, "expected.jsonl")).splitlines(keepends=True)
        data[10], data[11] = data[11], data[10]                      # same line count, wrong order
        rewrite(self.out, "expected.jsonl", b"".join(data))
        self.refused("does not carry seq")

    def test_modified_content_and_manifest_inconsistencies_are_refused(self):
        m = load_json(os.path.join(self.out, "manifest.json"))
        for mutate, fragment in (
                (lambda x: x["counts"].update(events=599), "must be equal"),
                (lambda x: x.update(tenants=["sim-t0001", "x\r\nHost: evil", "sim-t0003"]), "tenant"),
                (lambda x: x.update(workload_sha256="0" * 64), "workload"),
                (lambda x: x["workload"].update(seed=99), "workload"),
                (lambda x: x["generator"].update(name="other"), "not a LedgerSim manifest"),
                (lambda x: x.update(format_version=2), "format_version"),
                (lambda x: x["files"]["events.jsonl"].update(sha256="short"), "incomplete")):
            broken = json.loads(json.dumps(m))
            mutate(broken)
            save_manifest(self.out, broken)
            with self.subTest(fragment), self.assertRaises(Refused) as ctx:
                check_dataset(self.out)
            self.assertIn(fragment, str(ctx.exception))
        save_manifest(self.out, m)
        check_dataset(self.out)

    def test_truth_without_a_manifest_tenant_is_refused(self):
        truth = load_json(os.path.join(self.out, "truth.json"))
        del truth["tenants"]["sim-t0002"]
        rewrite(self.out, "truth.json", (json.dumps(truth, indent=1, sort_keys=True) + "\n").encode())
        self.refused("no ground truth for tenant")

    def test_verify_and_replay_commands_refuse_an_invalid_dataset_without_connecting(self):
        data = read_bytes(os.path.join(self.out, "expected.jsonl")).splitlines(keepends=True)
        rewrite(self.out, "expected.jsonl", b"".join(data[:-1]))
        for args in (["verify", self.out, "--base-url", "http://127.0.0.1:9"],
                     ["replay", self.out, "--base-url", "http://127.0.0.1:9", "--execute",
                      "--target-is-disposable-database"]):
            r = subprocess.run([sys.executable, "-m", "ledgersim", *args], cwd=ROOT, capture_output=True, text=True)
            self.assertEqual(r.returncode, 2, args)
            self.assertIn("invalid dataset", r.stderr)
            self.assertNotIn("Connection", r.stderr)

    def test_a_stream_that_is_short_misaligned_or_foreign_never_replays_as_complete(self):
        # Bypass check_dataset (as a caller of run_replay could): the stream itself must object.
        data = read_bytes(os.path.join(self.out, "events.jsonl")).splitlines(keepends=True)
        bad = {"short": b"".join(data[:-1]), "gap": b"".join(data[:5] + data[6:]),
               "foreign tenant": b"".join(data).replace(b'"tenant":"sim-t0001"', b'"tenant":"other-t1"', 1)}
        for label, blob in bad.items():
            out, _ = self.dataset("copy-" + label.replace(" ", "-"), events=600, seed=31)
            with open(os.path.join(out, "events.jsonl"), "wb") as f:
                f.write(blob)
            with self.subTest(label), FakeApi(out) as api, self.assertRaises(Refused):
                run_replay(out, "127.0.0.1", api.port, "sequential")


class ReplayCompletenessTest(TempDirCase):
    def setUp(self):
        super().setUp()
        self.out, self.m = self.dataset(events=800, seed=17, tenants=3)
        truth = load_json(os.path.join(self.out, "truth.json"))
        self.dashboards = {t: api_shape(b["dashboard"]) for t, b in truth["tenants"].items()}

    def test_success_requires_every_delivery_to_be_processed(self):
        with FakeApi(self.out, dashboards=self.dashboards) as api:
            with contextlib.redirect_stdout(io.StringIO()):
                rc = cli.main(["replay", self.out, "--base-url", "http://127.0.0.1:%d" % api.port, "--execute",
                               "--target-is-disposable-database", "--allow-nonempty-tenants", "--verify"])
            self.assertEqual(rc, 0)
            report = load_json(os.path.join(self.out, "replay-report.json"))
            self.assertTrue(report["complete"])
            self.assertEqual(report["sent"], 800)
            self.assertEqual(report["verification"]["tenants_checked"], 3)

    def test_an_aborted_run_is_incomplete_and_fails_even_when_nothing_mismatched(self):
        # Every response is correct, but the run is cut short by the problem limit: --max-problems 0
        # with one early failure leaves most deliveries unsent.
        first_ok = next(x["seq"] for x in lines(os.path.join(self.out, "expected.jsonl")) if x["status"] == 202)
        for mode in ("sequential", "keyed"):
            with self.subTest(mode), FakeApi(self.out, faults={first_ok: ("status", 500)}) as api:
                report = run_replay(self.out, "127.0.0.1", api.port, mode, workers=3, max_problems=0)
                self.assertTrue(report["aborted_after_too_many_problems"])
                self.assertFalse(report["complete"])
                self.assertLess(report["sent"], 800)

    def test_exit_code_is_nonzero_when_incomplete_or_unverified(self):
        first_ok = next(x["seq"] for x in lines(os.path.join(self.out, "expected.jsonl")) if x["status"] == 202)
        with FakeApi(self.out, faults={first_ok: ("status", 500)}) as api:
            with contextlib.redirect_stdout(io.StringIO()):
                rc = cli.main(["replay", self.out, "--base-url", "http://127.0.0.1:%d" % api.port, "--execute",
                               "--target-is-disposable-database", "--allow-nonempty-tenants", "--max-problems", "0"])
        self.assertEqual(rc, 1)
        self.assertFalse(load_json(os.path.join(self.out, "replay-report.json"))["complete"])


class AmountLimitsTest(TempDirCase):
    def test_amounts_that_cannot_support_installments_are_refused(self):
        self.assertEqual(MIN_SUPPORTED_AMOUNT, 10)
        for lo in (0, 1, 2, 5, 9):
            with self.subTest(lo), self.assertRaises(ConfigError) as ctx:
                Workload(min_amount_minor=lo, max_amount_minor=1000).validate()
            self.assertIn("installments", str(ctx.exception))
        for bad in (dict(min_amount_minor=10, max_amount_minor=10), dict(min_amount_minor=11, max_amount_minor=10),
                    dict(min_amount_minor=10, max_amount_minor=(1 << 62) + 1)):
            with self.subTest(bad), self.assertRaises(ConfigError):
                Workload(**bad).validate()

    def test_the_smallest_supported_invoices_support_every_scenario_kind(self):
        # min 10, max 11: every invoice is exactly 10 (when not "large"); partial, installments and overpayment must all work.
        out, m = self.dataset(events=6000, seed=2, min_amount_minor=10, max_amount_minor=11, large_amount_rate=0.0,
                              tenants=2)
        kinds = m["counts"]["scenarios_by_kind"]
        for kind in ("exact", "partial", "multi", "multi_over", "overpay"):
            self.assertGreater(kinds.get(kind, 0), 50, kind)
        invoice_amounts = set()
        for e in lines(os.path.join(out, "events.jsonl")):
            b = e["body"]
            self.assertGreaterEqual(b["amount_minor"], 1)
            if e["op"] == "invoice" and not e["injected"]:
                invoice_amounts.add(b["amount_minor"])
        self.assertEqual(invoice_amounts, {10})
        truth = load_json(os.path.join(out, "truth.json"))
        for tenant, block in truth["tenants"].items():     # oracle and template invariants still agree
            inv, d = truth["invariants"]["tenants"][tenant], block["dashboard"]
            self.assertEqual(d["allocations"]["amount_minor"], inv["allocated"])
            self.assertEqual(d["payments"]["received_minor"], inv["received"])

    def test_every_kind_alone_at_the_minimum_and_at_the_maximum(self):
        for lo, hi, rate in ((10, 11, 0.0), (10, 1 << 62, 1.0), (1 << 61, 1 << 62, 1.0)):
            for kind in ("partial", "multi", "multi_over", "overpay", "exact"):
                with self.subTest(lo=lo, hi=hi, kind=kind):
                    out, _ = self.dataset("k-%s-%d-%d" % (kind, lo, hi), events=300, seed=5, min_amount_minor=lo,
                                          max_amount_minor=hi, large_amount_rate=rate, kind_weights=((kind, 1),))
                    for e in lines(os.path.join(out, "events.jsonl")):
                        self.assertTrue(1 <= e["body"]["amount_minor"] < (1 << 63))
                    truth = load_json(os.path.join(out, "truth.json"))
                    for tenant, block in truth["tenants"].items():
                        inv, d = truth["invariants"]["tenants"][tenant], block["dashboard"]
                        self.assertEqual(d["allocations"]["amount_minor"], inv["allocated"])
                        self.assertEqual(d["payments"]["unapplied_minor"], inv["unapplied"])

    def test_cli_refuses_a_too_small_minimum(self):
        r = subprocess.run([sys.executable, "-m", "ledgersim", "generate", "--min-amount", "5", "--out",
                            os.path.join(self.tmp, "x")], cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(r.returncode, 2)
        self.assertIn("installments", r.stderr)


class ZeroActivityTenantTest(TempDirCase):
    def setUp(self):
        super().setUp()
        # 40 tenants, 3x skew, 120 events: most tenants never receive a delivery.
        self.out, self.m = self.dataset(events=120, seed=4, tenants=40, distribution="skewed", skew=3)
        self.truth = load_json(os.path.join(self.out, "truth.json"))
        self.idle = [t for t, n in self.m["counts"]["events_by_tenant"].items() if n == 0]

    def test_idle_tenants_exist_and_have_explicit_all_zero_truth(self):
        self.assertGreater(len(self.idle), 10)
        self.assertEqual(set(self.truth["tenants"]), set(self.m["tenants"]))
        self.assertEqual(set(self.truth["invariants"]["tenants"]), set(self.m["tenants"]))
        for t in self.idle:
            d = self.truth["tenants"][t]["dashboard"]
            self.assertEqual(self.truth["tenants"][t]["deliveries"]["total"], 0)
            self.assertEqual((d["invoices"]["count"], d["payments"]["count"], d["allocations"]["count"],
                              d["payment_events"]["stored"], d["review_items"]["open"]), (0, 0, 0, 0, 0))
            self.assertEqual((d["invoices"]["amount_minor"], d["payments"]["received_minor"]), ("0", "0"))
            self.assertEqual(self.truth["invariants"]["tenants"][t]["invoices"], 0)
        check_dataset(self.out)

    def test_verification_checks_idle_tenants_and_detects_a_leak_into_one(self):
        dashboards = {t: api_shape(b["dashboard"]) for t, b in self.truth["tenants"].items()}
        with FakeApi(self.out, dashboards=dashboards) as api:
            result = verify(self.out, "127.0.0.1", api.port)
            self.assertEqual(result["differences"], 0)
            self.assertEqual(result["tenants_checked"], 40)
        leaked = json.loads(json.dumps(dashboards))
        leaked[self.idle[0]]["payments"]["count"] = 1
        leaked[self.idle[0]]["payments"]["totals"]["USD"]["received_minor"] = "5"
        with FakeApi(self.out, dashboards=leaked) as api:
            result = verify(self.out, "127.0.0.1", api.port)
            self.assertEqual(result["differences"], 2)
            self.assertTrue(all(d["tenant"] == self.idle[0] for d in result["examples"]))
            self.assertEqual(verify(self.out, "127.0.0.1", api.port, "invariants")["differences"], 2)  # payments, received
        missing = {t: d for t, d in dashboards.items() if t != self.idle[1]}
        with FakeApi(self.out, dashboards=missing) as api:                  # an idle tenant the API cannot read
            self.assertEqual(verify(self.out, "127.0.0.1", api.port)["differences"], 1)

    def test_a_dataset_from_the_previous_generator_without_idle_truth_is_refused(self):
        truth = load_json(os.path.join(self.out, "truth.json"))
        for t in self.idle:
            del truth["tenants"][t]
        rewrite(self.out, "truth.json", (json.dumps(truth, indent=1, sort_keys=True) + "\n").encode())
        with self.assertRaises(Refused):
            check_dataset(self.out)


class VersionTest(TempDirCase):
    def test_generator_version_is_recorded(self):
        _, m = self.dataset(events=100)
        self.assertEqual(m["generator"]["version"], "1.0.1")


if __name__ == "__main__":
    unittest.main()
