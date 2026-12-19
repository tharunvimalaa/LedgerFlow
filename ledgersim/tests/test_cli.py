import json
import os
import subprocess
import sys
import unittest

from helpers import TempDirCase

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))


def cli(*args, check=False):
    return subprocess.run([sys.executable, "-m", "ledgersim", *args], cwd=ROOT, capture_output=True, text=True,
                          check=check)


class CliTest(TempDirCase):
    def test_generate_check_and_tenants(self):
        out = os.path.join(self.tmp, "d")
        r = cli("generate", "--events", "1k", "--seed", "3", "--tenants", "2", "--tenant-prefix", "demo", "--out", out)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(json.loads(r.stdout)["events"], 1000)
        self.assertEqual(cli("check", out).returncode, 0)
        self.assertEqual(cli("tenants", out).stdout.strip(), "demo-t0001,demo-t0002")
        again = cli("generate", "--events", "1k", "--out", out)
        self.assertEqual(again.returncode, 2)                       # refuses to replace without --force
        self.assertIn("--force", again.stderr)

    def test_bad_workloads_are_refused_with_exit_code_2(self):
        out = os.path.join(self.tmp, "x")
        for extra in (["--events", "0"], ["--events", "ten"], ["--tenants", "0"], ["--early-rate", "2"],
                      ["--weights", "bogus=1"], ["--tenant-prefix", "UPPER"]):
            r = cli("generate", "--out", out, *extra)
            self.assertEqual(r.returncode, 2, extra)
            self.assertIn("refused", r.stderr)

    def test_replay_is_a_dry_run_unless_explicitly_executed_against_a_loopback_target(self):
        out = os.path.join(self.tmp, "d")
        cli("generate", "--events", "100", "--out", out, check=True)
        # A closed port: a dry run must not even try to connect.
        r = cli("replay", out, "--base-url", "http://127.0.0.1:9")
        self.assertEqual(r.returncode, 0)
        self.assertTrue(json.loads(r.stdout)["dry_run"])
        r = cli("replay", out, "--base-url", "http://127.0.0.1:9", "--execute")
        self.assertEqual(r.returncode, 2)                           # --execute alone is not enough
        self.assertIn("dry_run", r.stdout)
        r = cli("replay", out, "--base-url", "http://203.0.113.5:8080", "--execute", "--target-is-disposable-database")
        self.assertEqual(r.returncode, 2)
        self.assertIn("local demonstration environment", r.stderr)
        for bad in ("11", "-1"):
            r = cli("replay", out, "--base-url", "http://127.0.0.1:9", "--execute", "--target-is-disposable-database",
                    "--retries", bad)
            self.assertEqual(r.returncode, 2, bad)
            self.assertIn("--retries", r.stderr)
        self.assertFalse(os.path.exists(os.path.join(out, "replay-report.json")))

    def test_replay_refuses_a_dataset_that_does_not_match_its_manifest(self):
        out = os.path.join(self.tmp, "d")
        cli("generate", "--events", "100", "--out", out, check=True)
        with open(os.path.join(out, "events.jsonl"), "ab") as f:
            f.write(b"{}\n")
        r = cli("replay", out, "--base-url", "http://127.0.0.1:9", "--execute", "--target-is-disposable-database")
        self.assertEqual(r.returncode, 2)
        self.assertIn("does not match the manifest", r.stderr)

    def test_default_output_location_is_ignored_by_git(self):
        r = subprocess.run(["git", "check-ignore", "-q", "ledgersim/out/anything/events.jsonl"], cwd=ROOT + "/..")
        self.assertEqual(r.returncode, 0)


class MemoryBoundTest(TempDirCase):
    def test_peak_memory_does_not_grow_with_the_workload(self):
        """RSS of a separate process for 50k and 500k events: 10x the events, about the same memory."""
        peaks = {}
        for n in ("50k", "500k"):
            out = os.path.join(self.tmp, n)
            r = cli("generate", "--events", n, "--seed", "1", "--out", out, check=True)
            info = json.loads(r.stdout)
            peaks[n] = info["peak_rss_mib"]
            self.assertLessEqual(info["streaming"]["peak_buffered_events"], 33)
        self.assertLess(peaks["500k"] - peaks["50k"], 10.0, peaks)
        self.assertLess(peaks["500k"], 80.0, peaks)


if __name__ == "__main__":
    unittest.main()
