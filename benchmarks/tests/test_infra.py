import argparse
import json
import os
import unittest
from unittest import mock

from benchhelpers import DatasetCase

from ledgerbench import dockerdb, environment, report, run as runmod
from ledgerbench.apiprocess import parse_gc_log, parse_prometheus
from ledgerbench.sampler import parse_cputime, parse_size
from ledgerbench.shell import CommandError
from ledgersim.replay import Refused


class ParsingTest(unittest.TestCase):
    def test_cpu_time_and_sizes(self):
        self.assertEqual(parse_cputime("0:12.34"), 12.34)
        self.assertEqual(parse_cputime("1:02:03"), 3723)
        self.assertEqual(parse_cputime("2-00:00:01"), 172801)
        self.assertEqual(parse_size("95.5MiB"), int(95.5 * 1024 ** 2))
        self.assertEqual(parse_size("28.4MB"), 28_400_000)
        self.assertIsNone(parse_size("n/a"))

    def test_prometheus_sums_labels_and_keeps_heap_only(self):
        text = '\n'.join([
            'jvm_memory_used_bytes{area="heap",id="G1 Eden Space"} 100.0',
            'jvm_memory_used_bytes{area="heap",id="G1 Old Gen"} 50.0',
            'jvm_memory_used_bytes{area="nonheap",id="Metaspace"} 999.0',
            'hikaricp_connections_active{pool="HikariPool-1"} 3.0',
            'jvm_gc_pause_seconds_max{action="a"} 0.5', 'jvm_gc_pause_seconds_max{action="b"} 0.2',
            'jvm_gc_pause_seconds_count{action="a"} 4.0', 'jvm_gc_pause_seconds_count{action="b"} 1.0',
            'something_else 7', 'process_cpu_usage NaN'])
        m = parse_prometheus(text)
        self.assertEqual(m["jvm_memory_used_bytes"], 150.0)
        self.assertEqual(m["hikaricp_connections_active"], 3.0)
        self.assertEqual(m["jvm_gc_pause_seconds_max"], 0.5)
        self.assertEqual(m["jvm_gc_pause_seconds_count"], 5.0)
        self.assertNotIn("something_else", m)
        self.assertNotIn("process_cpu_usage", m)

    def test_gc_log_totals_and_windows(self):
        import tempfile
        lines = ["[2026-12-19T12:00:00.000+0000][info][gc] Using G1",
                 "[2026-12-19T12:00:01.000+0000][info][gc] GC(0) Pause Young (Normal) (G1 Evacuation Pause) 24M->4M(512M) 3.000ms",
                 "[2026-12-19T12:00:05.000+0000][info][gc] GC(1) Pause Young (Normal) (G1 Evacuation Pause) 30M->5M(512M) 7.500ms",
                 "[2026-12-19T12:00:09.000+0000][info][gc] GC(2) Pause Remark 40M->40M(512M) 1.000ms"]
        with tempfile.NamedTemporaryFile("w", suffix=".log", delete=False) as f:
            f.write("\n".join(lines))
        self.addCleanup(os.unlink, f.name)
        self.assertEqual(parse_gc_log(f.name), {"pauses": 3, "total_pause_ms": 11.5, "max_pause_ms": 7.5})
        from datetime import datetime, timezone
        t = lambda s: datetime.strptime(s, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp()
        self.assertEqual(parse_gc_log(f.name, (t("2026-12-19T12:00:04"), t("2026-12-19T12:00:08"))),
                         {"pauses": 1, "total_pause_ms": 7.5, "max_pause_ms": 7.5})


class FakeDocker:
    def __init__(self, labels=None, listing=None):
        self.calls = []
        self.labels = labels
        self.listing = listing or {}

    def __call__(self, args, **kw):
        self.calls.append(list(args))
        if args[:3] == ["docker", "inspect", "-f"] or args[:4] == ["docker", "volume", "inspect", "-f"]:
            return self.labels if self.labels is not None else ""
        if args[:2] == ["docker", "ps"] and "--format" in args and "label=" + dockerdb.LABEL in args:
            return "\n".join(self.listing.get("containers", []))
        if args[:3] == ["docker", "volume", "ls"] and "label=" + dockerdb.LABEL in args:
            return "\n".join(self.listing.get("volumes", []))
        if "pg_isready" in args:
            return "127.0.0.1:5432 - accepting connections"
        return ""

    def removed(self):
        return [c for c in self.calls if c[:3] in (["docker", "rm", "-f"], ["docker", "volume", "rm"])]


class DisposableDatabaseTest(unittest.TestCase):
    def test_the_container_is_loopback_only_labelled_limited_and_never_the_live_one(self):
        d = FakeDocker()
        db = dockerdb.DisposableDatabase("20261219t000000-ab12", docker=d)
        db.start(timeout=5)
        run = next(c for c in d.calls if c[:3] == ["docker", "run", "-d"])
        self.assertIn("127.0.0.1:%d:5432" % db.port, run)
        self.assertIn("--label", run)
        self.assertEqual(run[run.index("--name") + 1], "ledgerflow-bench-20261219t000000-ab12")
        self.assertEqual((run[run.index("--cpus") + 1], run[run.index("--memory") + 1]), ("2", "1g"))
        self.assertFalse(any("fsync" in " ".join(c) or "synchronous_commit" in " ".join(c) for c in d.calls))   # defaults kept
        self.assertNotIn("ledgerflow-postgres", " ".join(" ".join(c) for c in d.calls))
        self.assertNotIn("ledgerflow-pgdata", " ".join(" ".join(c) for c in d.calls))

    def test_destroy_removes_only_what_this_run_owns(self):
        mine = FakeDocker(labels="rid\n")
        db = dockerdb.DisposableDatabase("rid", docker=mine)
        db.created = True
        report_ = db.destroy()
        self.assertIn(["docker", "rm", "-f", "ledgerflow-bench-rid"], mine.removed())
        self.assertIn(["docker", "volume", "rm", "-f", "ledgerflow-bench-rid"], mine.removed())
        self.assertTrue(report_["verified_gone"])
        other = FakeDocker(labels="someone-else\n")              # same name, another run's label: hands off
        db2 = dockerdb.DisposableDatabase("rid", docker=other)
        db2.created = True
        db2.destroy()
        self.assertNotIn(["docker", "rm", "-f", "ledgerflow-bench-rid"], other.removed())
        self.assertNotIn(["docker", "volume", "rm", "-f", "ledgerflow-bench-rid"], other.removed())

    def test_bulk_cleanup_ignores_anything_without_the_prefix(self):
        d = FakeDocker(listing={"containers": ["ledgerflow-postgres", "ledgerflow-bench-x", "freellmapi"],
                                "volumes": ["ledgerflow-pgdata", "ledgerflow-bench-x"]})
        containers, volumes = dockerdb.remove_benchmark_resources(d)
        self.assertEqual((containers, volumes), (["ledgerflow-bench-x"], ["ledgerflow-bench-x"]))
        self.assertEqual(sorted(c[-1] for c in d.removed()), ["ledgerflow-bench-x", "ledgerflow-bench-x"])


def good_settings():
    exp = environment.expected_triggers()
    return {"fsync": "on", "synchronous_commit": "on", "full_page_writes": "on", "data_checksums": "on",
            "applied_migrations": environment.expected_migrations(), "failed_migrations": 0, "overrides": [], "auto_conf_overrides": [],
            "triggers": [{"table": t, "name": n, "function": fn, "enabled": "O", "constraint": c}
                         for (t, n), (fn, c) in exp.items()],
            "roles": {"ledgerflow_runtime": {"rolsuper": False, "rolcreaterole": False, "rolcreatedb": False,
                                              "rolbypassrls": False, "rolreplication": False, "rolcanlogin": True},
                      "ledgerflow_migrator": {"rolsuper": False, "rolcreaterole": False, "rolcreatedb": False,
                                               "rolbypassrls": False, "rolreplication": False, "rolcanlogin": True}},
            "runtime_owned_relations": 0, "runtime_memberships": [], "runtime_forbidden_privileges": [],
            "application_session": {"current_user": "ledgerflow_runtime", "is_superuser": "off", "fsync": "on",
                                    "synchronous_commit": "on", "full_page_writes": "on",
                                    "session_replication_role": "origin", "default_transaction_read_only": "off",
                                    "can_disable_triggers_on_payments": False}}


class GuardTest(unittest.TestCase):
    def refused(self, mutate, expect):
        s = good_settings()
        mutate(s)
        with self.assertRaises(CommandError) as cm:
            environment.require_guards(s)
        self.assertIn(expect, str(cm.exception))

    def test_the_expected_triggers_come_from_the_migrations(self):
        exp = environment.expected_triggers()
        self.assertEqual(len(exp), 54)   # V2-V5: 28, V6: 4, V7: 6, V8: 0, V9 (retry): 9, V10 (recovery): 7
        self.assertEqual(exp[("outbox", "outbox_lifecycle")], ("ledger_outbox_transition", False))
        self.assertEqual(environment.expected_migrations(), 10)  # V9: retry and parking; V10: parked recovery
        self.assertEqual(exp[("consumer_recovery_state", "consumer_recovery_state_transition")],
                         ("ledger_recovery_state_guard", False))
        self.assertEqual(exp[("consumer_recovery_state", "consumer_recovery_state_history")],
                         ("ledger_recovery_state_history", False))
        self.assertEqual(exp[("consumer_recovery_events", "consumer_recovery_events_matches_state")],
                         ("ledger_recovery_event_before_insert", False))
        self.assertEqual(exp[("consumer_parked_notifications", "consumer_parked_notifications_matches_attempts")],
                         ("ledger_parked_notification_before_insert", False))
        self.assertEqual(exp[("consumer_retry_attempts", "consumer_retry_attempts_contiguous")],
                         ("ledger_retry_attempt_before_insert", False))
        self.assertEqual(exp[("consumer_processed_events", "consumer_processed_events_matches_record")],
                         ("ledger_processed_event_before_insert", False))
        self.assertEqual(exp[("journal_lines", "journal_lines_immutable_row")][0].startswith("ledger"), True)
        self.assertTrue(exp[("allocations", "allocations_verify_totals")][1])        # a deferred constraint trigger
        environment.require_guards(good_settings())

    def test_weakened_server_durability_is_refused(self):
        for k in ("fsync", "synchronous_commit", "full_page_writes", "data_checksums"):
            with self.subTest(k):
                self.refused(lambda s, k=k: s.update({k: "off"}), k)

    def test_the_application_connection_is_checked_not_just_the_server(self):
        for k in ("fsync", "synchronous_commit", "full_page_writes"):
            with self.subTest(k):
                self.refused(lambda s, k=k: s["application_session"].update({k: "off"}), "application session " + k)
        self.refused(lambda s: s["application_session"].update(session_replication_role="replica"), "triggers would not fire")
        self.refused(lambda s: s["application_session"].update(is_superuser="on"), "superuser")
        self.refused(lambda s: s["application_session"].update(can_disable_triggers_on_payments=True), "disable triggers")
        self.refused(lambda s: s["application_session"].update(current_user="ledgerflow_migrator"), "ran as")

    def test_role_or_database_level_overrides_of_durability_are_refused(self):
        self.refused(lambda s: s["overrides"].append({"role": "ledgerflow_runtime", "database": None,
                                                      "config": ["synchronous_commit=off"]}), "override synchronous_commit=off")
        self.refused(lambda s: s["overrides"].append({"role": None, "database": "ledgerflow", "config": ["fsync=off"]}), "fsync=off")
        self.refused(lambda s: s["auto_conf_overrides"].append("fsync=off"), "postgresql.auto.conf")

    def test_missing_disabled_replaced_or_extra_triggers_are_refused(self):
        self.refused(lambda s: s["triggers"].pop(0), "is missing")
        def disable(s):
            s["triggers"][3]["enabled"] = "D"
        self.refused(disable, "is not enabled")
        def replica_only(s):
            s["triggers"][4]["enabled"] = "R"
        self.refused(replica_only, "is not enabled")
        def other_function(s):
            s["triggers"][5]["function"] = "do_nothing"
        self.refused(other_function, "runs do_nothing")
        self.refused(lambda s: s["triggers"].append({"table": "payments", "name": "extra", "function": "f", "enabled": "O",
                                                      "constraint": False}), "unexpected trigger extra")
        def not_constraint(s):
            s["triggers"][6]["constraint"] = not s["triggers"][6]["constraint"]
        self.refused(not_constraint, "constraint-trigger kind")

    def test_a_weak_migration_parse_cannot_pass(self):
        with self.assertRaises(CommandError) as cm:
            environment.require_guards(good_settings(), expected={})
        self.assertIn("cannot be trusted", str(cm.exception))

    def test_runtime_role_restrictions_are_enforced(self):
        for flag in ("rolsuper", "rolcreaterole", "rolcreatedb", "rolbypassrls", "rolreplication"):
            with self.subTest(flag):
                self.refused(lambda s, f=flag: s["roles"]["ledgerflow_runtime"].update({f: True}), "runtime role has " + flag)
        self.refused(lambda s: s["roles"]["ledgerflow_migrator"].update(rolsuper=True), "migrator role has rolsuper")
        self.refused(lambda s: s.update(runtime_owned_relations=2), "owns 2 relations")
        self.refused(lambda s: s.update(runtime_memberships=["ledgerflow_migrator"]), "member of")
        self.refused(lambda s: s.update(runtime_forbidden_privileges=["journal_transactions:DELETE"]), "forbidden privileges")
        self.refused(lambda s: s["roles"].pop("ledgerflow_runtime"), "role is missing")

    def test_v9_failure_evidence_privileges_are_forbidden_to_the_runtime_role(self):
        # Restricted grants are a guard of their own; the V9 immutability triggers do not replace them.
        for table in ("consumer_failed_records", "consumer_retry_attempts", "consumer_parked_notifications"):
            for privilege in ("UPDATE", "DELETE", "TRUNCATE", "TRIGGER"):
                with self.subTest(table=table, privilege=privilege):
                    self.assertIn((table, privilege), environment.FORBIDDEN_PRIVILEGES)
                    self.refused(lambda s, t=table, p=privilege: s.update(
                        runtime_forbidden_privileges=["%s:%s" % (t, p)]), "forbidden privileges")

    def test_every_append_only_consumer_table_has_its_mutating_privileges_probed(self):
        immutable = {t for (t, _), (fn, _) in environment.expected_triggers().items()
                     if fn == "ledger_reject_mutation" and t.startswith("consumer_")}
        self.assertEqual(immutable, {"consumer_processed_events", "consumer_quarantine", "consumer_failed_records",
                                     "consumer_retry_attempts", "consumer_parked_notifications",
                                     "consumer_recovery_state", "consumer_recovery_events"})
        for table in sorted(immutable):
            for privilege in ("UPDATE", "DELETE", "TRUNCATE"):
                with self.subTest(table=table, privilege=privilege):
                    self.assertIn((table, privilege), environment.FORBIDDEN_PRIVILEGES)

    def test_v10_recovery_privileges_are_forbidden_to_the_runtime_role(self):
        # Recovery state: column-level UPDATE of its lifecycle only, so the table-level UPDATE (which would cover the
        # identity columns), DELETE, TRUNCATE, TRIGGER and REFERENCES are forbidden; its history is append-only.
        for table in ("consumer_recovery_state", "consumer_recovery_events"):
            for privilege in ("UPDATE", "DELETE", "TRUNCATE", "TRIGGER", "REFERENCES"):
                with self.subTest(table=table, privilege=privilege):
                    self.assertIn((table, privilege), environment.FORBIDDEN_PRIVILEGES)
                    self.refused(lambda s, t=table, p=privilege: s.update(
                        runtime_forbidden_privileges=["%s:%s" % (t, p)]), "forbidden privileges")

    def test_v10_recovery_triggers_are_guarded(self):
        exp = environment.expected_triggers()
        for name in ("consumer_recovery_state_transition", "consumer_recovery_state_history",
                     "consumer_recovery_state_no_delete", "consumer_recovery_state_no_truncate"):
            with self.subTest(name=name):
                self.assertIn(("consumer_recovery_state", name), exp)
                self.refused(lambda s, n=name: s.update(triggers=[t for t in s["triggers"] if t["name"] != n]),
                             "trigger %s on consumer_recovery_state is missing" % name)
        self.refused(lambda s: [t.update(enabled="D") for t in s["triggers"]
                                if t["name"] == "consumer_recovery_state_transition"], "is not enabled")

    def test_the_privilege_probe_is_generated_from_the_fixed_list_only(self):
        sql = environment.forbidden_privileges_sql()
        for table, privilege in environment.FORBIDDEN_PRIVILEGES:
            self.assertIn("('%s','%s')" % (table, privilege), sql)
        self.assertIn("has_table_privilege('ledgerflow_runtime'", sql)
        for bad in ((("x'); DROP TABLE payments; --", "DELETE"),), (("payments", "DELETE; --"),), (("payments", "ALL"),)):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                environment.forbidden_privileges_sql(bad)

    def test_migrations_must_all_be_applied_and_successful(self):
        self.refused(lambda s: s.update(applied_migrations=4), "4 applied")
        self.refused(lambda s: s.update(failed_migrations=1), "1 failed")

    def test_every_problem_is_reported_not_just_the_first(self):
        s = good_settings()
        s["fsync"] = "off"
        s["application_session"]["synchronous_commit"] = "off"
        with self.assertRaises(CommandError) as cm:
            environment.require_guards(s)
        self.assertIn("server fsync", str(cm.exception))
        self.assertIn("application session synchronous_commit", str(cm.exception))


def _result(**over):
    r = {"load": {"complete": True, "aborted": False, "aborted_for_overload": False,
                  "delivery_accounting": {"accounting": {"mismatch": 0, "genuine_failure": 0, "recovered_by_idempotent_retry": 0}},
                  "throughput": {"completed_in_window_per_s": 100.0, "offered_per_s": 100.0},
                  "shed": {"saturated": False, "arrivals_shed": 0},
                  "coordinated_omission": {"generator_lag_warning": False},
                  "deadline": {"exceeded": False, "exceeded_during": None}, "errors": [],
                  "backlog": {"stable": True, "at_window_start": 0, "at_window_end": 2, "growth_over_window": 0,
                              "slope_per_s": 0.0, "allowance": 16}},
         "drain": {"drained": True},
         "correctness": {"dashboard_differences": 0, "java_total_findings": 0, "java_application_session_settings_ok": True}}
    for k, v in over.items():
        node = r
        *path, last = k.split("__")
        for p in path:
            node = node[p]
        node[last] = v
    return r


class VerdictTest(unittest.TestCase):
    def test_a_clean_run_is_valid_and_sustained(self):
        v = report.judge(_result())
        self.assertEqual((v["valid"], v["sustained"]), (True, True))

    def test_any_correctness_failure_makes_the_run_invalid(self):
        cases = {"correctness__java_total_findings": 3, "correctness__dashboard_differences": 1, "drain__drained": False,
                 "load__complete": False, "load__aborted_for_overload": True}
        for key, value in cases.items():
            with self.subTest(key):
                v = report.judge(_result(**{key: value}))
                self.assertFalse(v["valid"], key)
                self.assertFalse(v["sustained"])
                self.assertTrue(v["verdict"].startswith("INVALID"))
        r = _result()
        r["load"]["delivery_accounting"]["accounting"]["mismatch"] = 2
        self.assertFalse(report.judge(r)["valid"])
        r = _result()
        r["load"]["delivery_accounting"]["accounting"]["genuine_failure"] = 1
        self.assertFalse(report.judge(r)["valid"])

    def test_deadline_worker_errors_and_unconfirmed_session_settings_are_invalid(self):
        for key, value in {"load__deadline": {"exceeded": True, "exceeded_during": "catch-up"},
                           "load__errors": ["worker 1: RuntimeError: boom"],
                           "correctness__java_application_session_settings_ok": False}.items():
            with self.subTest(key):
                v = report.judge(_result(**{key: value}))
                self.assertFalse(v["valid"])

    def test_meeting_98_percent_is_not_sustained_if_the_backlog_grew(self):
        v = report.judge(_result(load__backlog={"stable": False, "growth_over_window": 300, "slope_per_s": 15.0, "allowance": 16}))
        self.assertEqual((v["valid"], v["sustained"]), (True, False))
        self.assertIn("backlog was not stable", v["verdict"])
        v = report.judge(_result(load__backlog={"stable": False, "reason": "too few samples"}))
        self.assertFalse(v["sustained"])

    def test_saturation_or_a_lagging_generator_is_valid_but_not_sustained(self):
        v = report.judge(_result(load__shed={"saturated": True, "arrivals_shed": 5}))
        self.assertEqual((v["valid"], v["sustained"]), (True, False))
        v = report.judge(_result(load__throughput={"completed_in_window_per_s": 80.0, "offered_per_s": 100.0}))
        self.assertEqual((v["valid"], v["sustained"]), (True, False))
        v = report.judge(_result(load__coordinated_omission={"generator_lag_warning": True}))
        self.assertEqual((v["valid"], v["sustained"]), (True, False))


def _args(tmp, **over):
    a = dict(events="100", seed=1, tenants=2, distribution="uniform", rate=100.0, warmup=0.0, duration=5.0, workers=2,
             max_backlog=100, max_shed=100, retries=0, timeout=5.0, max_problems=5, max_run_s=None, drain_timeout=5.0,
             sample_interval=1.0, xms="64m", xmx="128m", pool=None, db_cpus="2", db_memory="1g", label="t",
             kind="infrastructure-verification", out_dir=tmp, kind_note="test", inject_kill_api_after=None, inject_guard_fault=None)
    a.update(over)
    return argparse.Namespace(**a)


class CleanupVerdictTest(unittest.TestCase):
    def valid_result(self, cleanup):
        r = {"status": "completed", "valid": True, "cleanup": cleanup,
             "verdict": {"valid": True, "sustained": True, "invalid_reasons": [], "verdict": "VALID, sustained"}}
        return r

    GOOD_CLEANUP = {"api": {"api": {"stopped": True, "exit": 143}}, "jar_copy_removed": True,
                    "database": {"verified_gone": True}}

    def test_a_clean_cleanup_leaves_a_valid_result_eligible(self):
        r = self.valid_result(self.GOOD_CLEANUP)
        self.assertEqual(report.apply_cleanup(r), [])
        self.assertTrue(r["valid"] and r["cleanup_verified"] and r["eligible_for_publication"])

    def test_any_cleanup_failure_makes_a_valid_result_invalid_and_ineligible(self):
        bad = {"database": {"verified_gone": False}, "api": {"api": {"stopped": True}}, "jar_copy_removed": True}
        errored = {"database": {"error": "docker unreachable"}, "api": {"api": {"stopped": True}}}
        api = {"database": {"verified_gone": True}, "api": {"error": "kill failed"}}
        jar = dict(self.GOOD_CLEANUP, jar_copy_removed="permission denied")
        for name, cleanup in {"unverified db": bad, "db error": errored, "api error": api, "jar": jar, "none": "x"}.items():
            with self.subTest(name):
                r = self.valid_result(cleanup)
                problems = report.apply_cleanup(r)
                self.assertTrue(problems)
                self.assertFalse(r["valid"])
                self.assertFalse(r["eligible_for_publication"])
                self.assertFalse(r["cleanup_verified"])
                self.assertFalse(r["verdict"]["valid"] or r["verdict"]["sustained"])
                self.assertIn("cleanup failed", r["verdict"]["verdict"])

    def test_publish_refuses_an_ineligible_result_unless_told_it_is_evidence(self):
        import contextlib
        import io
        import tempfile
        from ledgerbench.__main__ import main
        with tempfile.TemporaryDirectory() as d:
            for name, doc in {"ineligible": {"valid": False, "eligible_for_publication": False, "status": "completed"},
                              "eligible": {"valid": True, "eligible_for_publication": True, "status": "completed"}}.items():
                os.makedirs(os.path.join(d, name))
                with open(os.path.join(d, name, "result.json"), "w") as f:
                    json.dump(doc, f)
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                self.assertEqual(main(["publish", os.path.join(d, "ineligible"), os.path.join(d, "out1.json")]), 2)
            self.assertFalse(os.path.exists(os.path.join(d, "out1.json")))
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(main(["publish", "--allow-ineligible", os.path.join(d, "ineligible"), os.path.join(d, "out2.json")]), 0)
                self.assertEqual(main(["publish", os.path.join(d, "eligible"), os.path.join(d, "out3.json")]), 0)


class OrchestrationTest(DatasetCase):
    def test_a_dataset_is_generated_once_reused_and_reverified(self):
        a = _args(self.tmp)
        path, manifest, how = runmod.ensure_dataset(a, self.tmp)
        self.assertEqual((how, manifest["counts"]["events"]), ("generated", 100))
        _, _, again = runmod.ensure_dataset(a, self.tmp)
        self.assertEqual(again, "reused")
        with open(os.path.join(path, "events.jsonl"), "ab") as f:
            f.write(b"{}\n")
        with self.assertRaises(Refused):
            runmod.ensure_dataset(a, self.tmp)             # a cached dataset that no longer matches its checksums

    def test_a_dataset_too_small_for_the_schedule_is_refused_before_anything_starts(self):
        with mock.patch.object(runmod, "run", return_value="29.0"), mock.patch.object(runmod, "SyncSystem") as system:
            code, result = runmod.run_benchmark(_args(self.tmp, rate=100.0, duration=5.0))     # needs 500, has 100
        self.assertEqual(code, 2)
        self.assertEqual(result["status"], "refused")
        system.assert_not_called()
        self.assertTrue(os.path.exists(os.path.join(self.tmp, result["run_id"], "result.json")))

    def test_resources_are_cleaned_up_and_the_failure_is_recorded_when_start_up_fails(self):
        destroyed = []

        class Boom:
            name = "sync"

            def __init__(self, *a, **kw):
                self.db = mock.Mock()
                self.db.destroy.side_effect = lambda: destroyed.append(1) or {"verified_gone": True}
                self.api = None

            def start(self, tenants):
                raise CommandError("the API did not start")

            def stop(self):
                return {"stopped": True}

        with mock.patch.object(runmod, "run", return_value="29.0"), mock.patch.object(runmod, "SyncSystem", Boom):
            code, result = runmod.run_benchmark(_args(self.tmp, events="1k", rate=100.0, duration=5.0))
        self.assertEqual(code, 2)
        self.assertEqual(destroyed, [1])
        self.assertEqual(result["status"], "error")
        self.assertIn("the API did not start", result["error"])
        self.assertFalse(result["valid"])
        with open(os.path.join(self.tmp, result["run_id"], "result.json")) as f:
            saved = json.load(f)
        self.assertEqual(saved["cleanup"]["database"], {"verified_gone": True})

    def test_a_guard_refusal_is_a_refusal_with_cleanup_and_nothing_published(self):
        destroyed = []

        class Weak:
            name = "sync"

            def __init__(self, *a, **kw):
                self.db = mock.Mock()
                self.db.destroy.side_effect = lambda: destroyed.append(1) or {"verified_gone": True}
                self.api = None

            def start(self, tenants):
                pass

            def stop(self):
                return {}

        def weak_settings(db):
            s = good_settings()
            s["application_session"]["synchronous_commit"] = "off"
            return s

        with mock.patch.object(runmod, "run", return_value="29.0"), mock.patch.object(runmod, "SyncSystem", Weak), \
                mock.patch.object(runmod.environment, "database_settings", weak_settings):
            code, result = runmod.run_benchmark(_args(self.tmp, events="1k", rate=100.0, duration=5.0))
        self.assertEqual((code, result["status"]), (2, "refused"))
        self.assertIn("application session synchronous_commit", result["error"])
        self.assertEqual(destroyed, [1])
        self.assertFalse(result["valid"] or result["eligible_for_publication"])

    def test_unverified_cleanup_is_reported_and_fails_the_exit_code(self):
        class Leaky:
            name = "sync"

            def __init__(self, *a, **kw):
                self.db = mock.Mock()
                self.db.destroy.return_value = {"verified_gone": False}
                self.api = None

            def start(self, tenants):
                raise CommandError("x")

            def stop(self):
                return {}

        with mock.patch.object(runmod, "run", return_value="29.0"), mock.patch.object(runmod, "SyncSystem", Leaky):
            code, result = runmod.run_benchmark(_args(self.tmp, events="1k", rate=100.0, duration=5.0))
        self.assertEqual(code, 2)
        self.assertIn("cleanup", result["cleanup_warning"])
        self.assertFalse(result["valid"] or result["eligible_for_publication"] or result["cleanup_verified"])


if __name__ == "__main__":
    unittest.main()
