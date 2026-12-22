"""Stage 2H.0 (ADR-0023): the distributed system under test, its isolation, observation, verdicts and pairing.
No Docker, no JVM: every external command is a stub."""

import argparse
import copy
import os
import unittest
from unittest import mock

from benchhelpers import DatasetCase, pairs_of

from fake_api import FakeApi
from ledgerbench import dockerdb, environment, isolation, kafkabroker, kafkacheck, pairing, progress, report, run as runmod
from ledgerbench import services
from ledgerbench import systems
from ledgerbench.loadgen import LoadConfig, run_load
from ledgerbench.sampler import ResourceSampler
from ledgersim.replay import Refused

RUN = "20261220t120000-ab12"


def good_env(kind, db_port=40001, kafka_port=40002, group=None):
    group = group or isolation.trial_group(RUN)
    db = {"LEDGERFLOW_DB_URL": "jdbc:postgresql://127.0.0.1:%d/ledgerflow" % db_port, "LEDGERFLOW_DB_USER": "u",
          "LEDGERFLOW_DB_PASSWORD": "p"}
    kafka = {"LEDGERFLOW_KAFKA_BOOTSTRAP": "127.0.0.1:%d" % kafka_port}
    return {
        "api": dict(db, LEDGERFLOW_MIGRATION_USER="m", LEDGERFLOW_MIGRATION_PASSWORD="p", LEDGERFLOW_API_PORT="1",
                    LEDGERFLOW_PROCESSING_MODE="asynchronous", LEDGERFLOW_NOTIFICATIONS_MODE="outbox"),
        "relay": dict(db, **kafka, LEDGERFLOW_RELAY_NAME="r"),
        "worker": dict(db, **kafka, LEDGERFLOW_RECON_GROUP=group, LEDGERFLOW_WORKER_NAME="w"),
        "sweeper": dict(db, LEDGERFLOW_SWEEPER_NAME="s"),
        "recovery": dict(db, LEDGERFLOW_RECOVERY_GROUP=group, LEDGERFLOW_RECOVERY_NAME="x"),
        "lagmonitor": dict(kafka, LEDGERFLOW_LAG_GROUP=group),
    }[kind]


ISO = {"db_port": 40001, "kafka_port": 40002, "group": isolation.trial_group(RUN), "run_id": RUN}

INV, PAY = "ledger.invoice.v1", "ledger.payment.v1"
TOPIC_IDS = {INV: "00000000-0000-0000-0000-00000000000a", PAY: "00000000-0000-0000-0000-00000000000b"}
KAFKA_FORM = {INV: "AAAAAAAAAAAAAAAAAAAACg", PAY: "AAAAAAAAAAAAAAAAAAAACw"}   # the same ids as kafka-topics.sh prints them


def kafka_sample(t_ms=0, topic_ids=None, **parts):
    """A complete, fully drained lag-monitor sample (16 partitions, 10 records each, committed with the current stamp);
    `parts` overrides fields of single partitions, keyed "invoice_3" / "payment_0"."""
    ids = dict(TOPIC_IDS) if topic_ids is None else topic_ids
    rows = []
    for short, topic in (("invoice", INV), ("payment", PAY)):
        for p in range(8):
            row = {"topic": topic, "partition": p, "topic_id": ids.get(topic), "start": 0, "end": 10, "committed": 10,
                   "lag": 0, "empty": False, "stamp": "current", "halted": False}
            row.update(parts.get("%s_%d" % (short, p), {}))
            rows.append(row)
    return {"t_epoch_ms": t_ms, "group": "g", "lag_total": sum(r["lag"] for r in rows), "topic_ids": ids,
            "partitions": rows}


class IsolationTest(unittest.TestCase):
    def refused(self, kind, env, expect, **iso):
        with self.assertRaises(isolation.IsolationError) as cm:
            isolation.require_disposable_env(kind, env, **dict(ISO, **iso))
        self.assertIn(expect, str(cm.exception))

    def test_every_child_kind_accepts_only_its_own_trial_resources(self):
        for kind in isolation.REQUIRED:
            with self.subTest(kind):
                isolation.require_disposable_env(kind, good_env(kind), **ISO)

    def test_a_missing_variable_is_refused_because_it_would_fall_back_to_the_live_default(self):
        for kind, required in isolation.REQUIRED.items():
            for k in required:
                with self.subTest(kind=kind, var=k):
                    env = good_env(kind)
                    env.pop(k)
                    self.refused(kind, env, k)

    def test_live_ports_groups_and_other_trials_are_refused(self):
        self.refused("worker", dict(good_env("worker"), LEDGERFLOW_DB_URL="jdbc:postgresql://127.0.0.1:55432/ledgerflow"),
                     "live port")
        self.refused("relay", dict(good_env("relay"), LEDGERFLOW_KAFKA_BOOTSTRAP="127.0.0.1:59092"), "live port")
        # The live ports since Stage 3A (ADR-0024).
        self.refused("worker", dict(good_env("worker"), LEDGERFLOW_DB_URL="jdbc:postgresql://127.0.0.1:15432/ledgerflow"),
                     "live port")
        self.refused("relay", dict(good_env("relay"), LEDGERFLOW_KAFKA_BOOTSTRAP="127.0.0.1:19092"), "live port")
        self.refused("worker", dict(good_env("worker"), LEDGERFLOW_RECON_GROUP="ledgerflow.reconciliation.v1"),
                     "LEDGERFLOW_RECON_GROUP")
        self.refused("worker", dict(good_env("worker"), LEDGERFLOW_RECON_GROUP="ledgerflow.bench.20261220t110000-ffff"),
                     "its own group")
        self.refused("lagmonitor", dict(good_env("lagmonitor"), LEDGERFLOW_LAG_GROUP="ledgerflow.reconciliation.v1"),
                     "LEDGERFLOW_LAG_GROUP")
        self.refused("worker", good_env("worker", db_port=40009), "not this trial's database")
        self.refused("relay", good_env("relay", kafka_port=40009), "not this trial's broker")
        self.refused("api", dict(good_env("api"), LEDGERFLOW_MIGRATION_URL="jdbc:postgresql://127.0.0.1:1234/x"),
                     "LEDGERFLOW_MIGRATION_URL")
        self.refused("api", good_env("api"), "live or invalid", db_port=55432)
        self.refused("api", good_env("api"), "live or invalid", db_port=15432)

    def test_children_never_inherit_redirecting_variables(self):
        base = {"PATH": "/bin", "LEDGERFLOW_DB_URL": "jdbc:postgresql://127.0.0.1:55432/ledgerflow",
                "LEDGERFLOW_PROCESSING_MODE": "asynchronous", "SPRING_DATASOURCE_URL": "x", "JAVA_TOOL_OPTIONS": "-X",
                "KAFKA_OPTS": "y", "PGPASSWORD": "z"}
        env = isolation.child_environment(base, {"LEDGERFLOW_API_PORT": "1"})
        self.assertEqual(env, {"PATH": "/bin", "LEDGERFLOW_API_PORT": "1"})

    def test_names_ports_and_groups(self):
        for bad in ("ledgerflow-postgres", "ledgerflow-pgdata", "ledgerflow-kafka", "ledgerflow-kafkadata", "other", None):
            with self.subTest(bad), self.assertRaises(isolation.IsolationError):
                isolation.require_bench_name(bad)
        isolation.require_bench_name("ledgerflow-bench-x-kafka")
        for bad in (15432, 19092, 55432, 59092, 80, 70000, "5"):
            with self.subTest(bad), self.assertRaises(isolation.IsolationError):
                isolation.require_bench_port(bad)
        self.assertEqual(isolation.trial_group(RUN), "ledgerflow.bench." + RUN)
        with self.assertRaises(isolation.IsolationError):
            isolation.trial_group("not-a-run")

    def test_the_api_refuses_to_launch_against_a_live_port(self):
        from ledgerbench.apiprocess import ApiProcess
        db = mock.Mock(port=55432, runtime_password="r", migrator_password="m")
        db.jdbc_url.return_value = "jdbc:postgresql://127.0.0.1:55432/ledgerflow"
        api = ApiProcess.__new__(ApiProcess)
        api.db, api.port, api.tenants, api.pool, api.env_extra, api.processing = db, 1, ["t"], None, {}, "synchronous"
        api.run_dir = __import__("pathlib").Path(self._tmp())
        api.jvm, api.jar, api.log, api.proc = [], api.run_dir / "x.jar", None, None
        with mock.patch.dict(os.environ, {"JAVA_HOME_25": "/jdk"}), mock.patch("subprocess.Popen") as popen, \
                self.assertRaises(isolation.IsolationError):
            api.start(timeout=1)
        popen.assert_not_called()
        self.assertFalse((api.run_dir / "api.log").exists())         # refused before anything was opened

    def _tmp(self):
        import tempfile
        d = tempfile.mkdtemp()
        self.addCleanup(lambda: __import__("shutil").rmtree(d, ignore_errors=True))
        return d


class FakeDocker:
    """Records docker commands; answers inspections with `labels` and listings with `exists`."""

    def __init__(self, labels="", exists=(), describe=None):
        self.calls, self.labels, self.exists, self.describe = [], labels, set(exists), describe

    def __call__(self, args, **kw):
        self.calls.append(list(args))
        if args[:3] == ["docker", "inspect", "-f"] or args[:4] == ["docker", "volume", "inspect", "-f"]:
            return self.labels
        if args[:2] == ["docker", "ps"] or args[:3] == ["docker", "volume", "ls"]:
            want = args[args.index("--filter") + 1].split("^")[-1].rstrip("$") if "--filter" in args else ""
            return "\n".join(n for n in self.exists if n == want)
        if "kafka-topics.sh" in " ".join(args) and "--describe" in args:
            return self.describe if self.describe is not None else "\n".join(
                "Topic: %s\tTopicId: %s\tPartitionCount: 8\tReplicationFactor: 1\tConfigs: " % (t, KAFKA_FORM[t])
                for t in kafkabroker.TOPICS)
        return ""

    def removed(self):
        return [c for c in self.calls if c[:3] in (["docker", "rm", "-f"], ["docker", "volume", "rm"])]


class KafkaContainerTest(unittest.TestCase):
    def test_the_broker_is_disposable_labelled_loopback_only_limited_and_never_the_live_one(self):
        d = FakeDocker()
        k = kafkabroker.DisposableKafka(RUN, image="apache/kafka:4.4.0", docker=d)
        k.start(timeout=5)
        runcmd = next(c for c in d.calls if c[:3] == ["docker", "run", "-d"])
        self.assertEqual(runcmd[runcmd.index("--name") + 1], "ledgerflow-bench-%s-kafka" % RUN)
        self.assertIn("127.0.0.1:%d:9094" % k.port, runcmd)
        self.assertIn("ledgerflow.bench.run=" + RUN, runcmd)
        self.assertEqual((runcmd[runcmd.index("--cpus") + 1], runcmd[runcmd.index("--memory") + 1]), ("1", "1g"))
        env = {runcmd[i + 1].split("=", 1)[0]: runcmd[i + 1].split("=", 1)[1] for i, x in enumerate(runcmd) if x == "-e"}
        self.assertEqual(env["KAFKA_AUTO_CREATE_TOPICS_ENABLE"], "false")
        self.assertIn("EXTERNAL://127.0.0.1:%d" % k.port, env["KAFKA_ADVERTISED_LISTENERS"])
        self.assertEqual(env["KAFKA_HEAP_OPTS"], "-Xms256m -Xmx512m")
        creates = [c for c in d.calls if "--create" in c]
        self.assertEqual(len(creates), 2)
        for c in creates:
            self.assertIn("--partitions", c)
            self.assertIn("max.message.bytes=4096", c)
        everything = " ".join(" ".join(c) for c in d.calls)
        for live in ("ledgerflow-kafka ", "ledgerflow-kafkadata", ":59092", "ledgerflow-postgres"):
            self.assertNotIn(live, everything + " ")

    def test_a_wrong_topic_layout_or_an_existing_name_is_refused(self):
        bad = FakeDocker(describe="Topic: ledger.invoice.v1\tTopicId: x\tPartitionCount: 3\tReplicationFactor: 1\t")
        with self.assertRaises(Exception) as cm:
            kafkabroker.DisposableKafka(RUN, image="i", docker=bad).start(timeout=5)
        self.assertIn("wrong layout", str(cm.exception))
        taken = FakeDocker(exists={"ledgerflow-bench-%s-kafka" % RUN})
        with self.assertRaises(isolation.IsolationError):
            kafkabroker.DisposableKafka(RUN, image="i", docker=taken).start(timeout=5)
        self.assertFalse(any(c[:3] == ["docker", "run", "-d"] for c in taken.calls))

    def test_destroy_is_fail_closed_and_verified(self):
        mine = FakeDocker(labels=RUN)
        k = kafkabroker.DisposableKafka(RUN, image="i", docker=mine)
        k.created = True
        rep = k.destroy()
        self.assertTrue(rep["verified_gone"])
        self.assertEqual(len(mine.removed()), 2)
        other = FakeDocker(labels="20261220t000000-0000", exists={"ledgerflow-bench-%s-kafka" % RUN})
        k2 = kafkabroker.DisposableKafka(RUN, image="i", docker=other)
        k2.created = True
        rep = k2.destroy()
        self.assertEqual(other.removed(), [])                     # not ours: never removed
        self.assertFalse(rep["verified_gone"])                    # ... and reported as still present

    def test_a_leaked_volume_is_detected(self):
        vol = "ledgerflow-bench-%s" % RUN
        d = FakeDocker(labels=RUN, exists={vol})
        db = dockerdb.DisposableDatabase(RUN, image="i", docker=d)
        db.created, db.keep_volume = True, True
        rep = db.destroy()
        self.assertFalse(rep["verified_gone"])
        self.assertEqual(rep["volume_still_present"], vol)

    def test_topic_description_parsing_converts_the_id_to_the_stamp_form(self):
        text = ("Topic: ledger.payment.v1\tTopicId: %s\tPartitionCount: 8\tReplicationFactor: 1\tConfigs: x\n\tTopic: ..."
                % KAFKA_FORM[PAY])
        self.assertEqual(kafkabroker.parse_topic_description(text),
                         {PAY: {"partitions": 8, "replication_factor": 1, "topic_id_kafka": KAFKA_FORM[PAY],
                                "topic_id": TOPIC_IDS[PAY]}})
        self.assertIsNone(kafkacheck.kafka_topic_id_to_uuid("x"))
        self.assertIsNone(kafkacheck.kafka_topic_id_to_uuid("AAAA"))

    def test_the_topic_ids_are_recorded_at_creation_and_a_missing_id_is_refused(self):
        k = kafkabroker.DisposableKafka(RUN, image="i", docker=FakeDocker())
        k.start(timeout=5)
        self.assertEqual(kafkabroker.topic_ids(k.layout), TOPIC_IDS)
        no_id = FakeDocker(describe="\n".join("Topic: %s\tPartitionCount: 8\tReplicationFactor: 1\t" % t
                                               for t in kafkabroker.TOPICS))
        with self.assertRaises(Exception) as cm:
            kafkabroker.DisposableKafka(RUN, image="i", docker=no_id).start(timeout=5)
        self.assertIn("no readable topic id", str(cm.exception))


class ServicesTest(unittest.TestCase):
    def test_a_service_is_checked_before_it_can_launch(self):
        with mock.patch("subprocess.Popen") as popen:
            with self.assertRaises(isolation.IsolationError):
                services.JavaService("worker", "worker-1", "java", "w.jar", [],
                                     dict(good_env("worker"), LEDGERFLOW_KAFKA_BOOTSTRAP="127.0.0.1:59092"), "/tmp", ISO)
            popen.assert_not_called()
            svc = services.JavaService("worker", "worker-1", "java", "w.jar", ["-Xmx256m"], good_env("worker"), "/tmp", ISO)
        self.assertEqual(svc.command()[-2:], ["-Dloader.main=" + services.MAINS["worker"], services.LAUNCHER])
        relay = services.JavaService("relay", "relay", "java", "w.jar", [], good_env("relay"), "/tmp", ISO)
        self.assertEqual(relay.command()[-2:], ["-jar", "w.jar"])

    def test_final_counters_are_parsed_from_the_stop_lines(self):
        self.assertEqual(services.parse_fields("polls=3, completed=10, alreadyComplete=2"),
                         {"polls": 3, "completed": 10, "alreadyComplete": 2})
        m = services.STOPPED["sweeper"].search("x recovery sweeper s stopped: passes=4 skipped=0 failed_passes=0 "
                                               "examined=0 evaluated=0 payment_failures=0")
        self.assertEqual(services.parse_fields(m.group(1))["passes"], 4)
        m = services.STOPPED["worker"].search("reconciliation worker w stopped: Snapshot[polls=5, completed=9, parked=0]")
        self.assertEqual(services.parse_fields(m.group(1))["completed"], 9)

    def test_only_jvms_running_a_trials_private_jar_are_leftovers(self):
        ps = "\n".join([
            " 101 101 /jdk/bin/java -Xmx1g -jar /r/benchmarks/out/20261220t120000-ab12/ledgerflow-api.jar",
            " 102 102 /jdk/bin/java -cp /r/benchmarks/out/20261220t120000-ab12/ledgerflow-worker.jar -Dloader.main=x L",
            " 103 103 /jdk/bin/java -jar /r/api/target/ledgerflow-api-0.1.0-SNAPSHOT.jar",          # not a trial copy
            " 104 104 /bin/zsh -c cat /r/benchmarks/out/20261220t120000-ab12/ledgerflow-api.jar",   # not a JVM
            " 105 105 postgres: ledgerflow"])
        found = services.list_benchmark_processes(ps)
        self.assertEqual([(p["pid"], p["jar"]) for p in found], [(101, "api"), (102, "worker")])


def sample(t, **kw):
    base = {"t": t, "invoices": 0, "payments": 0, "allocations": 0, "pending_evaluation": 0, "outbox": 0,
            "outbox_pending": 0, "markers": 0, "connections": 5, "connections_active": 1, "analyze": {}}
    base.update(kw)
    return base


class ProgressTest(unittest.TestCase):
    def test_committed_in_window_has_an_estimate_and_honest_bounds(self):
        s = [sample(t, payments=10 * t) for t in range(0, 11)]          # 10 per second, sampled each second
        r = progress.committed_in_window(s, "payments", 2.5, 7.5)
        self.assertEqual(r["estimate"], 50.0)
        self.assertEqual((r["lower_bound"], r["upper_bound"]), (40, 60))
        self.assertEqual(r["per_s"], 10.0)
        self.assertFalse(progress.committed_in_window(s, "payments", 9.5, 20)["available"])

    def test_effects_and_end_to_end_backlog_are_derived_from_one_snapshot(self):
        s = sample(1, invoices=2, payments=3, allocations=1, outbox=9, markers=4)
        self.assertEqual(progress._value(s, "effects"), 6)
        self.assertEqual(progress._value(s, "backlog_end_to_end"), 5)

    def test_a_growing_end_to_end_backlog_is_not_stable_and_a_flat_one_is(self):
        growing = [sample(t, outbox=100 * t, markers=80 * t) for t in range(0, 61)]
        flat = [sample(t, outbox=100 * t + 5, markers=100 * t) for t in range(0, 61)]
        g = progress.summarize(growing, 10, 50, 0.0, 0, 16, distributed=True)
        f = progress.summarize(flat, 10, 50, 0.0, 0, 16, distributed=True)
        self.assertFalse(g["end_to_end_backlog"]["stable"])
        self.assertTrue(f["end_to_end_backlog"]["stable"])
        self.assertAlmostEqual(f["notifications_completed_in_window"]["per_s"], 100.0)
        self.assertIn("littles_law_mean_completion_delay_s", f)
        self.assertNotIn("end_to_end_backlog", progress.summarize(flat, 10, 50, 0.0, 0, 16, distributed=False))

    def test_the_window_maximum_covers_its_interpolated_boundaries(self):
        s = [sample(0, outbox=40), sample(2, outbox=20)] + [sample(t, outbox=20) for t in range(3, 12)]
        out = progress.series_summary(s, "backlog_end_to_end", 1, 10)
        self.assertEqual(out["at_window_start"], 30.0)
        self.assertGreaterEqual(out["max_in_window"], out["at_window_start"])

    def test_the_first_autoanalyze_is_located_relative_to_the_window(self):
        s = [sample(1, analyze={"allocations": {"autoanalyze_count": 0, "last_autoanalyze": None}}),
             sample(2, analyze={"allocations": {"autoanalyze_count": 1, "last_autoanalyze": 1001.5},
                                "payments": {"autoanalyze_count": 0}})]
        out = progress.summarize(s + [sample(t) for t in range(3, 20)], 5, 15, 1000.0, 0.0, 16, distributed=False)
        self.assertEqual(out["first_autoanalyze"]["allocations"], {"seconds_after_first_arrival": 1.5, "before_window": True})
        self.assertNotIn("payments", out["first_autoanalyze"])

    def test_the_observer_sql_is_the_same_for_both_systems_and_refuses_odd_groups(self):
        sql = progress.progress_sql("ledgerflow.bench." + RUN)
        self.assertIn("consumer_group = 'ledgerflow.bench.%s'" % RUN, sql)
        with self.assertRaises(ValueError):
            progress.progress_sql("x'; DROP TABLE payments; --")


def dist_result(**over):
    """A clean distributed result for the verdict (valid and sustained), then `over` applied by path."""
    r = {"load": {"complete": True, "aborted": False, "aborted_for_overload": False, "errors": [],
                  "delivery_accounting": {"accounting": {"mismatch": 0, "genuine_failure": 0, "recovered_by_idempotent_retry": 0}},
                  "throughput": {"completed_in_window_per_s": 100.0, "offered_per_s": 100.0},
                  "shed": {"saturated": False, "arrivals_shed": 0}, "coordinated_omission": {"generator_lag_warning": False},
                  "deadline": {"exceeded": False}, "backlog": {"stable": True}},
         "drain": {"drained": True},
         "correctness": {"dashboard_differences": 0, "java_total_findings": 0, "java_application_session_settings_ok": True},
         "host": {"required": False, "problems": [], "sleep_events": []},
         "protocol": {"require_steady_state": False},
         "progress": {"end_to_end_backlog": {"stable": True},
                      "notifications_accepted_in_window": {"available": True, "per_s": 140.0},
                      "notifications_completed_in_window": {"available": True, "per_s": 140.0}},
         "distributed": {"components_exited": [], "sweeper_role": "audit",
                         "sweeper_audit": {"ran": True, "clean": True, "stats": {}},
                         "kafka_final": kafka_sample(), "kafka": {"topic_ids_at_creation": dict(TOPIC_IDS)},
                         "coverage": {"coverage_findings": [], "parked": 0, "quarantined": 0, "retry_attempts": 0}}}
    for k, v in over.items():
        node = r
        *path, last = k.split("__")
        for p in path:
            node = node[p]
        node[last] = v
    return r


class DistributedVerdictTest(unittest.TestCase):
    def test_a_clean_distributed_trial_is_valid_and_sustained(self):
        v = report.judge(dist_result())
        self.assertEqual((v["valid"], v["sustained"]), (True, True), v)

    def test_unexpected_parking_quarantine_and_incomplete_coverage_invalidate_the_trial(self):
        cases = {"distributed__coverage__parked": 1, "distributed__coverage__quarantined": 2,
                 "distributed__coverage__coverage_findings": ["outbox rows with no marker: expected 0, actual 3"],
                 "distributed__kafka_final": kafka_sample(invoice_2={"committed": 6, "lag": 4}),
                 "distributed__kafka_final__error": "timeout",
                 "distributed__kafka": {"topic_ids_at_creation": None},
                 "distributed__sweeper_audit": {"ran": True, "clean": False, "stats": {"examined": 3}},
                 "distributed__sweeper_audit__ran": False, "distributed__components_exited": ["worker-1 (exit 2)"],
                 "drain__blocked_by": "1 parked and 0 quarantined notifications",
                 "host__sleep_events": [{"type": "Sleep", "detail": "Idle Sleep"}]}
        for key, value in cases.items():
            with self.subTest(key):
                v = report.judge(dist_result(**{key: value}))
                self.assertFalse(v["valid"], key)
                self.assertTrue(v["verdict"].startswith("INVALID"))

    def test_kafka_lag_is_required_to_be_measured_not_assumed(self):
        self.assertFalse(report.judge(dist_result(distributed__kafka_final=None))["valid"])

    def test_retries_a_growing_end_to_end_backlog_or_a_slow_completion_rate_are_valid_but_not_sustained(self):
        for key, value in {"distributed__coverage__retry_attempts": 3,
                           "progress__end_to_end_backlog": {"stable": False, "growth_over_window": 900},
                           "progress__notifications_completed_in_window": {"available": True, "per_s": 100.0},
                           "distributed__sweeper_role": "concurrent"}.items():
            with self.subTest(key):
                v = report.judge(dist_result(**{key: value}))
                self.assertEqual((v["valid"], v["sustained"]), (True, False), (key, v))

    def test_the_steady_state_requirement(self):
        ok = dist_result(protocol__require_steady_state=True)
        ok["progress"]["first_autoanalyze"] = {"allocations": {"before_window": True, "seconds_after_first_arrival": 90}}
        self.assertTrue(report.judge(ok)["valid"])
        late = copy.deepcopy(ok)
        late["progress"]["first_autoanalyze"]["allocations"]["before_window"] = False
        self.assertIn("startup transient", report.judge(late)["verdict"])
        never = dist_result(protocol__require_steady_state=True)
        self.assertFalse(report.judge(never)["valid"])

    def test_host_conditions_when_required_at_the_start_and_at_the_end(self):
        ok = {"required": True, "problems": [], "problems_at_end": [], "sleep_events": []}
        self.assertTrue(report.judge(dist_result(host=ok))["valid"])
        v = report.judge(dist_result(host=dict(ok, problems=["not on AC power"])))
        self.assertIn("not met at the start: not on AC power", v["verdict"])
        v = report.judge(dist_result(host=dict(ok, problems_at_end=["Low Power Mode is not off (lowpowermode 1)"])))
        self.assertIn("not met at the end: Low Power Mode", v["verdict"])
        unchecked = dict(ok)
        unchecked.pop("problems_at_end")
        self.assertIn("not checked at the end", report.judge(dist_result(host=unchecked))["verdict"])
        v = report.judge(dist_result(host=dict(ok, sleep_events=None)))
        self.assertIn("power log could not be read", v["verdict"])

    def test_every_sleep_wake_or_darkwake_invalidates_even_when_not_required(self):
        for kind in ("Sleep", "Wake", "DarkWake"):
            with self.subTest(kind):
                v = report.judge(dist_result(host={"required": False, "problems": [],
                                                   "sleep_events": [{"type": kind, "detail": "x"}]}))
                self.assertFalse(v["valid"])
                self.assertIn("1 %s" % kind, v["verdict"])

    def test_a_process_left_running_or_a_broker_left_behind_fails_cleanup(self):
        good = {"api": {"api": {"stopped": True}, "pipeline": {"worker-1": {"stopped": True}}},
                "jar_copy_removed": True, "database": {"verified_gone": True},
                "other_disposables": {"kafka": {"verified_gone": True}}}
        for name, bad in {"process": dict(good, api={"api": {"stopped": True}, "pipeline": {"worker-1": {"stopped": False}}}),
                          "broker": dict(good, other_disposables={"kafka": {"verified_gone": False}}),
                          "broker error": dict(good, other_disposables={"kafka": {"error": "docker down"}})}.items():
            with self.subTest(name):
                r = {"status": "completed", "valid": True, "cleanup": bad,
                     "verdict": {"valid": True, "sustained": True, "invalid_reasons": [], "verdict": "VALID, sustained"}}
                self.assertTrue(report.apply_cleanup(r))
                self.assertFalse(r["valid"] or r["eligible_for_publication"])
        r = {"status": "completed", "valid": True, "cleanup": good, "verdict": {"valid": True}}
        self.assertEqual(report.apply_cleanup(r), [])


class KafkaCheckTest(unittest.TestCase):
    def problems(self, sample, ids=TOPIC_IDS):
        return kafkacheck.final_offsets_problems(sample, ids)

    def test_a_fully_drained_sample_passes(self):
        self.assertEqual(self.problems(kafka_sample()), [])

    def test_empty_partitions_are_handled_explicitly(self):
        never = {"start": 0, "end": 0, "committed": None, "stamp": None, "lag": 0, "empty": True}
        truncated = {"start": 7, "end": 7, "committed": None, "stamp": None, "lag": 0, "empty": True}
        committed_empty = {"start": 0, "end": 0, "committed": 0, "lag": 0, "empty": True}
        self.assertEqual(self.problems(kafka_sample(payment_3=never, payment_4=truncated, invoice_6=committed_empty)), [])
        self.assertEqual(kafkacheck.summary(kafka_sample(payment_3=never), TOPIC_IDS)["empty_partitions"],
                         ["ledger.payment.v1-3"])
        # an empty partition's commit is still held to the stamp and halt rules
        self.assertTrue(self.problems(kafka_sample(invoice_6=dict(committed_empty, stamp="unstamped"))))
        self.assertTrue(self.problems(kafka_sample(invoice_6=dict(committed_empty, halted=True))))

    def test_each_undrained_or_unverified_partition_is_reported(self):
        cases = {"no commit": ({"payment_2": {"committed": None, "stamp": None, "lag": 10}}, "no committed offset"),
                 "behind": ({"payment_2": {"committed": 9, "lag": 1}}, "committed offset 9, log end 10"),
                 "ahead": ({"payment_2": {"committed": 11}}, "committed offset 11, log end 10"),
                 "old incarnation": ({"invoice_1": {"stamp": "other-incarnation"}}, "stamp is other-incarnation"),
                 "unstamped": ({"invoice_1": {"stamp": "unstamped"}}, "stamp is unstamped"),
                 "halted": ({"invoice_5": {"halted": True}}, "halted"),
                 "partition id": ({"invoice_5": {"topic_id": "00000000-0000-0000-0000-0000000000ff"}}, "differs from"),
                 "no offsets": ({"invoice_5": {"end": None}}, "offsets not reported")}
        for name, (parts, expect) in cases.items():
            with self.subTest(name):
                problems = self.problems(kafka_sample(**parts))
                self.assertTrue(any(expect in p for p in problems), problems)

    def test_the_topic_identity_must_be_the_one_created_for_the_trial(self):
        recreated = dict(TOPIC_IDS, **{PAY: "00000000-0000-0000-0000-0000000000cc"})
        problems = self.problems(kafka_sample(topic_ids=recreated))
        self.assertTrue(any("topic id changed during the trial" in p for p in problems), problems)
        self.assertTrue(any("not recorded" in p for p in self.problems(kafka_sample(), ids=None)))
        self.assertTrue(any("no current topic id" in p for p in self.problems(kafka_sample(topic_ids={}))))

    def test_an_incomplete_or_failed_sample_is_never_drained(self):
        self.assertEqual(self.problems(None), ["no lag-monitor sample"])
        self.assertIn("failed", self.problems({"error": "timeout"})[0])
        short = kafka_sample()
        short["partitions"] = short["partitions"][:-1]
        self.assertTrue(any("missing from the sample: ledger.payment.v1-7" in p for p in self.problems(short)))
        dup = kafka_sample()
        dup["partitions"].append(dict(dup["partitions"][0]))
        self.assertTrue(any("more than once" in p for p in self.problems(dup)))
        extra = kafka_sample()
        extra["partitions"].append(dict(extra["partitions"][0], partition=8))
        self.assertTrue(any("unexpected partitions" in p for p in self.problems(extra)))

    def test_the_verdict_recomputes_the_rule_from_the_recorded_sample(self):
        v = report.judge(dist_result(distributed__kafka_final=kafka_sample(invoice_0={"halted": True})))
        self.assertFalse(v["valid"])
        self.assertIn("halted", v["verdict"])


def obs_samples(times, rtt=0.02, server_ms=3.0):
    return [dict(sample(t), rtt=rtt, server_ms=server_ms) for t in times]


class ObserverTest(unittest.TestCase):
    def test_latency_gaps_and_overhead_are_recorded(self):
        o = progress.observer_summary(obs_samples([i * 1.0 for i in range(0, 31)]), 5, 25, 1.0, errors=1, run_s=30)
        self.assertEqual((o["samples_in_window"], o["expected_in_window"], o["window_coverage"]), (20, 20.0, 1.0))
        self.assertEqual((o["gap_max_in_window_s"], o["gaps_over_2x_interval"]), (1.0, 0))
        self.assertEqual(o["boundary_bracket_s"], {"window_start": 0.0, "window_end": 0.0})
        self.assertEqual((o["rtt_ms"]["p95"], o["server_ms"]["p95"]), (20.0, 3.0))
        self.assertEqual(o["overhead"]["queries"], 32)
        self.assertAlmostEqual(o["overhead"]["host_busy_fraction"], 31 * 0.02 / 30, places=4)
        self.assertAlmostEqual(o["overhead"]["database_busy_fraction"], 31 * 0.003 / 30, places=4)
        self.assertEqual(progress.usability_problems(o), ["1 of 32 observer queries failed"])   # 3% > the 1% limit
        clean = progress.observer_summary(obs_samples([i * 1.0 for i in range(0, 31)]), 5, 25, 1.0, run_s=30)
        self.assertEqual(progress.usability_problems(clean), [])

    def test_unusable_samples_are_named(self):
        gappy = [t for t in range(0, 31) if not 10 <= t <= 14]                  # a 6 s hole in the window
        o = progress.observer_summary(obs_samples(gappy), 5, 25, 1.0, run_s=30)
        self.assertEqual(o["gaps_over_2x_interval"], 1)
        self.assertTrue(any("largest gap" in p for p in progress.usability_problems(o)))
        sparse = progress.observer_summary(obs_samples(range(0, 31, 2)), 5, 25, 1.0, run_s=30)
        self.assertTrue(any("coverage" in p for p in progress.usability_problems(sparse)))
        edge = progress.observer_summary(obs_samples([0, 4.5] + [5.5 + i for i in range(19)] + [30]), 5, 25, 1.0)
        self.assertTrue(any("window_end" in p for p in progress.usability_problems(edge)))
        failing = progress.observer_summary(obs_samples(range(0, 31)), 5, 25, 1.0, errors=5, run_s=30)
        self.assertTrue(any("queries failed" in p for p in progress.usability_problems(failing)))
        self.assertTrue(progress.usability_problems(dict(progress.observer_summary(obs_samples(range(0, 31)), 5, 25, 1.0),
                                                         truncated=True)))
        self.assertEqual(progress.usability_problems(None), ["no committed-state observation was recorded"])

    def test_the_snapshot_reports_its_own_database_time(self):
        sql = progress.progress_sql("ledgerflow.bench." + RUN)
        self.assertIn("AS MATERIALIZED", sql)
        self.assertIn("'server_ms'", sql)

    def test_a_headline_result_needs_usable_samples_and_reports_each_effect_type(self):
        good = progress.summarize(obs_samples([i * 1.0 for i in range(0, 41)]), 5, 35, 0.0, 0.0, 16, distributed=False,
                                  interval=1.0)
        self.assertEqual(good["observer"]["usability_problems"], [])
        for key in ("invoices", "payments", "allocations"):
            self.assertIn(key + "_committed_in_window", good)
        r = dist_result(kind="benchmark")
        r["progress"] = dict(r["progress"], observer=good["observer"],
                             unique_financial_effects_committed_in_window={"available": True, "per_s": 1.0})
        self.assertTrue(report.judge(r)["valid"], report.judge(r))
        bad = copy.deepcopy(r)
        bad["progress"]["observer"]["window_coverage"] = 0.5
        v = report.judge(bad)
        self.assertFalse(v["valid"])
        self.assertIn("committed-state samples not usable", v["verdict"])
        none = copy.deepcopy(r)
        none.pop("progress")
        self.assertFalse(report.judge(none)["valid"])
        # an exploratory result is not held to the headline rule
        self.assertTrue(report.judge(dict(copy.deepcopy(bad), kind="exploratory"))["valid"])


class HostTest(unittest.TestCase):
    def test_host_condition_problems(self):
        good = {"known": True, "ac_power": True, "low_power_mode": 0, "sleep_prevented": True}
        self.assertEqual(environment.host_condition_problems(good), [])
        self.assertEqual(len(environment.host_condition_problems(dict(good, ac_power=False, low_power_mode=1,
                                                                       sleep_prevented=False))), 3)

    def test_host_conditions_are_read_from_pmset(self):
        answers = {"batt": "Now drawing from 'AC Power'\n -InternalBattery-0 (id=1)\t100%; charged;",
                   "-g": "System-wide power settings:\n lowpowermode         0\n",
                   "assertions": "Assertion status system-wide:\n   PreventUserIdleSystemSleep     1\n   PreventSystemSleep             1\n",
                   "therm": "No thermal warning level has been recorded"}
        runner = lambda a: answers[a[-1]] if a[-1] in answers else answers["-g"]
        with mock.patch.object(environment.platform, "system", return_value="Darwin"):
            h = environment.host_conditions(runner)
        self.assertEqual((h["ac_power"], h["low_power_mode"], h["sleep_prevented"]), (True, 0, True))

    def test_sleep_wake_and_darkwake_inside_the_trial_only_and_never_wake_requests(self):
        from datetime import datetime
        log = ("2026-12-20 10:00:00 -0800 Sleep               \tEntering Sleep state due to 'Idle Sleep'\n"
               "2026-12-20 10:01:00 -0800 Wake Requests       \t[process=dasd request=SleepService deltaSecs=1062]\n"
               "2026-12-20 10:02:00 -0800 DarkWake            \tDarkWake from Deep Idle [CDNP] : due to smc\n"
               "2026-12-20 10:03:00 -0800 WakeDetails         \tDriverReason: x\n"
               "2026-12-20 10:04:00 -0800 WakeTime            \tWakeTime: 0.1 sec\n"
               "2026-12-20 10:05:00 -0800 Wake                \tWake from Deep Idle\n"
               "2026-12-20 12:00:00 -0800 Sleep               \tEntering Sleep state due to 'Idle Sleep'\n")
        t = lambda s: datetime.strptime(s, "%Y-%m-%d %H:%M:%S %z").timestamp()
        ev = environment.sleep_events(t("2026-12-20 09:59:00 -0800"), t("2026-12-20 10:30:00 -0800"), text=log)
        self.assertEqual([e["type"] for e in ev], ["Sleep", "DarkWake", "Wake"])
        self.assertEqual(environment.SLEEP_EVENT_TYPES, ("Sleep", "Wake", "DarkWake"))


def paired():
    base = {"valid": True, "kind": "benchmark", "cleanup_verified": True, "software_git": {"commit": "abc", "dirty": False},
            "software": {"api_jar_sha256": "a", "worker_jar_sha256": "w", "java": "openjdk 25.0.5.1", "python": "3.14.6",
                         "harness_version": "2.0.0"},
            "dataset": {"workload_sha256": "d", "files": {"events.jsonl": "x"}, "events": 100},
            "config": {"load": {"rate": 200, "warmup_s": 150, "duration_s": 300, "workers": 16, "max_backlog": 2000,
                                "max_shed": 100000, "retries": 0, "backoff": 0.2, "timeout": 30, "max_run_s": 1500},
                       "drain_timeout_s": 600, "jvm": {"xms": "512m", "xmx": "1g"}, "hikari_pool": "default (10)",
                       "database_container": {"cpus": "2", "memory": "1g"}, "sampler_interval_s": 3.0,
                       "progress_interval_s": 1.0},
            "docker": {"NCPU": 8, "MemTotal": 8319770624, "ServerVersion": "29.8.0", "Architecture": "aarch64",
                       "database_container": {"image_id": "sha256:3eab", "cpus_limit": 2.0,
                                              "memory_limit_bytes": 1073741824}},
            "protocol": {"require_steady_state": True, "pair_key": "200-1"}, "verdict": {"verdict": "VALID, sustained"}}
    s, d = copy.deepcopy(base), copy.deepcopy(base)
    s["system"], d["system"] = {"name": "sync"}, {"name": "distributed"}
    return s, d


class PairingTest(unittest.TestCase):
    def test_a_fair_pair(self):
        self.assertEqual(pairing.pair_problems(*paired()), [])
        rows = pairing.compare(*paired())
        self.assertTrue(any(r["metric"].startswith("system CPU") for r in rows))

    def test_any_difference_but_the_architecture_breaks_the_pair(self):
        for path, value, expect in (("dataset.workload_sha256", "e", "workload hash"),
                                    ("dataset.files", {"events.jsonl": "y"}, "dataset file checksums"),
                                    ("software_git.commit", "def", "commit"), ("config.load.rate", 250, "offered rate"),
                                    ("config.database_container", {"cpus": "4"}, "database container limits"),
                                    ("software.worker_jar_sha256", "v", "worker jar"),
                                    ("protocol.require_steady_state", False, "steady-state"),
                                    ("config.drain_timeout_s", 120, "drain timeout"),
                                    ("config.load.max_run_s", 900, "load deadline"),
                                    ("config.load.max_shed", 5, "max shed"),
                                    ("config.load.backoff", 0.5, "retry backoff"),
                                    ("software.java", "openjdk 26", "Java version"),
                                    ("software.python", "3.13.1", "Python version"),
                                    ("docker.database_container.image_id", "sha256:ffff", "database image id"),
                                    ("docker.database_container.cpus_limit", 4.0, "database CPU limit"),
                                    ("docker.NCPU", 4, "Docker CPUs"),
                                    ("docker.MemTotal", 1, "Docker memory"),
                                    ("protocol.pair_key", "250-1", "pair key")):
            with self.subTest(path):
                s, d = paired()
                node = d
                *head, last = path.split(".")
                for p in head:
                    node = node[p]
                node[last] = value
                self.assertTrue(any(expect in p for p in pairing.pair_problems(s, d)), pairing.pair_problems(s, d))
        s, d = paired()
        s["software_git"]["dirty"] = True
        d["valid"] = False
        d["system"]["name"] = "sync"
        problems = pairing.pair_problems(s, d)
        self.assertTrue(any("dirty" in p for p in problems) and any("not valid" in p for p in problems)
                        and any("one sync and one distributed" in p for p in problems))

    def test_a_missing_or_null_comparison_field_is_never_a_match(self):
        self.assertEqual(len(pairing.MUST_MATCH), len({p for p, _ in pairing.MUST_MATCH}))
        for path, what in pairing.MUST_MATCH:
            for how in ("absent in both", "null in both", "absent in one"):
                with self.subTest(path=path, how=how):
                    s, d = paired()
                    for doc in ((s, d) if how != "absent in one" else (d,)):
                        node = doc
                        *head, last = path.split(".")
                        for p in head:
                            node = node[p]
                        if how == "null in both":
                            node[last] = None
                        else:
                            node.pop(last)
                    problems = pairing.pair_problems(s, d)
                    self.assertTrue(any(p.startswith(what + " missing") for p in problems), (path, how, problems))

    def test_both_trials_need_verified_cleanup(self):
        for side in (0, 1):
            with self.subTest(side):
                docs = list(paired())
                docs[side]["cleanup_verified"] = False
                self.assertTrue(any("cleanup was not verified" in p for p in pairing.pair_problems(*docs)))
                docs[side].pop("cleanup_verified")
                self.assertTrue(any("cleanup was not verified" in p for p in pairing.pair_problems(*docs)))


def _args(tmp, **over):
    a = dict(events="100", seed=1, tenants=2, distribution="uniform", rate=100.0, warmup=0.0, duration=0.5, workers=2,
             max_backlog=100, max_shed=100, retries=0, timeout=5.0, max_problems=5, max_run_s=None, drain_timeout=5.0,
             sample_interval=1.0, xms="64m", xmx="128m", pool=None, db_cpus="2", db_memory="1g", label="t",
             kind="exploratory", out_dir=tmp, kind_note="test", inject_kill_api_after=None, inject_guard_fault=None)
    a.update(over)
    return argparse.Namespace(**a)


class OptionsTest(DatasetCase):
    def test_meaningless_benchmark_combinations_are_refused_before_anything_starts(self):
        for over, expect in (({"kind": "benchmark", "inject_fault": "extra-payment"}, "self-test"),
                             ({"kind": "benchmark", "system": "distributed", "sweeper": "concurrent"}, "audit only"),
                             ({"kind": "benchmark", "system": "distributed", "recovery_worker": True}, "recovery worker"),
                             ({"system": "sync", "inject_fault": "stop-workers-before-drain"}, "distributed system only"),
                             ({"system": "kafka"}, "unknown system")):
            with self.subTest(over):
                with mock.patch.object(runmod, "SyncSystem") as s, mock.patch.object(runmod, "DistributedSystem") as d, \
                        mock.patch.object(runmod.environment, "host_conditions", return_value={"known": True,
                            "ac_power": True, "low_power_mode": 0, "sleep_prevented": True}):
                    code, result = runmod.run_benchmark(_args(self.tmp, **over))
                self.assertEqual((code, result["status"]), (2, "refused"))
                self.assertIn(expect, result["error"])
                s.assert_not_called()
                d.assert_not_called()

    def test_a_benchmark_run_refuses_a_host_not_in_the_protocol_condition(self):
        with mock.patch.object(runmod, "SyncSystem") as s, mock.patch.object(
                runmod.environment, "host_conditions", return_value={"known": True, "ac_power": True,
                                                                     "low_power_mode": 1, "sleep_prevented": True}):
            code, result = runmod.run_benchmark(_args(self.tmp, kind="benchmark"))
        self.assertEqual((code, result["status"]), (2, "refused"))
        self.assertIn("Low Power Mode", result["error"])
        s.assert_not_called()


class FakeService:
    def __init__(self, name, log="", alive=True):
        self.name, self._log, self._alive, self.stop_record, self.proc = name, log, alive, None, object()

    def log_text(self):
        return self._log

    def alive(self):
        return self._alive

    def exit_code(self):
        return None if self._alive else 2


class DrainTest(unittest.TestCase):
    def system(self, outstanding, lag):
        s = systems.DistributedSystem.__new__(systems.DistributedSystem)
        s.group, s.api, s.services, s.db = isolation.trial_group(RUN), None, {}, mock.Mock()
        s.latest_lag = lambda: lag() if callable(lag) else lag
        s.expected_topic_ids = lambda: dict(TOPIC_IDS)
        self.patch = mock.patch.object(systems.dbmetrics, "outstanding_distributed",
                                       side_effect=lambda db, g: dict(outstanding() if callable(outstanding) else outstanding))
        self.patch.start()
        self.addCleanup(self.patch.stop)
        return s

    CLEAN = {"outbox_total": 10, "outbox_pending": 0, "markers": 10, "pending_evaluation": 0, "awaiting_existing_invoice": 0,
             "unresolved_ingest": 0, "active_transactions": 0, "parked": 0, "quarantined": 0}

    @staticmethod
    def fresh(**parts):
        import time as _t
        return lambda: kafka_sample(int(_t.time() * 1000) + 5, **parts)

    def test_drained_only_with_a_fresh_fully_verified_sample(self):
        s = self.system(self.CLEAN, self.fresh())
        self.assertTrue(s.drain(5, poll=0.01)["drained"])
        stale = self.system(self.CLEAN, kafka_sample(1000))          # taken long before
        r = stale.drain(0.3, poll=0.01)
        self.assertEqual((r["drained"], r["blocked_by"]), (False, "timeout"))

    def test_undrained_work_is_detected(self):
        for key, value in (("markers", 9), ("outbox_pending", 1), ("pending_evaluation", 2),
                           ("awaiting_existing_invoice", 1), ("active_transactions", 1)):
            with self.subTest(key):
                r = self.system(dict(self.CLEAN, **{key: value}), self.fresh()).drain(0.3, poll=0.01)
                self.assertFalse(r["drained"])
        # Zero total lag is not enough: a wrong stamp, a halt or an uncommitted partition keeps the drain open.
        for name, part in (("lagging", {"payment_1": {"committed": 7, "lag": 3}}),
                           ("old incarnation", {"invoice_4": {"stamp": "other-incarnation"}}),
                           ("halted", {"invoice_0": {"halted": True}}),
                           ("uncommitted", {"payment_7": {"committed": None, "stamp": None}})):
            with self.subTest(name):
                r = self.system(self.CLEAN, self.fresh(**part)).drain(0.3, poll=0.01)
                self.assertFalse(r["drained"])
                self.assertTrue(r["final"]["kafka"]["problems"])

    def test_parking_quarantine_or_a_dead_component_stop_the_drain_at_once(self):
        r = self.system(dict(self.CLEAN, parked=1), None).drain(30, poll=0.01)
        self.assertEqual(r["drained"], False)
        self.assertIn("parked", r["blocked_by"])
        s = self.system(self.CLEAN, None)
        s.services = {"worker-1": FakeService("worker-1", alive=False)}
        r = s.drain(30, poll=0.01)
        self.assertIn("worker-1", r["blocked_by"])

    def test_assignments_follow_the_last_rebalance(self):
        log = ("t INFO  [x] d.l.w.r.ReconciliationConsumer - reconciler-w-0: assigned [ledger.invoice.v1-0, ledger.payment.v1-0]\n"
               "t INFO  [x] d.l.w.r.ReconciliationConsumer - reconciler-w-0: revoked [ledger.invoice.v1-0, ledger.payment.v1-0]\n"
               "t INFO  [x] d.l.w.r.ReconciliationConsumer - reconciler-w-0: assigned [ledger.invoice.v1-3]\n")
        self.assertEqual(systems.assignments([log]), {"reconciler-w-0": {("ledger.invoice.v1", 3)}})


class SamplerTotalsTest(unittest.TestCase):
    def test_the_whole_system_is_charged_not_only_the_api(self):
        calls = []

        def runner(args, **kw):
            calls.append(args)
            if args[0] == "ps":
                tick = sum(1 for c in calls if c[0] == "ps")
                return "11 0:%02d.00 1000\n12 0:%02d.00 2000\n13 0:%02d.00 500\n" % (tick, 2 * tick, tick)
            if args[:2] == ["docker", "stats"]:
                return ('{"Name":"db","CPUPerc":"50.00%","MemUsage":"100MiB / 1GiB","BlockIO":"1MB / 2MB"}\n'
                        '{"Name":"kafka","CPUPerc":"25.00%","MemUsage":"200MiB / 1GiB","BlockIO":"0B / 1MB"}')
            return ""
        db = mock.Mock()
        db.name = "db"
        db.psql_json.return_value = {"active_backends": 1, "lock_waiters": 0, "ungranted_locks": 0}
        clock = iter([0.0, 1.0]).__next__
        s = ResourceSampler({"api": 11, "worker-1": 12}, db, 1.0, runner=runner, clock=clock,
                            containers={"db": "db", "kafka": "kafka"}, observers={"lagmonitor": 13})
        s._t0 = 0.0
        s._tick()
        s._tick()
        last = s.samples[-1]
        self.assertEqual((last["api_cpu_cores"], last["worker-1_cpu_cores"]), (1.0, 2.0))
        self.assertEqual(last["sut_cpu_cores"], 3.75)              # 1 + 2 + 0.5 (db) + 0.25 (kafka); observer excluded
        self.assertEqual(last["sut_memory_bytes"], (1000 + 2000) * 1024 + 300 * 1024 ** 2)
        self.assertIn("observer_lagmonitor_cpu_cores", last)
        self.assertNotIn("sut_cpu_cores", s.samples[0])           # no CPU delta yet: no total is invented


class AsynchronousClassificationTest(DatasetCase):
    def test_the_generator_judges_an_asynchronous_api_by_the_asynchronous_contract(self):
        out = self.dataset(events=300)
        total = sum(1 for _ in pairs_of(out))
        with FakeApi(out, processing="asynchronous") as api:
            r = run_load(pairs_of(out), total, LoadConfig(rate=2000, warmup_s=0, duration_s=0.1, workers=4,
                                                          processing="asynchronous"), "127.0.0.1", api.port)
        self.assertEqual(r["delivery_accounting"]["accounting"]["mismatch"], 0)
        with FakeApi(out, processing="asynchronous") as api:   # the wrong contract is caught, not waved through
            r = run_load(pairs_of(out), total, LoadConfig(rate=2000, warmup_s=0, duration_s=0.1, workers=4,
                                                          max_problems=10 ** 6), "127.0.0.1", api.port)
        self.assertGreater(r["delivery_accounting"]["accounting"]["mismatch"], 0)


if __name__ == "__main__":
    unittest.main()
