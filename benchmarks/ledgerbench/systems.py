"""Systems under test. The harness talks to a system only through this interface, so the synchronous baseline and
the distributed (Kafka-backed) system are benchmarked with the same generator, metrics and checks.

A system must be able to say, at any time, how much accepted work is not yet terminal (`outstanding`), so that
"all responses were received" is never confused with "all work completed" (they are the same in the synchronous
baseline, and are not with a queue between the API and the ledger).

Stage 2H.0 (ADR-0023) adds `DistributedSystem`: the asynchronous API, a disposable Kafka broker, the outbox relay,
N reconciliation worker replicas in the trial's own consumer group and a read-only consumer-lag monitor, all from
jars of the same revision as the synchronous baseline. Both systems also expose what the harness needs to account
for and clean up every component: `processes()` (the system's JVMs), `observers()`, `containers()`,
`private_files()`, `disposables()` and `dead_components()`.
"""

import re
import shutil
import time
from pathlib import Path

from . import dbmetrics, kafkabroker, kafkacheck
from .apiprocess import ApiProcess, build_jars, java_home, parse_gc_log, parse_prometheus, sha256_file
from .dockerdb import DisposableDatabase, free_port
from .isolation import trial_group
from .kafkabroker import DisposableKafka
from .services import JavaService
from .shell import CommandError


class SystemUnderTest:
    name = "abstract"
    host = "127.0.0.1"
    port = None

    def start(self, tenants):
        raise NotImplementedError

    def outstanding(self):
        """Accepted work that is not terminal, as a dict of counts."""
        raise NotImplementedError

    def drain(self, timeout):
        """Wait until nothing accepted is outstanding. Returns a dict with `drained`, `seconds` and `final`."""
        raise NotImplementedError

    def metrics(self):
        """System-specific counters for the result (JVM, pool, GC...)."""
        return {}

    def stop(self):
        raise NotImplementedError


class SyncSystem(SystemUnderTest):
    """V1: the synchronous baseline. HTTP -> Spring MVC -> JDBC transaction(s) -> PostgreSQL, one process."""
    name = "sync"
    processing = "synchronous"

    def __init__(self, run_id, run_dir, xms="512m", xmx="1g", pool=None, db_cpus="2", db_memory="1g", jar=None,
                 jars=None):
        self.run_id, self.run_dir = run_id, Path(run_dir)
        self.xms, self.xmx, self.pool = xms, xmx, pool
        self.db = DisposableDatabase(run_id, cpus=db_cpus, memory=db_memory)
        self.jar = jar
        self.jars = jars
        self.api = None
        self.worker_jar_sha256 = None
        # The same committed-state observer SQL runs in both systems; here the group simply has no markers.
        self.group = trial_group(run_id) if re.match(r"^[0-9]{8}t[0-9]{6}-[0-9a-f]{4}$", run_id) else None

    def start(self, tenants):
        self.db.start()
        if self.jar:
            jar = self.jar
        else:
            jar, worker_jar = self.jars or build_jars()      # both built: one revision for both systems
            self.worker_jar_sha256 = sha256_file(worker_jar)
        self.api = ApiProcess(jar, self.run_dir, self.db, free_port(), tenants, self.xms, self.xmx, self.pool,
                              processing="synchronous")
        self.api.start()
        self.port = self.api.port

    def processes(self):
        return {"api": self.api.pid} if self.api else {}

    def observers(self):
        return {}

    def containers(self):
        return {"db": self.db.name}

    def private_files(self):
        return [self.api.jar] if self.api else []

    def disposables(self):
        return [("database", self.db)]

    def dead_components(self):
        return [] if self.api is None or self.api.alive() else ["api (exit %s)" % self.api.proc.returncode]

    def describe(self):
        return {"name": self.name, "processing": self.processing,
                "description": "V1 synchronous baseline: HTTP -> JDBC transactions -> PostgreSQL",
                "components": {"api": {"jvm": self.api.jvm if self.api else None, "hikari_pool": self.pool or "default (10)"}}}

    def outstanding(self):
        return dbmetrics.outstanding(self.db)

    def drain(self, timeout, poll=0.25, stable_polls=3):
        started = time.monotonic()
        clean = 0
        last = None
        while time.monotonic() - started < timeout:
            last = self.outstanding()
            if last["pending_evaluation"] == 0 and last["unresolved_ingest"] == 0 and last["active_transactions"] == 0:
                clean += 1
                if clean >= stable_polls:
                    return {"drained": True, "seconds": round(time.monotonic() - started, 3), "final": last,
                            "criterion": "pending_evaluation = 0, unresolved_ingest = 0 and no active transaction, "
                                         "on %d consecutive polls %.2fs apart" % (stable_polls, poll)}
            else:
                clean = 0
            time.sleep(poll)
        return {"drained": False, "seconds": round(time.monotonic() - started, 3), "final": last}

    def metrics(self):
        try:
            return {"prometheus": parse_prometheus(self.api.prometheus())}
        except OSError as e:
            return {"prometheus": {"unavailable": str(e)[:100]}}

    def gc(self, window=None):
        return parse_gc_log(self.run_dir / "gc.log", window)

    def stop(self):
        out = {}
        if self.api:
            out["api"] = self.api.stop()
        return out


GROUP_ASSIGNED = re.compile(r" - (\S+): (assigned|revoked) \[([^\]]*)\]")
PARTITION = re.compile(r"([a-z0-9._-]+)-(\d+)")


def assignments(log_texts):
    """{consumer name: set of (topic, partition)} from the workers' `assigned [...]` / `revoked [...]` lines, in log
    order (eager rebalances: an assignment replaces the previous one, a revocation empties it)."""
    current = {}
    for text in log_texts:
        for m in GROUP_ASSIGNED.finditer(text):
            parts = {(t, int(p)) for t, p in PARTITION.findall(m.group(3))}
            current[m.group(1)] = parts if m.group(2) == "assigned" else set()
    return current


class DistributedSystem(SystemUnderTest):
    """V2: the distributed system. HTTP -> asynchronous API (record + outbox, 202/201, DEFERRED) -> outbox relay ->
    Kafka -> N reconciliation worker replicas in one consumer group -> PostgreSQL. Same jars, schema, database limits
    and API JVM settings as the synchronous baseline; the differences are the architecture and the added components,
    whose resources are measured and charged to the system."""
    name = "distributed"
    processing = "asynchronous"
    SWEEPER_ROLES = ("audit", "concurrent")
    TOTAL_PARTITIONS = 16

    def __init__(self, run_id, run_dir, replicas=1, xms="512m", xmx="1g", pool=None, db_cpus="2", db_memory="1g",
                 kafka_cpus="1", kafka_memory="1g", worker_xms="128m", worker_xmx="256m", recon_concurrency=1,
                 processing_threads=None, sweeper="audit", recovery_worker=False, lag_interval_ms=2000, jars=None):
        if not 1 <= replicas <= 16:
            raise ValueError("replicas must be between 1 and 16")
        if sweeper not in self.SWEEPER_ROLES:
            raise ValueError("sweeper must be one of %s" % (self.SWEEPER_ROLES,))
        self.run_id, self.run_dir = run_id, Path(run_dir)
        self.group = trial_group(run_id)
        self.replicas = replicas
        self.xms, self.xmx, self.pool = xms, xmx, pool
        self.worker_jvm = ["-Xms" + worker_xms, "-Xmx" + worker_xmx]
        self.recon_concurrency, self.processing_threads = recon_concurrency, processing_threads
        self.sweeper_role, self.recovery_worker = sweeper, recovery_worker
        self.lag_interval_ms = lag_interval_ms
        self.db = DisposableDatabase(run_id, cpus=db_cpus, memory=db_memory)
        self.kafka = DisposableKafka(run_id, cpus=kafka_cpus, memory=kafka_memory)
        self.jars = jars
        self.api = None
        self.worker_jar = None
        self.worker_jar_sha256 = None
        self.services = {}                     # name -> JavaService, in start order
        self.lag = None
        self.group_stable = None
        self.audit = None

    # ---- lifecycle ----------------------------------------------------------------------------------
    def isolation(self):
        return {"db_port": self.db.port, "kafka_port": self.kafka.port, "group": self.group, "run_id": self.run_id}

    def db_env(self):
        return {"LEDGERFLOW_DB_URL": self.db.jdbc_url(), "LEDGERFLOW_DB_USER": "ledgerflow_runtime",
                "LEDGERFLOW_DB_PASSWORD": self.db.runtime_password}

    def _service(self, kind, name, env, gc=True, wait_ready=True):
        jvm = list(self.worker_jvm)
        if gc:
            jvm.append("-Xlog:gc:file=%s:utc" % (self.run_dir / ("%s-gc.log" % name)))
        svc = JavaService(kind, name, java_home() + "/bin/java", self.worker_jar, jvm, env, self.run_dir,
                          self.isolation())
        self.services[name] = svc
        return svc.start(wait_ready=wait_ready)

    def start(self, tenants):
        self.db.start()
        self.kafka.start()
        api_jar, worker_jar = self.jars or build_jars()
        self.worker_jar = self.run_dir / "ledgerflow-worker.jar"
        shutil.copy2(worker_jar, self.worker_jar)        # a private copy: re-packaging cannot change a running trial
        self.worker_jar_sha256 = sha256_file(self.worker_jar)
        self.api = ApiProcess(api_jar, self.run_dir, self.db, free_port(), tenants, self.xms, self.xmx, self.pool,
                              processing="asynchronous")
        self.api.start()                                 # migrates the database (Flyway as the migrator role)
        self.port = self.api.port
        kafka = {"LEDGERFLOW_KAFKA_BOOTSTRAP": self.kafka.bootstrap}
        self._service("relay", "relay", dict(self.db_env(), **kafka, LEDGERFLOW_RELAY_NAME="bench-relay"))
        for i in range(1, self.replicas + 1):
            env = dict(self.db_env(), **kafka, LEDGERFLOW_RECON_GROUP=self.group,
                       LEDGERFLOW_WORKER_NAME="bench-worker-%d" % i,
                       LEDGERFLOW_RECON_CONCURRENCY=str(self.recon_concurrency))
            if self.processing_threads:
                env["LEDGERFLOW_RECON_PROCESSING_THREADS"] = str(self.processing_threads)
            self._service("worker", "worker-%d" % i, env)
        self.group_stable = self.wait_group_stable()
        self.lag = self._service("lagmonitor", "lagmonitor",
                                 dict(kafka, LEDGERFLOW_LAG_GROUP=self.group,
                                      LEDGERFLOW_LAG_INTERVAL_MS=str(self.lag_interval_ms)), gc=False)
        if self.sweeper_role == "concurrent":
            self._service("sweeper", "sweeper", dict(self.db_env(), LEDGERFLOW_SWEEPER_NAME="bench-sweeper"))
        if self.recovery_worker:
            self._service("recovery", "recovery", dict(self.db_env(), LEDGERFLOW_RECOVERY_GROUP=self.group,
                                                       LEDGERFLOW_RECOVERY_NAME="bench-recovery"))

    def workers(self):
        return [s for n, s in self.services.items() if n.startswith("worker-")]

    def wait_group_stable(self, timeout=180, settle=2.0):
        """Wait until the group's assignment covers all 16 partitions, disjointly, with every replica owning some
        (when there are at most 8), unchanged over `settle` seconds. A trial never starts its load mid-rebalance."""
        started = time.monotonic()
        last, since = None, None
        while time.monotonic() - started < timeout:
            for w in self.workers():
                if not w.alive():
                    raise CommandError("%s exited (%s) before the group was stable; see %s" % (w.name, w.exit_code(),
                                                                                             w.log_path))
            per_replica = {w.name: assignments([w.log_text()]) for w in self.workers()}
            current = {c: ps for a in per_replica.values() for c, ps in a.items()}
            parts = [p for ps in current.values() for p in ps]
            owners = {r for r, a in per_replica.items() if any(a.values())}
            ok = (len(parts) == self.TOTAL_PARTITIONS and len(set(parts)) == self.TOTAL_PARTITIONS
                  and (self.replicas > 8 or len(owners) >= min(self.replicas, 8)))
            snapshot = sorted((n, tuple(sorted(ps))) for n, ps in current.items())
            if ok and snapshot == last:
                if time.monotonic() - since >= settle:
                    return {"stable_after_s": round(time.monotonic() - started, 2),
                            "assignment": {n: ["%s-%d" % p for p in sorted(ps)] for n, ps in sorted(current.items())},
                            "consumers": len(current), "owners_with_partitions": len(owners)}
            else:
                last, since = snapshot, time.monotonic()
            time.sleep(0.25)
        raise CommandError("consumer group %s not stable after %ss: %s" % (self.group, timeout,
                                                                           assignments([w.log_text() for w in self.workers()])))

    # ---- observation ----------------------------------------------------------------------------------
    def lag_samples(self):
        import json
        out = []
        if not self.lag:
            return out
        for line in self.lag.log_text().splitlines():
            if line.startswith("{"):
                try:
                    out.append(json.loads(line))
                except ValueError:
                    continue
        return out

    def latest_lag(self):
        s = self.lag_samples()
        return s[-1] if s else None

    def outstanding(self):
        o = dbmetrics.outstanding_distributed(self.db, self.group)
        lag = self.latest_lag()
        o["kafka_lag_total"] = None if lag is None or "error" in lag else lag.get("lag_total")
        return o

    def dead_components(self):
        dead = []
        if self.api is not None and not self.api.alive():
            dead.append("api (exit %s)" % self.api.proc.returncode)
        for n, s in self.services.items():
            if s.stop_record is None and s.proc is not None and not s.alive():
                dead.append("%s (exit %s)" % (n, s.exit_code()))
        return dead

    def expected_topic_ids(self):
        """The topic ids recorded when this trial created its topics (UUID form), or None."""
        kafka = getattr(self, "kafka", None)
        return kafkabroker.topic_ids(getattr(kafka, "layout", None)) if kafka else None

    def drain(self, timeout, poll=0.5, stable_polls=3):
        """Wait until the Kafka path alone has completed everything: outbox published, one marker per outbox row,
        nothing for the sweeper to do, no active transaction, and a lag-monitor sample TAKEN AFTER the database was
        clean showing zero lag on every partition. Stops early (not drained) if a component died or anything was
        parked or quarantined, since waiting cannot change those."""
        started = time.monotonic()
        clean, clean_since, last = 0, None, None
        while time.monotonic() - started < timeout:
            dead = self.dead_components()
            if dead:
                return {"drained": False, "seconds": round(time.monotonic() - started, 3), "final": last,
                        "blocked_by": "components exited: " + ", ".join(dead)}
            now = time.time()
            last = dbmetrics.outstanding_distributed(self.db, self.group)
            if last["parked"] or last["quarantined"]:
                return {"drained": False, "seconds": round(time.monotonic() - started, 3), "final": last,
                        "blocked_by": "%d parked and %d quarantined notifications" % (last["parked"], last["quarantined"])}
            db_clean = (last["outbox_pending"] == 0 and last["markers"] == last["outbox_total"]
                        and last["pending_evaluation"] == 0 and last["awaiting_existing_invoice"] == 0
                        and last["unresolved_ingest"] == 0 and last["active_transactions"] == 0)
            if db_clean:
                clean_since = clean_since or now
                lag = self.latest_lag()
                last["kafka"] = lag and {k: lag.get(k) for k in ("t_epoch_ms", "lag_total", "end_total",
                                                                "committed_total", "partitions_without_commit",
                                                                "partitions_empty", "stamps_not_current",
                                                                "halted_partitions", "error")}
                fresh = lag is not None and "error" not in lag and lag["t_epoch_ms"] / 1000.0 >= clean_since
                problems = kafkacheck.final_offsets_problems(lag, self.expected_topic_ids()) if fresh else None
                if last["kafka"] is not None and problems:
                    last["kafka"]["problems"] = problems[:5]
                if fresh and not problems:
                    clean += 1
                    if clean >= stable_polls:
                        return {"drained": True, "seconds": round(time.monotonic() - started, 3), "final": last,
                                "criterion": "outbox all PUBLISHED, markers = outbox rows, PENDING_EVALUATION = 0, "
                                             "AWAITING_INVOICE with an existing invoice = 0, no RECEIVED ingest, no "
                                             "active transaction, and in a lag sample taken after the database was "
                                             "clean every partition drained by the kafkacheck rule (committed = log "
                                             "end with the current topic-id stamp and no halt; empty partitions "
                                             "explicit; topic ids unchanged); on %d consecutive polls %.2fs apart"
                                             % (stable_polls, poll)}
            else:
                clean, clean_since = 0, None
            time.sleep(poll)
        return {"drained": False, "seconds": round(time.monotonic() - started, 3), "final": last,
                "blocked_by": "timeout"}

    def stop_workers(self):
        """Harness self-test only (--inject-fault stop-workers-before-drain): stop every reconciliation worker, so
        notifications stay in Kafka and the drain must fail."""
        return {w.name: w.stop() for w in self.workers()}

    def stop_pipeline(self):
        """Stop the background components (not the API), in an order that lets each finish what it holds: sweeper and
        recovery, workers, relay, then the lag monitor. Returns their stop records with their final counters."""
        out = {}
        for name in [n for n in self.services if n in ("sweeper", "recovery")] + \
                    [w.name for w in self.workers()] + [n for n in self.services if n in ("relay", "lagmonitor")]:
            out[name] = self.services[name].stop()
        return out

    def sweeper_audit(self, run_for=3.0):
        """After the drain, with nothing else writing: run the production recovery sweeper for several passes and
        require that it examined no payment. If the Kafka path had left anything undone that the sweeper can see
        (PENDING_EVALUATION, or AWAITING_INVOICE with an existing invoice), the audit finds it and the trial is
        invalid, so a sweep can never silently complete work the measured pipeline did not."""
        env = dict(self.db_env(), LEDGERFLOW_SWEEPER_NAME="bench-sweeper-audit", LEDGERFLOW_SWEEP_INTERVAL_MS="300",
                   LEDGERFLOW_SWEEP_BACKLOG_DELAY_MS="100")
        svc = self._service("sweeper", "sweeper-audit", env)
        time.sleep(run_for)
        record = svc.stop()
        stats = record.get("final_stats") or {}
        ok = (stats.get("passes", 0) >= 2 and stats.get("examined") == 0 and stats.get("evaluated") == 0
              and stats.get("failed_passes") == 0 and stats.get("payment_failures") == 0)
        self.audit = {"ran": True, "stats": stats, "clean": ok, "stop": record,
                      "rule": "at least 2 passes, examined = evaluated = 0, no failed pass"}
        return self.audit

    def stop(self):
        out = {"pipeline": self.stop_pipeline()}
        for n, s in self.services.items():            # anything started later (the audit) or missed
            if n not in out["pipeline"]:
                out["pipeline"][n] = s.stop()
        if self.api:
            out["api"] = self.api.stop()
        return out

    # ---- accounting ----------------------------------------------------------------------------------
    def processes(self):
        p = {"api": self.api.pid} if self.api else {}
        for n, s in self.services.items():
            if n != "lagmonitor" and s.pid:
                p[n] = s.pid
        return p

    def observers(self):
        return {"lagmonitor": self.lag.pid} if self.lag and self.lag.pid else {}

    def containers(self):
        return {"db": self.db.name, "kafka": self.kafka.name}

    def private_files(self):
        return [f for f in ((self.api.jar if self.api else None), self.worker_jar) if f]

    def disposables(self):
        return [("database", self.db), ("kafka", self.kafka)]

    def metrics(self):
        try:
            return {"prometheus": parse_prometheus(self.api.prometheus())}
        except OSError as e:
            return {"prometheus": {"unavailable": str(e)[:100]}}

    def gc(self, window=None):
        out = {"api": parse_gc_log(self.run_dir / "gc.log", window)}
        for n in self.services:
            if n != "lagmonitor":
                out[n] = parse_gc_log(self.run_dir / ("%s-gc.log" % n), window)
        return out

    def describe(self):
        return {"name": self.name, "processing": self.processing,
                "description": "V2 distributed: HTTP -> asynchronous API (record + outbox) -> relay -> Kafka -> "
                               "%d reconciliation worker replica(s) -> PostgreSQL" % self.replicas,
                "consumer_group": self.group, "replicas": self.replicas,
                "sweeper_role": self.sweeper_role, "recovery_worker": self.recovery_worker,
                "components": {
                    "api": {"jvm": self.api.jvm if self.api else None, "hikari_pool": self.pool or "default (10)"},
                    "relay": {"jvm": self.worker_jvm, "pool": "at most 2 (OutboxRelay)"},
                    "workers": {"replicas": self.replicas, "jvm": self.worker_jvm,
                                "consumer_threads_per_replica": self.recon_concurrency,
                                "processing_threads_per_consumer": self.processing_threads or "default (4)"},
                    "kafka": {"container": self.kafka.name, "cpus": self.kafka.cpus, "memory": self.kafka.memory,
                              "heap": self.kafka.heap, "image": self.kafka.image, "partitions_per_topic": 8,
                              "replication_factor": 1},
                    "lag_monitor": {"role": "observer (read-only admin client), not charged to the system",
                                    "interval_ms": self.lag_interval_ms}},
                "group_stable": self.group_stable}
