"""Systems under test. The harness talks to a system only through this interface, so a Kafka-backed variant
(1H.1 onwards) can be benchmarked with the same generator, metrics and checks by providing another subclass.

A system must be able to say, at any time, how much accepted work is not yet terminal (`outstanding`), so that
"all responses were received" is never confused with "all work completed" (they are the same in the synchronous
baseline, and will not be with a queue between the API and the ledger)."""

import time
from pathlib import Path

from . import dbmetrics
from .apiprocess import ApiProcess, build_jar, parse_gc_log, parse_prometheus
from .dockerdb import DisposableDatabase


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

    def __init__(self, run_id, run_dir, xms="512m", xmx="1g", pool=None, db_cpus="2", db_memory="1g", jar=None):
        self.run_id, self.run_dir = run_id, Path(run_dir)
        self.xms, self.xmx, self.pool = xms, xmx, pool
        self.db = DisposableDatabase(run_id, cpus=db_cpus, memory=db_memory)
        self.jar = jar
        self.api = None

    def start(self, tenants):
        from .dockerdb import free_port
        self.db.start()
        jar = self.jar or build_jar()
        self.api = ApiProcess(jar, self.run_dir, self.db, free_port(), tenants, self.xms, self.xmx, self.pool)
        self.api.start()
        self.port = self.api.port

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
