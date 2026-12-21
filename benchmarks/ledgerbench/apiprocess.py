"""The LedgerFlow API as a child process of the benchmark, run from a private copy of the packaged jar."""

import hashlib
import os
import re
import shutil
import signal
import subprocess
import time
import urllib.request
from pathlib import Path

from . import ROOT
from .isolation import child_environment, require_disposable_env
from .shell import CommandError, run


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def java_home():
    return os.environ.get("JAVA_HOME_25") or run(["/usr/libexec/java_home", "-v", "25"]).strip()


def build_jar():
    """Package the API and the worker (tests skipped here: the benchmark's checks are separate) and return the API
    jar path. Both are always built in one reactor call, so a synchronous and a distributed trial of one tree run
    jars of the same revision."""
    return build_jars()[0]


def build_jars():
    """(api jar, worker jar), packaged together from the current tree."""
    env = dict(os.environ, JAVA_HOME=java_home())
    run([str(ROOT / "mvnw"), "-B", "-ntp", "-q", "-pl", "api,worker", "-am", "package", "-DskipTests"], timeout=900,
        env=env, cwd=str(ROOT))
    out = []
    for module, pattern in (("api", "ledgerflow-api-*-SNAPSHOT.jar"), ("worker", "ledgerflow-worker-*-SNAPSHOT.jar")):
        jars = sorted((ROOT / module / "target").glob(pattern))
        if not jars:
            raise CommandError("no %s jar after packaging" % module)
        out.append(jars[-1])
    return tuple(out)


class ApiProcess:
    def __init__(self, jar, run_dir, db, port, tenants, xms="512m", xmx="1g", pool=None, extra_jvm=(), env_extra=None,
                 processing="synchronous"):
        self.run_dir = Path(run_dir)
        self.jar = self.run_dir / "ledgerflow-api.jar"
        shutil.copy2(jar, self.jar)                          # a private copy: re-packaging cannot change a running benchmark
        self.jar_sha256 = sha256_file(self.jar)
        self.db, self.port, self.tenants = db, port, tenants
        self.jvm = ["-Xms" + xms, "-Xmx" + xmx, "-Xlog:gc:file=%s:utc" % (self.run_dir / "gc.log")] + list(extra_jvm)
        self.pool = pool
        self.env_extra = env_extra or {}
        # Explicit in both modes: an inherited LEDGERFLOW_PROCESSING_MODE can never turn a trial into the other system.
        if processing not in ("synchronous", "asynchronous"):
            raise ValueError("processing must be synchronous or asynchronous")
        self.processing = processing
        self.proc = None
        self.log = None
        self.started_epoch = None

    def env(self):
        e = child_environment(os.environ, {})
        e.update({
            "JAVA_HOME": java_home(),
            "LEDGERFLOW_DB_URL": self.db.jdbc_url(),
            "LEDGERFLOW_DB_USER": "ledgerflow_runtime", "LEDGERFLOW_DB_PASSWORD": self.db.runtime_password,
            "LEDGERFLOW_MIGRATION_USER": "ledgerflow_migrator", "LEDGERFLOW_MIGRATION_PASSWORD": self.db.migrator_password,
            "LEDGERFLOW_API_PORT": str(self.port),
            "LEDGERFLOW_DEMO_SEED_TENANTS": ",".join(self.tenants),
            "LEDGERFLOW_PROCESSING_MODE": self.processing,
            "LEDGERFLOW_NOTIFICATIONS_MODE": "outbox" if self.processing == "asynchronous" else "none",
        })
        if self.pool:
            e["SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE"] = str(self.pool)
        e.update(self.env_extra)
        return e

    def command(self):
        return [os.path.join(java_home(), "bin", "java")] + self.jvm + ["-jar", str(self.jar)]

    def start(self, timeout=180):
        env = self.env()
        require_disposable_env("api", env, db_port=self.db.port)     # before anything is opened or launched
        self.log = open(self.run_dir / "api.log", "wb")
        self.started_epoch = time.time()
        self.proc = subprocess.Popen(self.command(), env=env, stdout=self.log, stderr=subprocess.STDOUT,
                                     stdin=subprocess.DEVNULL, start_new_session=True)
        url = "http://127.0.0.1:%d/actuator/health/readiness" % self.port
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise CommandError("API exited with %s during start-up; see %s" % (self.proc.returncode, self.run_dir / "api.log"))
            try:
                with urllib.request.urlopen(url, timeout=2) as r:
                    if r.status == 200:
                        return
            except OSError:
                pass
            time.sleep(0.5)
        raise CommandError("API not ready after %ss" % timeout)

    @property
    def pid(self):
        return self.proc.pid if self.proc else None

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def prometheus(self):
        with urllib.request.urlopen("http://127.0.0.1:%d/actuator/prometheus" % self.port, timeout=10) as r:
            return r.read().decode("utf-8")

    def stop(self, grace=30):
        if self.proc is None:
            return {"stopped": True, "exit": None}
        if self.proc.poll() is None:
            os.killpg(self.proc.pid, signal.SIGTERM)
            try:
                self.proc.wait(grace)
            except subprocess.TimeoutExpired:
                os.killpg(self.proc.pid, signal.SIGKILL)
                self.proc.wait(10)
        if self.log:
            self.log.close()
        from .services import process_group_alive
        gone = not process_group_alive(self.proc.pid)
        return {"stopped": gone and self.proc.returncode is not None, "exit": self.proc.returncode, "group_gone": gone}


PROM = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+([0-9.eE+\-]+|NaN)$")
WANTED = ("jvm_gc_pause_seconds_count", "jvm_gc_pause_seconds_sum", "jvm_gc_pause_seconds_max", "jvm_memory_used_bytes",
          "jvm_memory_max_bytes", "hikaricp_connections_active", "hikaricp_connections_idle", "hikaricp_connections_pending",
          "hikaricp_connections_max", "hikaricp_connections_timeout_total", "hikaricp_connections_acquire_seconds_count",
          "hikaricp_connections_acquire_seconds_sum", "hikaricp_connections_acquire_seconds_max",
          "process_cpu_usage", "system_cpu_usage", "jvm_threads_live_threads", "tomcat_threads_busy_threads")


def parse_prometheus(text):
    """Sum each wanted metric over its label sets, except `jvm_memory_used_bytes` which is kept for the heap only."""
    out = {}
    for line in text.splitlines():
        m = PROM.match(line.strip())
        if not m or m.group(1) not in WANTED:
            continue
        name, labels, value = m.group(1), m.group(2) or "", m.group(3)
        if value == "NaN":
            continue
        if name.startswith("jvm_memory") and 'area="heap"' not in labels:
            continue
        if name.endswith("_max") and "gc_pause" in name:
            out[name] = max(out.get(name, 0.0), float(value))
        else:
            out[name] = out.get(name, 0.0) + float(value)
    return out


GC_LINE = re.compile(r"^\[([0-9T:\-.]+)\+0000\].*Pause .* ([0-9.]+)ms$")


def parse_gc_log(path, window=None):
    """Pause count, total and maximum (ms) from a -Xlog:gc:utc log; optionally only pauses inside
    window = (start_epoch, end_epoch)."""
    from datetime import datetime, timezone
    total = count = 0
    worst = 0.0
    try:
        lines = Path(path).read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return None
    for line in lines:
        m = GC_LINE.match(line)
        if not m:
            continue
        if window:
            ts = datetime.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S.%f").replace(tzinfo=timezone.utc).timestamp()
            if not window[0] <= ts < window[1]:
                continue
        ms = float(m.group(2))
        count += 1
        total += ms
        worst = max(worst, ms)
    return {"pauses": count, "total_pause_ms": round(total, 3), "max_pause_ms": round(worst, 3)}
