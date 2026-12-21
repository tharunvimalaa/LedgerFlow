"""Child JVMs of a distributed trial (Stage 2H.0, ADR-0023): the outbox relay, reconciliation workers, the recovery
sweeper, the parked-notification recovery worker and the read-only consumer-lag monitor.

Every one runs from the trial's private copy of the packaged worker jar, in its own session (so a SIGKILL of its
process group cannot miss a child), with an environment built by `isolation.child_environment` and checked by
`isolation.require_disposable_env` before launch, and logs to its own file in the run directory. `stop` sends SIGTERM,
waits, escalates to SIGKILL, and then confirms the process group is gone.
"""

import os
import re
import signal
import subprocess
import time
from pathlib import Path

from .isolation import child_environment, require_disposable_env
from .shell import CommandError

LAUNCHER = "org.springframework.boot.loader.launch.PropertiesLauncher"
MAINS = {
    "relay": None,                                    # the jar's default entry point
    "worker": "dev.ledgerflow.worker.reconciliation.ReconciliationWorkerMain",
    "sweeper": "dev.ledgerflow.worker.sweeper.RecoverySweeperMain",
    "recovery": "dev.ledgerflow.worker.recovery.RecoveryWorkerMain",
    "lagmonitor": "dev.ledgerflow.worker.ops.ConsumerLagMonitor",
}
READY = {
    "relay": re.compile(r"outbox relay \S+ started"),
    "worker": re.compile(r"reconciliation worker \S+ started"),
    "sweeper": re.compile(r"recovery sweeper \S+ started"),
    "recovery": re.compile(r"recovery worker \S+ started"),
    "lagmonitor": re.compile(r'^\{"t_epoch_ms":', re.M),
}
STOPPED = {
    "relay": re.compile(r"outbox relay \S+ stopped: Stats\[(.*)\]"),
    "worker": re.compile(r"reconciliation worker \S+ stopped: Snapshot\[(.*)\]"),
    "sweeper": re.compile(r"recovery sweeper \S+ stopped: (passes=.*)$", re.M),
    "recovery": re.compile(r"recovery worker \S+ stopped: (.*)$", re.M),
}


def parse_fields(text):
    """`a=1, b=2` or `a=1 b=2` -> {"a": 1, "b": 2} (integers only)."""
    return {k: int(v) for k, v in re.findall(r"(\w+)=(-?\d+)\b", text or "")}


def process_group_alive(pgid):
    try:
        os.killpg(pgid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:          # exists but is not ours: still alive, and never ours to signal
        return True


class JavaService:
    def __init__(self, kind, name, java, jar, jvm, env, run_dir, isolation):
        if kind not in MAINS:
            raise ValueError("unknown service kind %r" % kind)
        self.kind, self.name = kind, name
        self.java, self.jar = java, Path(jar)
        self.jvm = list(jvm)
        self.run_dir = Path(run_dir)
        self.log_path = self.run_dir / ("%s.log" % name)
        self.env = child_environment(os.environ, env)
        require_disposable_env(kind, self.env, **isolation)     # before anything is launched
        self.proc = None
        self._log = None
        self.started_epoch = None
        self.stop_record = None

    def command(self):
        main = MAINS[self.kind]
        if main is None:
            return [self.java] + self.jvm + ["-jar", str(self.jar)]
        return [self.java] + self.jvm + ["-cp", str(self.jar), "-Dloader.main=" + main, LAUNCHER]

    def start(self, timeout=120, wait_ready=True):
        self._log = open(self.log_path, "wb")
        self.started_epoch = time.time()
        self.proc = subprocess.Popen(self.command(), env=self.env, stdout=self._log, stderr=subprocess.STDOUT,
                                     stdin=subprocess.DEVNULL, start_new_session=True)
        if wait_ready:
            self.wait_for(READY[self.kind], timeout)
        return self

    def wait_for(self, pattern, timeout):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if pattern.search(self.log_text()):
                return
            if self.proc.poll() is not None:
                raise CommandError("%s exited with %s during start-up; see %s" % (self.name, self.proc.returncode,
                                                                                self.log_path))
            time.sleep(0.2)
        raise CommandError("%s not ready after %ss; see %s" % (self.name, timeout, self.log_path))

    def log_text(self):
        try:
            return self.log_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return ""

    @property
    def pid(self):
        return self.proc.pid if self.proc else None

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def exit_code(self):
        return None if self.proc is None else self.proc.poll()

    def final_stats(self):
        m = STOPPED.get(self.kind) and list(STOPPED[self.kind].finditer(self.log_text()))
        return parse_fields(m[-1].group(1)) if m else None

    def stop(self, grace=30, sig=signal.SIGTERM):
        """Stop the process (and its group); confirm the group is gone. Idempotent."""
        if self.stop_record is not None:
            return self.stop_record
        if self.proc is None:
            self.stop_record = {"stopped": True, "exit": None, "never_started": True}
            return self.stop_record
        record = {"pid": self.proc.pid, "was_running": self.proc.poll() is None}
        if self.proc.poll() is None:
            try:
                os.killpg(self.proc.pid, sig)
            except ProcessLookupError:
                pass
            try:
                self.proc.wait(grace)
                record["signal"] = sig.name
            except subprocess.TimeoutExpired:
                os.killpg(self.proc.pid, signal.SIGKILL)
                self.proc.wait(10)
                record["signal"] = "SIGKILL after %ss" % grace
        if process_group_alive(self.proc.pid):           # a straggler in the group (should never happen)
            try:
                os.killpg(self.proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            time.sleep(0.5)
        record["exit"] = self.proc.returncode
        record["group_gone"] = not process_group_alive(self.proc.pid)
        record["stopped"] = record["group_gone"] and self.proc.returncode is not None
        if self._log:
            self._log.close()
        record["final_stats"] = self.final_stats()
        self.stop_record = record
        return record


_BENCH_JAR = re.compile(r"/benchmarks/out/([0-9]{8}t[0-9]{6}-[0-9a-f]{4})/ledgerflow-(api|worker)\.jar\b")


def list_benchmark_processes(ps_output=None):
    """JVMs still running from a trial's private jar copy (`benchmarks/out/<run-id>/ledgerflow-{api,worker}.jar`):
    leftovers of an interrupted trial. Nothing else can match, so nothing else is ever reported or stopped."""
    if ps_output is None:
        ps_output = subprocess.run(["ps", "-axo", "pid=,pgid=,command="], capture_output=True, text=True,
                                   timeout=20, check=True).stdout
    out = []
    for line in ps_output.splitlines():
        parts = line.split(None, 2)
        if len(parts) < 3 or not parts[0].isdigit() or not parts[1].isdigit():
            continue
        m = _BENCH_JAR.search(parts[2])
        if m and "java" in parts[2].split()[0]:
            out.append({"pid": int(parts[0]), "pgid": int(parts[1]), "run_id": m.group(1), "jar": m.group(2)})
    return out


def stop_benchmark_processes(found, grace=15):
    """SIGTERM, then SIGKILL, each leftover benchmark JVM found by `list_benchmark_processes` (and only those)."""
    for p in found:
        try:
            os.kill(p["pid"], signal.SIGTERM)
        except ProcessLookupError:
            pass
    deadline = time.monotonic() + grace
    while time.monotonic() < deadline and any(_alive(p["pid"]) for p in found):
        time.sleep(0.5)
    for p in found:
        if _alive(p["pid"]):
            try:
                os.kill(p["pid"], signal.SIGKILL)
            except ProcessLookupError:
                pass
    return [p for p in found if _alive(p["pid"])]


def _alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
