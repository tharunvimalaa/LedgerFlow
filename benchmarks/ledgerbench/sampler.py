"""Resource sampling during a run, with bounded memory and an honest account of what was and was not available.

Sampled every `interval` seconds on a background thread: CPU time and RSS of the API JVM (from `ps`: CPU is the
delta of cumulative CPU seconds, so it is in cores, not a decayed percentage), CPU/memory/block I/O of the database
container (`docker stats`), database lock waiters and active backends (`pg_stat_activity` / `pg_locks`), CPU of
the load generator itself (`getrusage`) and the host load average. Sampling costs a little (a `docker exec` and a
`docker stats` per tick); that observer overhead is part of the measurement and is stated in the report.
"""

import os
import re
import resource
import threading
import time

from .shell import CommandError, run

MAX_SAMPLES = 5000


def parse_cputime(text):
    """ps cumulative CPU time: [dd-]hh:mm:ss or mm:ss.ss -> seconds."""
    text = text.strip()
    days = 0
    if "-" in text:
        d, text = text.split("-", 1)
        days = int(d)
    parts = [float(x) for x in text.split(":")]
    secs = 0.0
    for p in parts:
        secs = secs * 60 + p
    return days * 86400 + secs


UNITS = {"B": 1, "KB": 1e3, "MB": 1e6, "GB": 1e9, "KIB": 1024, "MIB": 1024 ** 2, "GIB": 1024 ** 3, "TB": 1e12, "KIB/S": 1}


def parse_size(text):
    m = re.match(r"\s*([0-9.]+)\s*([A-Za-z]+)", text or "")
    if not m:
        return None
    return int(float(m.group(1)) * UNITS.get(m.group(2).upper(), 1))


class ResourceSampler:
    def __init__(self, api_pid, db, interval=3.0, runner=run, clock=time.monotonic):
        self.api_pid, self.db, self.interval, self.runner, self.clock = api_pid, db, interval, runner, clock
        self.samples = []
        self.truncated = False
        self.errors = {}
        self._stop = threading.Event()
        self._thread = None
        self._t0 = None
        self._last_api_cpu = self._last_gen_cpu = None

    def _note(self, what, e):
        self.errors[what] = self.errors.get(what, 0) + 1

    def _api(self, now):
        try:
            out = self.runner(["ps", "-o", "cputime=,rss=", "-p", str(self.api_pid)], timeout=5).split()
            cpu, rss = parse_cputime(out[0]), int(out[1]) * 1024
        except (CommandError, IndexError, ValueError) as e:
            self._note("api", e)
            return {}
        res = {"api_rss_bytes": rss}
        if self._last_api_cpu is not None:
            dt = now - self._last_api_cpu[0]
            if dt > 0:
                res["api_cpu_cores"] = round((cpu - self._last_api_cpu[1]) / dt, 3)
        self._last_api_cpu = (now, cpu)
        return res

    def _container(self):
        try:
            import json
            d = json.loads(self.runner(["docker", "stats", "--no-stream", "--format", "{{json .}}", self.db.name],
                                       timeout=20).strip().splitlines()[0])
            mem = (d.get("MemUsage") or "").split("/")[0]
            blk = (d.get("BlockIO") or "").split("/")
            return {"db_cpu_percent_of_one_core": float(d["CPUPerc"].rstrip("%")), "db_mem_bytes": parse_size(mem),
                    "db_block_read_bytes_cum": parse_size(blk[0]) if len(blk) == 2 else None,
                    "db_block_write_bytes_cum": parse_size(blk[1]) if len(blk) == 2 else None}
        except (CommandError, ValueError, KeyError, IndexError) as e:
            self._note("container", e)
            return {}

    def _locks(self):
        try:
            d = self.db.psql_json("""SELECT json_build_object(
                  'active_backends', (SELECT count(*) FROM pg_stat_activity WHERE datname = 'ledgerflow'
                       AND backend_type = 'client backend' AND state <> 'idle' AND pid <> pg_backend_pid()),
                  'lock_waiters', (SELECT count(*) FROM pg_stat_activity WHERE datname = 'ledgerflow'
                       AND wait_event_type = 'Lock'),
                  'ungranted_locks', (SELECT count(*) FROM pg_locks WHERE NOT granted))""", timeout=15)
            return {"db_" + k: v for k, v in d.items()}
        except (CommandError, ValueError, AttributeError) as e:
            self._note("locks", e)
            return {}

    def _generator(self, now):
        ru = resource.getrusage(resource.RUSAGE_SELF)
        cpu = ru.ru_utime + ru.ru_stime
        res = {"generator_load_avg_1m": round(os.getloadavg()[0], 2)}
        if self._last_gen_cpu is not None and now > self._last_gen_cpu[0]:
            res["generator_cpu_cores"] = round((cpu - self._last_gen_cpu[1]) / (now - self._last_gen_cpu[0]), 3)
        self._last_gen_cpu = (now, cpu)
        return res

    def _tick(self):
        now = self.clock()
        s = {"t": round(now - self._t0, 2)}
        s.update(self._api(now))
        s.update(self._generator(now))
        s.update(self._container())
        s.update(self._locks())
        if len(self.samples) < MAX_SAMPLES:
            self.samples.append(s)
        else:
            self.truncated = True

    def start(self):
        self._t0 = self.clock()
        self._thread = threading.Thread(target=self._loop, name="bench-sampler", daemon=True)
        self._thread.start()

    def _loop(self):
        while not self._stop.is_set():
            started = self.clock()
            self._tick()
            self._stop.wait(max(0.1, self.interval - (self.clock() - started)))

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=30)

    def summary(self, t_from=None, t_to=None):
        """Mean and peak of each series; optionally restricted to samples with t in [t_from, t_to)."""
        rows = [s for s in self.samples if (t_from is None or s["t"] >= t_from) and (t_to is None or s["t"] < t_to)]
        out = {"samples": len(rows), "interval_s": self.interval, "truncated": self.truncated,
               "unavailable_after_errors": dict(self.errors)}
        keys = {k for s in rows for k in s if k != "t"}
        for k in sorted(keys):
            vals = [s[k] for s in rows if s.get(k) is not None]
            if not vals:
                continue
            if k.endswith("_cum"):
                out[k.replace("_cum", "_delta")] = vals[-1] - vals[0]
            else:
                out[k] = {"mean": round(sum(vals) / len(vals), 3), "max": max(vals)}
        return out
