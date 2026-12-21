"""Resource sampling during a run, with bounded memory and an honest account of what was and was not available.

Sampled every `interval` seconds on a background thread: CPU time and RSS of every JVM of the system under test (from
`ps`: CPU is the delta of cumulative CPU seconds, so it is in cores, not a decayed percentage), CPU/memory/block I/O
of every container of the system (`docker stats`: the database, and the broker in a distributed trial), database lock
waiters and active backends (`pg_stat_activity` / `pg_locks`), CPU of the load generator itself (`getrusage`) and the
host load average. Sampling costs a little (a `docker exec` and a `docker stats` per tick); that observer overhead is
part of the measurement and is stated in the report.

Stage 2H.0 (ADR-0023): processes are named (`api`, `relay`, `worker-1`, ...); the API keeps its 1H keys
(`api_cpu_cores`, `api_rss_bytes`) and the database container its `db_*` keys, so 1H results stay comparable. Each
sample also carries the TOTAL cost of the system under test, so extra workers are never counted as free:
`sut_cpu_cores` = the sum of its processes' CPU plus its containers' CPU, `sut_memory_bytes` = their RSS plus the
containers' memory. Observer processes (the lag monitor) are kept apart (`observer_*`), and so is the generator.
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
    def __init__(self, processes, db, interval=3.0, runner=run, clock=time.monotonic, containers=None, observers=None):
        """`processes`: {name: pid} of the system under test (an int is the API alone, as in 1H); `containers`:
        {prefix: container name} (default: the database as `db`); `observers`: {name: pid} measured separately."""
        self.processes = {"api": processes} if isinstance(processes, int) or processes is None else dict(processes)
        self.observers = dict(observers or {})
        self.api_pid = self.processes.get("api")
        self.db, self.interval, self.runner, self.clock = db, interval, runner, clock
        self.containers = dict(containers) if containers else {"db": db.name}
        self.samples = []
        self.truncated = False
        self.errors = {}
        self._stop = threading.Event()
        self._thread = None
        self._t0 = None
        self._last_cpu = {}
        self._last_api_cpu = self._last_gen_cpu = None

    def _note(self, what, e):
        self.errors[what] = self.errors.get(what, 0) + 1

    def set_processes(self, processes, observers=None):
        """Replace the process set (a component started or stopped). CPU deltas restart for new names."""
        self.processes = dict(processes)
        if observers is not None:
            self.observers = dict(observers)

    def _processes(self, now):
        """CPU (cores) and RSS of every named process, from one `ps` call."""
        named = [(k, p, "sut") for k, p in self.processes.items() if p] + \
                [(k, p, "observer") for k, p in self.observers.items() if p]
        if not named:
            return {}
        try:
            out = self.runner(["ps", "-o", "pid=,cputime=,rss=", "-p", ",".join(str(p) for _, p, _ in named)],
                              timeout=5, check=False)
        except CommandError as e:
            self._note("processes", e)
            return {}
        seen = {}
        for line in out.splitlines():
            parts = line.split()
            try:
                seen[int(parts[0])] = (parse_cputime(parts[1]), int(parts[2]) * 1024)
            except (IndexError, ValueError):
                continue
        res = {}
        cpu_total, rss_total, complete = 0.0, 0, True
        for name, pid, role in named:
            key = name if role == "sut" else "observer_" + name
            if pid not in seen:
                self._note("process " + name, None)
                complete = complete and role != "sut"
                continue
            cpu, rss = seen[pid]
            res[key + "_rss_bytes"] = rss
            last = self._last_cpu.get(key)
            if last is not None and now > last[0]:
                cores = round((cpu - last[1]) / (now - last[0]), 3)
                res[key + "_cpu_cores"] = cores
                if role == "sut":
                    cpu_total += cores
            elif role == "sut":
                complete = False
            self._last_cpu[key] = (now, cpu)
            if role == "sut":
                rss_total += rss
        res["_proc_cpu_total"], res["_proc_rss_total"], res["_proc_complete"] = cpu_total, rss_total, complete
        return res

    def _api(self, now):            # kept for callers and tests of the 1H interface
        res = self._processes(now)
        return {k: v for k, v in res.items() if k.startswith("api_")}

    def _container(self):
        """CPU, memory and block I/O of every container of the system, from one `docker stats` call."""
        import json
        names = list(self.containers.values())
        try:
            lines = self.runner(["docker", "stats", "--no-stream", "--format", "{{json .}}"] + names,
                                timeout=20).strip().splitlines()
        except CommandError as e:
            self._note("container", e)
            return {}
        res = {}
        by_name = {}
        for line in lines:
            try:
                d = json.loads(line)
                by_name[d.get("Name")] = d
            except ValueError:
                continue
        if len(names) == 1 and len(by_name) == 1 and names[0] not in by_name:     # a stub without names
            by_name = {names[0]: next(iter(by_name.values()))}
        cpu_total, mem_total, complete = 0.0, 0, True
        for prefix, name in self.containers.items():
            d = by_name.get(name)
            try:
                mem = parse_size((d.get("MemUsage") or "").split("/")[0])
                blk = (d.get("BlockIO") or "").split("/")
                cpu = float(d["CPUPerc"].rstrip("%"))
            except (AttributeError, ValueError, KeyError, IndexError) as e:
                self._note("container " + prefix, e)
                complete = False
                continue
            res.update({prefix + "_cpu_percent_of_one_core": cpu, prefix + "_mem_bytes": mem,
                        prefix + "_block_read_bytes_cum": parse_size(blk[0]) if len(blk) == 2 else None,
                        prefix + "_block_write_bytes_cum": parse_size(blk[1]) if len(blk) == 2 else None})
            cpu_total += cpu / 100.0
            mem_total += mem or 0
        res["_ct_cpu_total"], res["_ct_mem_total"], res["_ct_complete"] = cpu_total, mem_total, complete
        return res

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
        s.update(self._processes(now))
        s.update(self._generator(now))
        s.update(self._container())
        s.update(self._locks())
        proc_cpu, proc_rss, proc_ok = s.pop("_proc_cpu_total", None), s.pop("_proc_rss_total", None), s.pop("_proc_complete", False)
        ct_cpu, ct_mem, ct_ok = s.pop("_ct_cpu_total", None), s.pop("_ct_mem_total", None), s.pop("_ct_complete", False)
        if proc_ok and ct_ok:            # a total only when every component was measured in this sample
            s["sut_cpu_cores"] = round(proc_cpu + ct_cpu, 3)
            s["sut_memory_bytes"] = proc_rss + ct_mem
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
