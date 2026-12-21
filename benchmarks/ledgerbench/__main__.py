"""python3 -m ledgerbench run | resources | cleanup | publish | pair"""

import argparse
import sys

from ledgersim.config import ConfigError

from . import dockerdb, services
from .run import DEFAULT_OUT, GUARD_FAULTS, RUN_FAULTS, SYSTEMS, run_benchmark


def parser():
    p = argparse.ArgumentParser(prog="ledgerbench", description=__doc__)
    sub = p.add_subparsers(dest="command", required=True)
    r = sub.add_parser("run", help="provision a disposable database and API, run one constant-arrival-rate trial, "
                                   "drain, verify, clean up")
    r.add_argument("--events", default="1k", help="dataset size (LedgerSim notation: 1k, 10k, 100k, 1m)")
    r.add_argument("--seed", type=int, default=20261219)
    r.add_argument("--tenants", type=int, default=5)
    r.add_argument("--distribution", choices=("uniform", "skewed"), default="skewed")
    r.add_argument("--rate", type=float, required=True, help="offered arrivals per second (constant)")
    r.add_argument("--warmup", type=float, default=2.0, help="seconds of warm-up arrivals, not measured")
    r.add_argument("--duration", type=float, required=True, help="seconds of measured arrivals")
    r.add_argument("--workers", type=int, default=16, help="max in-flight requests (one per worker)")
    r.add_argument("--max-backlog", type=int, default=2000, help="max queued arrivals before shedding")
    r.add_argument("--max-shed", type=int, default=100000, help="abort the run as overloaded beyond this many shed arrivals")
    r.add_argument("--retries", type=int, default=0, help="idempotent resubmissions after a transport error or 503")
    r.add_argument("--timeout", type=float, default=30.0, help="per-request timeout, seconds")
    r.add_argument("--max-problems", type=int, default=50)
    r.add_argument("--max-run-s", type=float, default=None, help="wall-clock bound from the first arrival, covering scheduling, queue drain and catch-up (default: schedule length + 120 s)")
    r.add_argument("--drain-timeout", type=float, default=120.0)
    r.add_argument("--sample-interval", type=float, default=3.0)
    r.add_argument("--xms", default="512m")
    r.add_argument("--xmx", default="1g")
    r.add_argument("--pool", type=int, default=None, help="Hikari maximum pool size (default: the application's 10)")
    r.add_argument("--db-cpus", default="2")
    r.add_argument("--db-memory", default="1g")
    r.add_argument("--inject-kill-api-after", type=float, default=None, metavar="SECONDS",
                   help="harness self-test only: SIGKILL the API this many seconds into the load, to check that "
                        "failures are reported, the run is judged invalid and everything is cleaned up")
    r.add_argument("--inject-guard-fault", default=None, choices=sorted(GUARD_FAULTS),
                   help="harness self-test only: weaken the disposable database, to check the guard check refuses")
    # Stage 2H.0 (ADR-0023): the distributed system and the paired protocol.
    r.add_argument("--system", choices=SYSTEMS, default="sync",
                   help="sync: the V1 synchronous baseline (default, unchanged); distributed: asynchronous API, Kafka, "
                        "outbox relay and reconciliation worker replicas")
    r.add_argument("--replicas", type=int, default=1, help="distributed: reconciliation worker processes (1 to 16; "
                                                           "8 partitions per topic, so more than 8 leaves some idle)")
    r.add_argument("--recon-concurrency", type=int, default=1, help="distributed: consumer threads per worker process")
    r.add_argument("--processing-threads", type=int, default=None, help="distributed: database threads per consumer "
                                                                        "(default: the worker's 4)")
    r.add_argument("--worker-xms", default="128m")
    r.add_argument("--worker-xmx", default="256m", help="heap of each relay, worker and sweeper JVM")
    r.add_argument("--kafka-cpus", default="1")
    r.add_argument("--kafka-memory", default="1g")
    r.add_argument("--sweeper", choices=("audit", "concurrent"), default="audit",
                   help="audit (default; the only role a `benchmark` run allows): no sweeper while measuring, then a "
                        "post-drain sweep that must find nothing; concurrent: the production composition, exploratory")
    r.add_argument("--recovery-worker", action="store_true",
                   help="distributed, exploratory only: also run the parked-notification recovery worker")
    r.add_argument("--lag-interval-ms", type=int, default=2000, help="consumer-lag monitor interval")
    r.add_argument("--progress-interval", type=float, default=1.0, help="committed-state observation interval, seconds")
    r.add_argument("--require-steady-state", action="store_true",
                   help="invalid unless the first autoanalyze of allocations happened before the measurement window "
                        "(the 2H protocol)")
    r.add_argument("--require-host-conditions", action="store_true",
                   help="refuse unless on AC power, Low Power Mode off and sleep prevented (always on for `benchmark`)")
    r.add_argument("--pair-key", default=None, help="free-form identifier of the paired trial this run belongs to")
    r.add_argument("--inject-fault", default=None, choices=sorted(RUN_FAULTS),
                   help="harness self-test only: %s" % "; ".join("%s = %s" % kv for kv in sorted(RUN_FAULTS.items())))
    r.add_argument("--label", default="adhoc")
    r.add_argument("--kind", default="exploratory",
                   choices=("infrastructure-verification", "exploratory", "benchmark"),
                   help="how the result may be used; only `benchmark` runs may be quoted, and only if valid")
    r.add_argument("--out-dir", default=str(DEFAULT_OUT))
    sub.add_parser("resources", help="list benchmark containers, volumes and leftover benchmark JVMs (never anything else)")
    pr = sub.add_parser("pair", help="check that a sync and a distributed result form a fair pair, and compare them")
    pr.add_argument("sync_result")
    pr.add_argument("distributed_result")
    pub = sub.add_parser("publish", help="copy a run's result.json to a tracked location with machine-specific paths removed")
    pub.add_argument("--allow-ineligible", action="store_true",
                     help="publish an invalid or unverified-cleanup result as evidence (e.g. a fault-injection run)")
    pub.add_argument("run_dir")
    pub.add_argument("destination")
    c = sub.add_parser("cleanup", help="remove leftover benchmark containers and volumes (label and name prefix only)")
    c.add_argument("--yes", action="store_true")
    return p


KIND_NOTES = {
    "infrastructure-verification": "Verifies the harness itself. Not a performance result and not to be quoted as one.",
    "exploratory": "Not a headline result.",
    "benchmark": "A benchmark run: quotable only if valid, with the hardware and limits stated.",
}


def main(argv=None):
    a = parser().parse_args(argv)
    if a.command == "resources":
        containers, volumes = dockerdb.list_benchmark_resources()
        procs = services.list_benchmark_processes()
        print("containers: %s\nvolumes: %s" % (containers or "none", volumes or "none"))
        if procs:                  # printed only when present, so the 1H runner's exact "none/none" check still holds
            print("processes: %s" % ", ".join("%(pid)d (%(jar)s of %(run_id)s)" % p for p in procs))
        return 0
    if a.command == "cleanup":
        containers, volumes = dockerdb.list_benchmark_resources()
        procs = services.list_benchmark_processes()
        print("would stop processes %s and remove containers %s and volumes %s" % (
            [p["pid"] for p in procs], containers, volumes))
        if not a.yes:
            print("add --yes to remove them")
            return 0
        left = services.stop_benchmark_processes(procs)
        dockerdb.remove_benchmark_resources()
        if left:
            print("processes still running: %s" % [p["pid"] for p in left], file=sys.stderr)
            return 2
        return 0
    if a.command == "pair":
        import json
        from . import pairing
        docs = [json.loads(open(p, encoding="utf-8").read()) for p in (a.sync_result, a.distributed_result)]
        problems = pairing.pair_problems(*docs)
        for row in pairing.compare(*docs):
            print("%-52s %18s %18s" % (row["metric"], row["sync"], row["distributed"]))
        if problems:
            print("NOT a valid pair:\n  - " + "\n  - ".join(problems), file=sys.stderr)
            return 2
        print("valid pair")
        return 0
    if a.command == "publish":
        import json
        from pathlib import Path
        from . import ROOT
        text = (Path(a.run_dir) / "result.json").read_text(encoding="utf-8")
        doc = json.loads(text)
        if not doc.get("eligible_for_publication") and not a.allow_ineligible:
            print("refused: this result is not eligible for publication as a valid benchmark (valid=%s, cleanup_verified=%s, "
                  "status=%s); use --allow-ineligible to keep it as evidence of a failure" % (
                      doc.get("valid"), doc.get("cleanup_verified"), doc.get("status")), file=sys.stderr)
            return 2
        text = text.replace(str(ROOT), "<repo>").replace(str(Path.home()), "<home>")
        json.loads(text)
        Path(a.destination).parent.mkdir(parents=True, exist_ok=True)
        Path(a.destination).write_text(text, encoding="utf-8")
        print("published %s" % a.destination)
        return 0
    a.kind_note = KIND_NOTES[a.kind]
    try:
        code, _ = run_benchmark(a)
        return code
    except (ConfigError, ValueError) as e:
        print("refused: %s" % e, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
