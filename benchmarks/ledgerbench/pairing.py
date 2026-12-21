"""Paired comparison of a synchronous and a distributed trial (Stage 2H.0, ADR-0023).

Two results form a valid pair only if everything except the architecture is identical: the commit (clean tree), the
API and worker jars, the dataset (workload hash and every file checksum), the offered schedule, the generator's
bounds, the database limits and the API's JVM and pool, and the protocol flags. `pair_problems` lists every
difference; `compare` puts the headline figures side by side, the whole system's resource cost included.
"""

# Every field here must be PRESENT (not missing, not null) in both results and EQUAL between them.
MUST_MATCH = (
    ("software_git.commit", "commit"),
    ("software.api_jar_sha256", "API jar"),
    ("software.worker_jar_sha256", "worker jar"),
    ("software.java", "Java version"),
    ("software.python", "Python version"),
    ("software.harness_version", "harness version"),
    ("dataset.workload_sha256", "workload hash"),
    ("dataset.files", "dataset file checksums"),
    ("dataset.events", "dataset size"),
    ("config.load.rate", "offered rate"),
    ("config.load.warmup_s", "warm-up"),
    ("config.load.duration_s", "measurement window"),
    ("config.load.workers", "generator workers"),
    ("config.load.max_backlog", "generator backlog bound"),
    ("config.load.max_shed", "max shed"),
    ("config.load.retries", "retries"),
    ("config.load.backoff", "retry backoff"),
    ("config.load.timeout", "request timeout"),
    ("config.load.max_run_s", "load deadline (--max-run-s)"),
    ("config.drain_timeout_s", "drain timeout"),
    ("config.jvm", "API JVM heap"),
    ("config.hikari_pool", "API pool"),
    ("config.database_container", "database container limits (requested)"),
    ("docker.database_container.image_id", "database image id"),
    ("docker.database_container.cpus_limit", "database CPU limit (applied)"),
    ("docker.database_container.memory_limit_bytes", "database memory limit (applied)"),
    ("docker.NCPU", "Docker CPUs"),
    ("docker.MemTotal", "Docker memory"),
    ("docker.ServerVersion", "Docker version"),
    ("docker.Architecture", "Docker architecture"),
    ("config.sampler_interval_s", "resource sampling interval"),
    ("config.progress_interval_s", "progress sampling interval"),
    ("protocol.require_steady_state", "steady-state requirement"),
    ("protocol.pair_key", "pair key"),
)

_MISSING = object()


def get(doc, path, missing=None):
    """`path` is "a.b.c" or a tuple of keys (for keys that contain dots); `missing` if any key is absent."""
    node = doc
    for part in (path.split(".") if isinstance(path, str) else path):
        if not isinstance(node, dict) or part not in node:
            return missing
        node = node[part]
    return node


def pair_problems(sync, dist):
    problems = []
    if (get(sync, "system.name"), get(dist, "system.name")) != ("sync", "distributed"):
        problems.append("a pair is one sync and one distributed result (got %s and %s)"
                        % (get(sync, "system.name"), get(dist, "system.name")))
    for r, name in ((sync, "sync"), (dist, "distributed")):
        if get(r, "software_git.dirty") is not False:
            problems.append("the %s trial ran from a dirty or unknown tree" % name)
        if r.get("valid") is not True:
            problems.append("the %s trial is not valid" % name)
        if r.get("kind") != "benchmark":
            problems.append("the %s trial is not a `benchmark` run (%s)" % (name, r.get("kind")))
        if r.get("cleanup_verified") is not True:
            problems.append("the %s trial's cleanup was not verified" % name)
    for path, what in MUST_MATCH:
        a, b = get(sync, path, _MISSING), get(dist, path, _MISSING)
        absent = [n for n, v in (("sync", a), ("distributed", b)) if v is _MISSING or v is None]
        if absent:
            problems.append("%s missing in the %s result" % (what, " and ".join(absent)))
        elif a != b:
            problems.append("%s differs (%s vs %s)" % (what, _short(a), _short(b)))
    return problems


def _short(v):
    s = repr(v)
    return s if len(s) <= 60 else s[:57] + "..."


ROWS = (
    ("offered /s", "load.throughput.offered_per_s"),
    ("HTTP acknowledged in window /s", "load.throughput.completed_in_window_per_s"),
    ("HTTP p50 from send ms", "load.latency_ms.service_cohort.p50"),
    ("HTTP p95 from send ms", "load.latency_ms.service_cohort.p95"),
    ("HTTP p99 from send ms", "load.latency_ms.service_cohort.p99"),
    ("HTTP p99 from schedule ms", "load.latency_ms.scheduled_cohort.p99"),
    ("durable effects committed in window /s (observed)", "progress.unique_financial_effects_committed_in_window.per_s"),
    ("  invoices committed in window /s", "progress.invoices_committed_in_window.per_s"),
    ("  payments committed in window /s", "progress.payments_committed_in_window.per_s"),
    ("  allocations committed in window /s", "progress.allocations_committed_in_window.per_s"),
    ("notifications completed in window /s (observed)", "progress.notifications_completed_in_window.per_s"),
    ("end-to-end backlog max in window", "progress.end_to_end_backlog.max_in_window"),
    ("end-to-end backlog stable", "progress.end_to_end_backlog.stable"),
    ("Kafka lag max in window", "distributed.kafka_lag_in_window.max"),
    ("completion proxy p99 ms (payments, window cohort)",
     ("distributed", "latency_proxy_ms", "window_cohort", "completion:payment.received", "p99_ms")),
    ("drain after last arrival s", "drain.total_after_last_arrival_s"),
    ("system CPU mean in window (cores)", "resources.during_measurement_window.sut_cpu_cores.mean"),
    ("system memory max in window (MiB)", "resources.during_measurement_window.sut_memory_bytes.max"),
    ("database CPU mean in window (% of one core)", "resources.during_measurement_window.db_cpu_percent_of_one_core.mean"),
    ("DB connections max in window", "progress.database_connections_in_window.max"),
    ("WAL bytes whole run", "database.engine_counter_delta_run.wal.wal_bytes"),
    ("verdict", "verdict.verdict"),
)


def compare(sync, dist):
    rows = []
    for label, path in ROWS:
        a, b = get(sync, path), get(dist, path)
        if path == "resources.during_measurement_window.sut_memory_bytes.max":
            a, b = (None if a is None else round(a / 2 ** 20)), (None if b is None else round(b / 2 ** 20))
        rows.append({"metric": label, "sync": a, "distributed": b})
    return rows
