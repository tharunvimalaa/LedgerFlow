"""Fail-closed isolation of every benchmark resource from the live environment (Stage 2H.0, ADR-0023).

A trial creates containers, volumes, a Kafka consumer group and several child processes. Every one of them must be
disposable, uniquely named for the trial and provably not part of the live local environment (`infra/compose.yaml`):
the `ledgerflow-postgres` / `ledgerflow-kafka` containers, their volumes, ports 15432 / 19092 (55432 / 59092 before Stage 3A) and the production
consumer group. The checks here run BEFORE anything is created or launched and raise `IsolationError`; nothing is
"corrected" silently.

Why child environments matter: the worker-jar processes fall back to the live defaults (`127.0.0.1:15432`,
`127.0.0.1:19092`, group `ledgerflow.reconciliation.v1`) when a variable is missing. A child therefore never inherits
a `LEDGERFLOW_*` variable from the shell, every variable it needs is given explicitly, and the explicit values are
checked against this trial's own resources.
"""

import re

PREFIX = "ledgerflow-bench-"
LABEL = "ledgerflow.bench.run"
COMPONENT_LABEL = "ledgerflow.bench.component"
LIVE_CONTAINERS = frozenset({"ledgerflow-postgres", "ledgerflow-kafka", "ledgerflow-kafka-init"})
LIVE_VOLUMES = frozenset({"ledgerflow-pgdata", "ledgerflow-kafkadata"})
LIVE_NAMES = LIVE_CONTAINERS | LIVE_VOLUMES
# 15432/19092 since Stage 3A (ADR-0024); 55432/59092 before, still refused in case an old .env names them.
LIVE_PORTS = frozenset({15432, 19092, 55432, 59092})
LIVE_GROUPS = frozenset({"ledgerflow.reconciliation.v1"})
GROUP_PREFIX = "ledgerflow.bench."
_RUN_ID = re.compile(r"^[0-9]{8}t[0-9]{6}-[0-9a-f]{4}$")
_GROUP = re.compile(r"^[a-z0-9][a-z0-9._-]{0,127}$")
# Inherited variables that could redirect or reconfigure a child: never passed through.
_STRIPPED_PREFIXES = ("LEDGERFLOW_", "SPRING_", "JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS", "_JAVA_OPTIONS", "KAFKA_", "PG")


class IsolationError(RuntimeError):
    pass


def require_run_id(run_id):
    if not _RUN_ID.match(run_id or ""):
        raise IsolationError("run id %r is not a harness run id" % (run_id,))
    return run_id


def require_bench_name(name):
    """A container or volume name the harness may create or remove: the prefix, never a live name."""
    if not isinstance(name, str) or not name.startswith(PREFIX) or name in LIVE_NAMES:
        raise IsolationError("refusing resource %r: not a disposable benchmark name (prefix %s)" % (name, PREFIX))
    return name


def require_bench_port(port):
    if not isinstance(port, int) or not 1024 < port < 65536 or port in LIVE_PORTS:
        raise IsolationError("refusing port %r: live or invalid (live ports %s)" % (port, sorted(LIVE_PORTS)))
    return port


def trial_group(run_id):
    return GROUP_PREFIX + require_run_id(run_id)


def require_bench_group(group, run_id):
    if group in LIVE_GROUPS or group != trial_group(run_id) or not _GROUP.match(group):
        raise IsolationError("refusing consumer group %r: a trial uses only its own group %s" % (group, trial_group(run_id)))
    return group


def child_environment(base, explicit):
    """The environment of a child process: the parent's, minus anything that could redirect it, plus `explicit`."""
    env = {k: v for k, v in base.items() if not k.startswith(_STRIPPED_PREFIXES)}
    env.update(explicit)
    return env


# What each kind of child must be given explicitly (a missing one would fall back to a live default).
REQUIRED = {
    "api": ("LEDGERFLOW_DB_URL", "LEDGERFLOW_DB_USER", "LEDGERFLOW_DB_PASSWORD", "LEDGERFLOW_MIGRATION_USER",
            "LEDGERFLOW_MIGRATION_PASSWORD", "LEDGERFLOW_API_PORT", "LEDGERFLOW_PROCESSING_MODE",
            "LEDGERFLOW_NOTIFICATIONS_MODE"),
    "relay": ("LEDGERFLOW_DB_URL", "LEDGERFLOW_DB_USER", "LEDGERFLOW_DB_PASSWORD", "LEDGERFLOW_KAFKA_BOOTSTRAP",
              "LEDGERFLOW_RELAY_NAME"),
    "worker": ("LEDGERFLOW_DB_URL", "LEDGERFLOW_DB_USER", "LEDGERFLOW_DB_PASSWORD", "LEDGERFLOW_KAFKA_BOOTSTRAP",
               "LEDGERFLOW_RECON_GROUP", "LEDGERFLOW_WORKER_NAME"),
    "sweeper": ("LEDGERFLOW_DB_URL", "LEDGERFLOW_DB_USER", "LEDGERFLOW_DB_PASSWORD", "LEDGERFLOW_SWEEPER_NAME"),
    "recovery": ("LEDGERFLOW_DB_URL", "LEDGERFLOW_DB_USER", "LEDGERFLOW_DB_PASSWORD", "LEDGERFLOW_RECOVERY_GROUP",
                 "LEDGERFLOW_RECOVERY_NAME"),
    "lagmonitor": ("LEDGERFLOW_KAFKA_BOOTSTRAP", "LEDGERFLOW_LAG_GROUP"),
}
_LIVE_PORT_TEXT = re.compile(r":(%s)\b" % "|".join(str(p) for p in sorted(LIVE_PORTS)))


def require_disposable_env(kind, env, db_port=None, kafka_port=None, group=None, run_id=None):
    """Raise unless a child of `kind` is pointed only at this trial's database, broker and group. Every problem is
    listed. `env` is the complete environment the child will get."""
    problems = []
    if kind not in REQUIRED:
        raise IsolationError("unknown child kind %r" % kind)
    for k in REQUIRED[kind]:
        if not env.get(k):
            problems.append("%s is not set (it would fall back to a live default)" % k)
    for k, v in env.items():
        if k.startswith("LEDGERFLOW_") and isinstance(v, str) and _LIVE_PORT_TEXT.search(v):
            problems.append("%s names a live port" % k)
    if "LEDGERFLOW_DB_URL" in REQUIRED[kind]:
        try:
            require_bench_port(db_port)
            want = "jdbc:postgresql://127.0.0.1:%d/ledgerflow" % db_port
            if env.get("LEDGERFLOW_DB_URL") != want:
                problems.append("LEDGERFLOW_DB_URL is not this trial's database (%s)" % want)
            for k in ("LEDGERFLOW_MIGRATION_URL",):
                if k in env and env[k] != want:
                    problems.append("%s is not this trial's database" % k)
        except IsolationError as e:
            problems.append(str(e))
    if "LEDGERFLOW_KAFKA_BOOTSTRAP" in REQUIRED[kind]:
        try:
            require_bench_port(kafka_port)
            if env.get("LEDGERFLOW_KAFKA_BOOTSTRAP") != "127.0.0.1:%d" % kafka_port:
                problems.append("LEDGERFLOW_KAFKA_BOOTSTRAP is not this trial's broker (127.0.0.1:%d)" % kafka_port)
        except IsolationError as e:
            problems.append(str(e))
    for k in ("LEDGERFLOW_RECON_GROUP", "LEDGERFLOW_RECOVERY_GROUP", "LEDGERFLOW_LAG_GROUP"):
        if k in REQUIRED[kind]:
            try:
                require_bench_group(env.get(k), run_id)
                if group is not None and env.get(k) != group:
                    problems.append("%s is not this trial's group" % k)
            except IsolationError as e:
                problems.append("%s: %s" % (k, e))
    if problems:
        raise IsolationError("refusing to start %s: %s" % (kind, "; ".join(problems)))
    return env
