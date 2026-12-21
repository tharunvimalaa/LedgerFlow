"""Everything needed to interpret and reproduce a result: hardware, software, limits, commit, configuration."""

import json
import os
import platform
import re
from pathlib import Path

from . import HARNESS_VERSION, ROOT
from .apiprocess import java_home, sha256_file
from .shell import CommandError, run


def _try(args, **kw):
    try:
        return run(args, check=True, timeout=20, **kw).strip()
    except CommandError:
        return None


def git_state():
    sha = _try(["git", "-C", str(ROOT), "rev-parse", "HEAD"])
    status = _try(["git", "-C", str(ROOT), "status", "--porcelain"]) or ""
    return {"commit": sha, "branch": _try(["git", "-C", str(ROOT), "rev-parse", "--abbrev-ref", "HEAD"]),
            "dirty": bool(status), "uncommitted_paths": [l[3:] for l in status.splitlines()][:50]}


def hardware():
    hw = {"machine": platform.machine(), "system": platform.platform(), "python": platform.python_version()}
    if platform.system() == "Darwin":
        hw.update({"cpu": _try(["sysctl", "-n", "machdep.cpu.brand_string"]),
                   "logical_cpus": int(_try(["sysctl", "-n", "hw.ncpu"]) or 0),
                   "physical_cpus": int(_try(["sysctl", "-n", "hw.physicalcpu"]) or 0),
                   "memory_bytes": int(_try(["sysctl", "-n", "hw.memsize"]) or 0),
                   "os": _try(["sw_vers", "-productVersion"])})
    else:
        hw.update({"logical_cpus": os.cpu_count()})
    df = _try(["df", "-k", str(ROOT)])
    hw["disk"] = df.splitlines()[-1] if df else None
    hw["power_note"] = "laptop-class hardware: thermal and power management are not controlled"
    return hw


def docker_facts(db_name=None):
    info = _try(["docker", "info", "--format", "{{json .}}"])
    facts = {}
    if info:
        d = json.loads(info)
        facts = {k: d.get(k) for k in ("ServerVersion", "NCPU", "MemTotal", "OperatingSystem", "Architecture",
                                       "Driver")}
    if db_name:
        ins = _try(["docker", "inspect", "-f",
                    "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.Config.Image}} {{.Image}}", db_name])
        if ins:
            nano, mem, image, image_id = ins.split()
            facts["database_container"] = {"cpus_limit": int(nano) / 1e9, "memory_limit_bytes": int(mem),
                                           "image": image, "image_id": image_id}
    return facts


def software(jar_path=None, worker_jar_sha256=None):
    jh = java_home()
    java = run([os.path.join(jh, "bin", "java"), "-version"], check=True, timeout=20, env=dict(os.environ))
    return {"java_home": jh, "java": _try([os.path.join(jh, "bin", "java"), "--version"]),
            "maven_wrapper": (ROOT / ".mvn/wrapper/maven-wrapper.properties").read_text().split("distributionUrl=")[-1].split()[0]
            if (ROOT / ".mvn/wrapper/maven-wrapper.properties").exists() else None,
            "python": platform.python_version(), "harness_version": HARNESS_VERSION,
            "api_jar_sha256": sha256_file(jar_path) if jar_path else None,
            "worker_jar_sha256": worker_jar_sha256}


MIGRATIONS = ROOT / "persistence" / "src" / "main" / "resources" / "db" / "migration"
DURABILITY = ("fsync", "synchronous_commit", "full_page_writes")
_TRIGGER = re.compile(r"CREATE\s+(CONSTRAINT\s+)?TRIGGER\s+(\w+)(?:(?!;).)*?\bON\s+(\w+)(?:(?!;).)*?"
                      r"EXECUTE\s+(?:FUNCTION|PROCEDURE)\s+(\w+)", re.S | re.I)
_ROLE_FLAGS = ("rolsuper", "rolcreaterole", "rolcreatedb", "rolbypassrls", "rolreplication")
# Privileges the restricted runtime role must not hold: probed with has_table_privilege on the running database.
# Restricted grants come first; the immutability triggers (expected_triggers) are a second, independent layer.
FORBIDDEN_PRIVILEGES = (
    ("journal_transactions", "DELETE"), ("journal_transactions", "TRUNCATE"), ("journal_lines", "UPDATE"),
    ("journal_lines", "DELETE"), ("journal_lines", "TRUNCATE"), ("allocations", "UPDATE"), ("allocations", "DELETE"),
    ("invoices", "DELETE"), ("payments", "DELETE"), ("payments", "TRUNCATE"), ("flyway_schema_history", "INSERT"),
    ("flyway_schema_history", "UPDATE"), ("flyway_schema_history", "DELETE"), ("invoices", "TRIGGER"),
    ("payments", "TRIGGER"),
    ("outbox", "DELETE"), ("outbox", "TRUNCATE"), ("outbox", "TRIGGER"),
    ("consumer_processed_events", "UPDATE"), ("consumer_processed_events", "DELETE"),
    ("consumer_processed_events", "TRUNCATE"), ("consumer_quarantine", "UPDATE"),
    ("consumer_quarantine", "DELETE"), ("consumer_quarantine", "TRUNCATE"),
    # V9 (Stage 2E.0): failure evidence and parking are append-only.
    ("consumer_failed_records", "UPDATE"), ("consumer_failed_records", "DELETE"),
    ("consumer_failed_records", "TRUNCATE"), ("consumer_failed_records", "TRIGGER"),
    ("consumer_retry_attempts", "UPDATE"), ("consumer_retry_attempts", "DELETE"),
    ("consumer_retry_attempts", "TRUNCATE"), ("consumer_retry_attempts", "TRIGGER"),
    ("consumer_parked_notifications", "UPDATE"), ("consumer_parked_notifications", "DELETE"),
    ("consumer_parked_notifications", "TRUNCATE"), ("consumer_parked_notifications", "TRIGGER"),
    # V10 (Stage 2E.1): recovery state is updatable by column only (never the table-level UPDATE, which would include
    # its identity), never deletable; its history is append-only.
    ("consumer_recovery_state", "UPDATE"), ("consumer_recovery_state", "DELETE"),
    ("consumer_recovery_state", "TRUNCATE"), ("consumer_recovery_state", "TRIGGER"),
    ("consumer_recovery_state", "REFERENCES"),
    ("consumer_recovery_events", "UPDATE"), ("consumer_recovery_events", "DELETE"),
    ("consumer_recovery_events", "TRUNCATE"), ("consumer_recovery_events", "TRIGGER"),
    ("consumer_recovery_events", "REFERENCES"),
)
_IDENTIFIER = re.compile(r"^[a-z_]+$")
_PRIVILEGES = ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER")


def forbidden_privileges_sql(pairs=FORBIDDEN_PRIVILEGES):
    """The probe as SQL: every forbidden (table, privilege) the runtime role holds, as 'table:PRIVILEGE'. Built only
    from the fixed list above (checked identifiers and privilege names, never input)."""
    for t, p in pairs:
        if not _IDENTIFIER.match(t) or p not in _PRIVILEGES:
            raise ValueError("invalid forbidden privilege %r" % ((t, p),))
    values = ", ".join("('%s','%s')" % (t, p) for t, p in pairs)
    return ("(SELECT coalesce(json_agg(t || ':' || p), '[]'::json) FROM (VALUES %s) AS x(t, p) "
            "WHERE has_table_privilege('ledgerflow_runtime', 'public.' || t, p))" % values)


def expected_triggers(migrations=MIGRATIONS):
    """The integrity triggers the migrations define, as {(table, name): (function, is_constraint)}, read from the
    committed V*.sql files (no hard-coded list to drift). A DROP TRIGGER in a later migration removes one."""
    found = {}
    for path in sorted(Path(migrations).glob("V*__*.sql"), key=lambda p: int(p.name[1:].split("__")[0])):
        text = re.sub(r"--[^\n]*", "", path.read_text(encoding="utf-8"))
        for m in _TRIGGER.finditer(text):
            found[(m.group(3).lower(), m.group(2).lower())] = (m.group(4).lower(), bool(m.group(1)))
        for m in re.finditer(r"DROP\s+TRIGGER\s+(?:IF\s+EXISTS\s+)?(\w+)\s+ON\s+(\w+)", text, re.I):
            found.pop((m.group(2).lower(), m.group(1).lower()), None)
    return found


def expected_migrations(migrations=MIGRATIONS):
    """How many versioned migrations the committed V*.sql files define (no hard-coded count to drift)."""
    return len(list(Path(migrations).glob("V*__*.sql")))


def database_settings(db):
    """Durability and integrity facts read from the running benchmark database. A benchmark must refuse to run
    if any durability or integrity guard is off. Read three ways: the server, the catalogue, and a real login as the
    restricted runtime role (which is what the application's connections are)."""
    d = db.psql_json("""SELECT json_build_object(
        'version', version(),
        'fsync', current_setting('fsync'), 'synchronous_commit', current_setting('synchronous_commit'),
        'full_page_writes', current_setting('full_page_writes'), 'data_checksums', current_setting('data_checksums'),
        'wal_sync_method', current_setting('wal_sync_method'), 'shared_buffers', current_setting('shared_buffers'),
        'max_connections', current_setting('max_connections'), 'max_wal_size', current_setting('max_wal_size'),
        'checkpoint_timeout', current_setting('checkpoint_timeout'),
        'applied_migrations', (SELECT count(*) FROM flyway_schema_history WHERE success),
        'failed_migrations', (SELECT count(*) FROM flyway_schema_history WHERE NOT success),
        'overrides', (SELECT coalesce(json_agg(json_build_object('role', r.rolname, 'database', d.datname, 'config', s.setconfig)), '[]'::json)
                        FROM pg_db_role_setting s LEFT JOIN pg_roles r ON r.oid = s.setrole LEFT JOIN pg_database d ON d.oid = s.setdatabase),
        'auto_conf_overrides', (SELECT coalesce(json_agg(name || '=' || setting), '[]'::json) FROM pg_settings
                                  WHERE sourcefile LIKE '%postgresql.auto.conf'),
        'triggers', (SELECT coalesce(json_agg(json_build_object('table', c.relname, 'name', t.tgname, 'function', p.proname,
                          'enabled', t.tgenabled, 'constraint', t.tgconstraint <> 0)), '[]'::json)
                       FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
                       JOIN pg_proc p ON p.oid = t.tgfoid WHERE NOT t.tgisinternal AND n.nspname = 'public'),
        'roles', (SELECT json_object_agg(rolname, json_build_object('rolsuper', rolsuper, 'rolcreaterole', rolcreaterole,
                         'rolcreatedb', rolcreatedb, 'rolbypassrls', rolbypassrls, 'rolreplication', rolreplication, 'rolcanlogin', rolcanlogin))
                    FROM pg_roles WHERE rolname IN ('ledgerflow_runtime', 'ledgerflow_migrator')),
        'runtime_owned_relations', (SELECT count(*) FROM pg_class c JOIN pg_roles r ON r.oid = c.relowner
                                      WHERE r.rolname = 'ledgerflow_runtime' AND c.relnamespace = 'public'::regnamespace),
        'runtime_memberships', (SELECT coalesce(json_agg(g.rolname), '[]'::json) FROM pg_auth_members a
                                  JOIN pg_roles g ON g.oid = a.roleid JOIN pg_roles m ON m.oid = a.member WHERE m.rolname = 'ledgerflow_runtime'),
        'runtime_forbidden_privileges', """ + forbidden_privileges_sql() + """
    )""")
    d["application_session"] = json.loads(db.psql_as("ledgerflow_runtime", db.runtime_password, """SELECT json_build_object(
        'current_user', current_user, 'is_superuser', current_setting('is_superuser'),
        'fsync', current_setting('fsync'), 'synchronous_commit', current_setting('synchronous_commit'),
        'full_page_writes', current_setting('full_page_writes'),
        'session_replication_role', current_setting('session_replication_role'),
        'default_transaction_read_only', current_setting('default_transaction_read_only'),
        'can_disable_triggers_on_payments', has_table_privilege('payments', 'TRIGGER'))"""))
    return d


def require_guards(settings, expected=None):
    """Raise if durability or integrity is weakened. Never relaxed for a benchmark. Every problem is reported."""
    expected = expected_triggers() if expected is None else expected
    problems = []
    for k in DURABILITY:
        if settings.get(k) != "on":
            problems.append("server %s is %r" % (k, settings.get(k)))
    if settings.get("data_checksums") != "on":
        problems.append("data_checksums is %r" % settings.get("data_checksums"))
    migrations = expected_migrations()
    if settings.get("failed_migrations") != 0 or settings.get("applied_migrations") != migrations:
        problems.append("migrations: %s applied, %s failed (expected %d and 0)" % (settings.get("applied_migrations"),
                                                                                     settings.get("failed_migrations"),
                                                                                     migrations))
    for o in settings.get("overrides") or []:
        for c in o.get("config") or []:
            if c.split("=", 1)[0].strip().lower() in DURABILITY + ("session_replication_role", "default_transaction_read_only"):
                problems.append("role/database override %s for role=%s database=%s" % (c, o.get("role"), o.get("database")))
    for c in settings.get("auto_conf_overrides") or []:
        if c.split("=", 1)[0] in DURABILITY:
            problems.append("postgresql.auto.conf overrides %s" % c)
    # Triggers: exactly the migrations' set, same function, all enabled (origin 'O'; 'D' disabled, 'R' replica-only, 'A' always).
    actual = {(t["table"], t["name"]): t for t in settings.get("triggers") or []}
    for key, (fn, is_constraint) in sorted(expected.items()):
        t = actual.get(key)
        if t is None:
            problems.append("trigger %s on %s is missing" % (key[1], key[0]))
            continue
        if t["enabled"] != "O":
            problems.append("trigger %s on %s is not enabled (state %r)" % (key[1], key[0], t["enabled"]))
        if t["function"] != fn:
            problems.append("trigger %s on %s runs %s, expected %s" % (key[1], key[0], t["function"], fn))
        if bool(t["constraint"]) != is_constraint:
            problems.append("trigger %s on %s changed constraint-trigger kind" % (key[1], key[0]))
    for key in sorted(set(actual) - set(expected)):
        problems.append("unexpected trigger %s on %s" % (key[1], key[0]))
    if len(expected) < 28:
        problems.append("only %d triggers found in the migrations; the guard cannot be trusted" % len(expected))
    # Roles.
    roles = settings.get("roles") or {}
    rt, mg = roles.get("ledgerflow_runtime"), roles.get("ledgerflow_migrator")
    if not rt or not mg:
        problems.append("runtime or migrator role is missing")
    else:
        for flag in _ROLE_FLAGS:
            if rt.get(flag):
                problems.append("runtime role has %s" % flag)
            if mg.get(flag):
                problems.append("migrator role has %s" % flag)
    if settings.get("runtime_owned_relations") != 0:
        problems.append("runtime role owns %s relations (it could alter or disable triggers on them)" % settings.get("runtime_owned_relations"))
    if settings.get("runtime_memberships"):
        problems.append("runtime role is a member of %s" % settings.get("runtime_memberships"))
    if settings.get("runtime_forbidden_privileges"):
        problems.append("runtime role holds forbidden privileges: %s" % settings.get("runtime_forbidden_privileges"))
    # The application's own kind of connection: a real login as the runtime role.
    app = settings.get("application_session") or {}
    if app.get("current_user") != "ledgerflow_runtime":
        problems.append("application session ran as %r" % app.get("current_user"))
    for k in DURABILITY:
        if app.get(k) != "on":
            problems.append("application session %s is %r" % (k, app.get(k)))
    if app.get("is_superuser") != "off":
        problems.append("application session is a superuser")
    if app.get("session_replication_role") != "origin":
        problems.append("application session_replication_role is %r (triggers would not fire)" % app.get("session_replication_role"))
    if app.get("default_transaction_read_only") != "off":
        problems.append("application session is read-only by default")
    if app.get("can_disable_triggers_on_payments") is not False:
        problems.append("application session can disable triggers on payments")
    if problems:
        raise CommandError("benchmark refused: " + "; ".join(problems))


# ---- host conditions (Stage 2H.0, ADR-0023) ----------------------------------------------------------------------
_LOW_POWER = re.compile(r"lowpowermode\s+(\d)")
_ASSERTION = re.compile(r"^\s*(PreventUserIdleSystemSleep|PreventSystemSleep)\s+(\d+)\s*$", re.M)
# The type column is padded with spaces and ends with a TAB, so "Wake Requests" (a scheduled future wake),
# "WakeDetails" and "WakeTime" are not mistaken for a Wake.
SLEEP_EVENT_TYPES = ("Sleep", "Wake", "DarkWake")
_PMSET_LOG = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d [+-]\d{4}) (Sleep|Wake|DarkWake) *\t(.*)$", re.M)


def host_conditions(runner=None):
    """Power source, Low Power Mode, active sleep-prevention assertions (caffeinate), thermal notes and load. Read,
    never changed. Unknown values are None, never guessed."""
    t = (lambda a: _try(a)) if runner is None else runner
    if platform.system() != "Darwin":
        return {"platform": platform.system(), "load_avg_1m": round(os.getloadavg()[0], 2), "known": False}
    batt, cfg, assertions, therm = (t(["pmset", "-g", "batt"]), t(["pmset", "-g"]), t(["pmset", "-g", "assertions"]),
                                    t(["pmset", "-g", "therm"]))
    lpm = _LOW_POWER.search(cfg or "")
    held = {m.group(1): int(m.group(2)) for m in _ASSERTION.finditer(assertions or "")}
    return {"known": True, "ac_power": None if batt is None else "AC Power" in batt,
            "battery": (batt or "").strip().splitlines()[-1].strip() if batt else None,
            "low_power_mode": None if not lpm else int(lpm.group(1)),
            "sleep_prevention": held, "sleep_prevented": bool(held) and any(v > 0 for v in held.values()),
            "thermal": (therm or "").strip()[:300] or None, "load_avg_1m": round(os.getloadavg()[0], 2)}


def host_condition_problems(h):
    """Why a host is not in the official benchmark condition (AC, Low Power Mode off, sleep prevented)."""
    if not h.get("known"):
        return ["host conditions cannot be read on this platform"]
    problems = []
    if h.get("ac_power") is not True:
        problems.append("not on AC power")
    if h.get("low_power_mode") != 0:
        problems.append("Low Power Mode is not off (lowpowermode %s)" % h.get("low_power_mode"))
    if not h.get("sleep_prevented"):
        problems.append("no sleep-prevention assertion is held (run under caffeinate -i -s)")
    return problems


def sleep_events(start_epoch, end_epoch, text=None):
    """Sleep/Wake/DarkWake entries of the power log between two host epochs (a host sleep invalidates a trial, as in
    1H.1 section 4.3). Returns None if the log cannot be read."""
    from datetime import datetime
    if text is None:
        if platform.system() != "Darwin":
            return None
        try:
            text = run(["pmset", "-g", "log"], timeout=90)
        except CommandError:
            return None
    out = []
    for m in _PMSET_LOG.finditer(text):
        try:
            ts = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S %z").timestamp()
        except ValueError:
            continue
        if start_epoch - 1 <= ts <= end_epoch + 1:
            out.append({"epoch": ts, "type": m.group(2), "detail": m.group(3).strip()[:160]})
    return out
