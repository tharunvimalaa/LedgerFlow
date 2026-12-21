"""A fresh, explicitly disposable PostgreSQL container for one benchmark run.

Safety rules (CLAUDE.md): the container and volume carry the name prefix `ledgerflow-bench-` AND a label naming this run;
cleanup refuses to touch anything that does not have both, so it can never remove `ledgerflow-postgres`, the
live volume `ledgerflow-pgdata`, or any unrelated container. The port is bound to 127.0.0.1 only. Durability and
integrity settings are the PostgreSQL defaults, exactly as in infra/compose.yaml (fsync and synchronous_commit on,
data checksums on); the roles are created by the production bootstrap script and Flyway runs as the migrator role
when the API starts, so triggers and the restricted runtime role are exactly those of production.
"""

import json
import secrets
import socket
import time

from . import ROOT
from .isolation import COMPONENT_LABEL, LABEL, LIVE_NAMES, PREFIX, IsolationError, require_bench_name, require_bench_port
from .shell import CommandError, run


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def postgres_image():
    """The image pinned in the root pom, the single source of truth also used by Compose and Testcontainers."""
    import re
    m = re.search(r"<ledgerflow\.postgres\.image>([^<]+)<", (ROOT / "pom.xml").read_text(encoding="utf-8"))
    if not m:
        raise CommandError("ledgerflow.postgres.image not found in pom.xml")
    return m.group(1)


class DisposableDatabase:
    def __init__(self, run_id, image=None, cpus="2", memory="1g", docker=run):
        self.run_id = run_id
        self.name = PREFIX + run_id
        self.volume = PREFIX + run_id
        self.image = image or postgres_image()
        self.cpus, self.memory = cpus, memory
        self.docker = docker
        self.port = None
        self.admin_password = secrets.token_hex(12)
        self.migrator_password = secrets.token_hex(12)
        self.runtime_password = secrets.token_hex(12)
        self.created = False
        self.keep_volume = False       # harness self-test only (--inject-fault leak-volume): skip the volume removal
        require_bench_name(self.name)

    # ---- lifecycle ----------------------------------------------------------------------------------
    def start(self, timeout=120):
        self.port = require_bench_port(free_port())
        bootstrap = ROOT / "persistence/src/main/resources/db/bootstrap/bootstrap.sql"
        refuse_existing(self.docker, self.name, self.volume)
        self.docker(["docker", "volume", "create", "--label", "%s=%s" % (LABEL, self.run_id),
                     "--label", "%s=postgres" % COMPONENT_LABEL, self.volume])
        self.created = True            # from here on cleanup must remove what exists
        self.docker(["docker", "run", "-d", "--name", self.name, "--label", "%s=%s" % (LABEL, self.run_id),
                     "--label", "%s=postgres" % COMPONENT_LABEL,
                     "--cpus", self.cpus, "--memory", self.memory,
                     "-e", "POSTGRES_DB=ledgerflow", "-e", "POSTGRES_USER=ledgerflow",
                     "-e", "POSTGRES_PASSWORD=" + self.admin_password, "-e", "POSTGRES_INITDB_ARGS=--data-checksums",
                     "-p", "127.0.0.1:%d:5432" % self.port,
                     "-v", "%s:/var/lib/postgresql" % self.volume,
                     "-v", "%s:/ledgerflow/bootstrap.sql:ro" % bootstrap, self.image])
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            # TCP, not the socket: the image's temporary init-time server listens on the socket only.
            if self.docker(["docker", "exec", self.name, "pg_isready", "-h", "127.0.0.1", "-U", "ledgerflow",
                            "-d", "ledgerflow"], check=False, timeout=15).strip().endswith("accepting connections"):
                break
            time.sleep(1)
        else:
            raise CommandError("database %s not ready after %ss" % (self.name, timeout))
        self.docker(["docker", "exec", self.name, "psql", "-X", "-q", "-v", "ON_ERROR_STOP=1",
                     "-v", "migrator_password=" + self.migrator_password, "-v", "runtime_password=" + self.runtime_password,
                     "-U", "ledgerflow", "-d", "ledgerflow", "-f", "/ledgerflow/bootstrap.sql"])

    def jdbc_url(self):
        return "jdbc:postgresql://127.0.0.1:%d/ledgerflow" % self.port

    def psql(self, sql, timeout=60):
        """Run SQL as the bootstrap administrator inside the container (monitoring and checks only)."""
        return self.docker(["docker", "exec", self.name, "psql", "-X", "-A", "-t", "-q", "-v", "ON_ERROR_STOP=1",
                            "-U", "ledgerflow", "-d", "ledgerflow", "-c", sql], timeout=timeout).strip()

    def psql_as(self, user, password, sql, timeout=60):
        """Run SQL over TCP as `user` (a normal login, as the application would connect)."""
        return self.docker(["docker", "exec", "-e", "PGPASSWORD=" + password, self.name, "psql", "-X", "-A", "-t", "-q",
                            "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", user, "-d", "ledgerflow", "-c", sql],
                           timeout=timeout).strip()

    def psql_json(self, sql, timeout=60):
        out = self.psql(sql, timeout)
        return json.loads(out) if out else None

    def owned(self):
        """True only for a container that is ours: prefix, exact name and the run label."""
        return owned(self.docker, self.name, self.run_id)

    def destroy(self):
        """Remove this run's container and volume, and verify they are gone. Returns a report."""
        return destroy(self.docker, self.name, self.volume, self.run_id, self.created, keep_volume=self.keep_volume)


def owned(docker, name, run_id):
    """True only for a container that is ours: the prefix, the exact name and this run's label."""
    require_bench_name(name)
    try:
        lab = docker(["docker", "inspect", "-f", '{{index .Config.Labels "%s"}}' % LABEL, name], check=False).strip()
    except CommandError:
        return False
    return lab == run_id


def volume_owned(docker, volume, run_id):
    require_bench_name(volume)
    try:
        lab = docker(["docker", "volume", "inspect", "-f", '{{index .Labels "%s"}}' % LABEL, volume], check=False).strip()
    except CommandError:
        return False
    return lab == run_id


def refuse_existing(docker, name, volume):
    """Fail closed: a trial's names are new; an existing container or volume of that name is never reused."""
    left = docker(["docker", "ps", "-a", "--filter", "name=^%s$" % name, "--format", "{{.Names}}"], check=True).strip()
    vol = docker(["docker", "volume", "ls", "--filter", "name=^%s$" % volume, "--format", "{{.Name}}"], check=True).strip()
    if left or vol:
        raise IsolationError("refusing to reuse existing %s %s" % ("container" if left else "volume", name if left else volume))


def destroy(docker, name, volume, run_id, created, keep_volume=False):
    """Remove one component's container and volume if (and only if) they carry this run's label, then verify both are
    gone. A resource that exists but is not ours is left alone and reported (`verified_gone` false)."""
    require_bench_name(name)
    require_bench_name(volume)
    report = {"container": name, "volume": volume, "removed_container": False, "removed_volume": False}
    if not created:
        return dict(report, verified_gone=True)
    if owned(docker, name, run_id):
        docker(["docker", "rm", "-f", name], check=False)
        report["removed_container"] = True
    if keep_volume:
        report["volume_removal_skipped"] = "harness self-test: --inject-fault leak-volume"
    elif volume_owned(docker, volume, run_id):
        docker(["docker", "volume", "rm", "-f", volume], check=False)
        report["removed_volume"] = True
    left = docker(["docker", "ps", "-a", "--filter", "name=^%s$" % name, "--format", "{{.Names}}"], check=False).strip()
    vol = docker(["docker", "volume", "ls", "--filter", "name=^%s$" % volume, "--format", "{{.Name}}"], check=False).strip()
    report["verified_gone"] = not left and not vol
    if left:
        report["container_still_present"] = left
    if vol:
        report["volume_still_present"] = vol
    return report


def list_benchmark_resources(docker=run):
    """Containers and volumes created by any benchmark run (label AND prefix)."""
    c = docker(["docker", "ps", "-a", "--filter", "label=" + LABEL, "--format", "{{.Names}}"], check=False).split()
    v = docker(["docker", "volume", "ls", "--filter", "label=" + LABEL, "--format", "{{.Name}}"], check=False).split()
    return [n for n in c if n.startswith(PREFIX)], [n for n in v if n.startswith(PREFIX)]


def remove_benchmark_resources(docker=run):
    """Remove every container and volume that has BOTH the benchmark label and the name prefix (Postgres and Kafka
    of any trial). A live name raises before anything is removed (fail closed, not an assert)."""
    containers, volumes = list_benchmark_resources(docker)
    for n in containers + volumes:
        require_bench_name(n)
    for n in containers:
        docker(["docker", "rm", "-f", n], check=False)
    for n in volumes:
        docker(["docker", "volume", "rm", "-f", n], check=False)
    return containers, volumes
