"""Final correctness checks of a benchmark: LedgerSim ground truth (dashboards) plus the Java audits."""

import json
import os
from pathlib import Path

from . import ROOT
from .apiprocess import java_home
from .shell import CommandError, run


def run_java_verifier(db, dataset, run_dir, timeout=900, processing="synchronous", group=None):
    """Runs api/src/test/.../BenchmarkVerification against the benchmark database: FinancialValidation.validateFinal
    per tenant, BusinessPostingAudit per tenant, the whole-database LedgerAudit and the raw row counts versus the
    truth. Must run only after the workload has drained (the caller guarantees it). For a distributed trial
    (`processing="asynchronous"`, with the trial's consumer group) it runs the order-independent validation and the
    notification-coverage checks instead (ADR-0023)."""
    out = Path(run_dir) / "java-verification.json"
    if out.exists():
        out.unlink()
    cmd = [str(ROOT / "mvnw"), "-B", "-ntp", "-pl", "api", "-am", "verify",
           "-Dtest=NoSuch", "-Dsurefire.failIfNoSpecifiedTests=false",
           "-Dit.test=BenchmarkVerification", "-Dfailsafe.failIfNoSpecifiedTests=false",
           "-Dledgerflow.bench.jdbc.url=" + db.jdbc_url(), "-Dledgerflow.bench.user=ledgerflow_runtime",
           "-Dledgerflow.bench.password=" + db.runtime_password, "-Dledgerflow.bench.dataset=" + str(dataset),
           "-Dledgerflow.bench.out=" + str(out), "-Dledgerflow.bench.processing=" + processing]
    if processing == "asynchronous":
        if not group:
            raise CommandError("asynchronous verification needs the trial's consumer group")
        cmd.append("-Dledgerflow.bench.group=" + group)
    log = Path(run_dir) / "java-verification-maven.log"
    try:
        text = run(cmd, timeout=timeout, env=dict(os.environ, JAVA_HOME=java_home()), cwd=str(ROOT))
        log.write_text(text[-20000:], encoding="utf-8")
    except CommandError as e:
        log.write_text(str(e), encoding="utf-8")
        raise
    if not out.exists():
        raise CommandError("the Java verifier did not write its result (%s); see %s" % (out, log))
    return json.loads(out.read_text(encoding="utf-8"))
