"""LedgerFlow console browser tests (Stage 3C, ADR-0026). Python standard library only.

Starts an ISOLATED, DISPOSABLE stack (its own compose project `ledgerflow-st-ui-...`, its own volumes, a random free
loopback port), seeds a synthetic workload through the real API, runs the Playwright suite in frontend/e2e against the
gateway (which serves both the console and the API), and removes everything it created. It reuses stacktest.Stack, so
it has the same isolation: an explicit env file, a scrubbed environment, verified cleanup, and a read-only check that
the development database container was not touched.

    python3 -I deploy/test/uitest.py [sync|distributed|all] [--keep] [--no-e2e] [--grep TEXT] [--screens]

Images must exist (`docker compose -f deploy/compose.yaml build`); this script does not build, so it tests the same
images the stack tests do. The Chromium for Playwright lives in frontend/.playwright-browsers (git-ignored):
`cd frontend && PLAYWRIGHT_BROWSERS_PATH=.playwright-browsers npx playwright install chromium`.

--screens also writes screenshots to docs/ui-screenshots/<mode>/ (desktop and mobile widths).
--no-e2e only starts and seeds the stack (implies --keep) so a developer can open it; remove it afterwards with
`docker compose -p <project> down -v` (the project name is printed).
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import stacktest as st  # noqa: E402
import ui_seed  # noqa: E402

ROOT = st.ROOT
FRONTEND = ROOT / "frontend"
BROWSERS = FRONTEND / ".playwright-browsers"
SCREENS = ROOT / "docs" / "ui-screenshots"
REPORT = {"scenarios": {}}


def start(mode, keep):
    files = [st.BASE] if mode == "sync" else [st.BASE, st.DISTRIBUTED]
    extra = {"LEDGERFLOW_DEMO_TENANTS": ui_seed.TENANTS}
    stack = st.Stack("ui" + mode[:2], files, extra)
    st.evidence("ui-" + mode, "project", {"name": stack.project, "http_port": stack.port})
    return stack


def seed_stack(stack, mode):
    sc = "ui-" + mode
    t0 = time.monotonic()
    seeder = ui_seed.seed(stack)
    st.evidence(sc, "seed_requests", seeder.n)
    if mode == "distributed":
        st.await_drained(stack, sc, "seed")
    st.evidence(sc, "seed_seconds", round(time.monotonic() - t0, 1))
    manifest = ui_seed.manifest(stack)
    st.evidence(sc, "oracle_demo_a", manifest["tenants"]["demo-a"]["oracle"])
    return manifest


def run_playwright(stack, mode, manifest, grep, screens):
    out = Path(tempfile.mkdtemp(prefix="ledgerflow-ui-e2e-"))
    manifest_path = out / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2))
    compose_cmd = ["docker", "compose", "-p", stack.project, "--env-file", str(stack.env_file)]
    for f in stack.files:
        compose_cmd += ["-f", str(f)]
    env = dict(os.environ)
    for k in [k for k in env if k.startswith(("LEDGERFLOW_", "COMPOSE_"))]:
        del env[k]
    env.update({
        "LEDGERFLOW_E2E_BASE_URL": "http://127.0.0.1:%d" % stack.port,
        "LEDGERFLOW_E2E_MODE": mode,
        "LEDGERFLOW_E2E_MANIFEST": str(manifest_path),
        "LEDGERFLOW_E2E_COMPOSE": json.dumps(compose_cmd),
        "LEDGERFLOW_E2E_COMPOSE_ENV": json.dumps(stack.env),
        "LEDGERFLOW_E2E_OUT": str(out),
        "PLAYWRIGHT_BROWSERS_PATH": str(BROWSERS),
    })
    if screens:
        env["LEDGERFLOW_E2E_SHOTS"] = str(SCREENS / mode)
    cmd = ["npx", "playwright", "test", "--reporter=list,json"]
    if grep:
        cmd += ["--grep", grep]
    env["PLAYWRIGHT_JSON_OUTPUT_NAME"] = str(out / "playwright.json")
    p = subprocess.run(cmd, cwd=FRONTEND, env=env)
    try:
        kept = HERE / "out" / ("playwright-%s.json" % mode)
        kept.parent.mkdir(parents=True, exist_ok=True)
        kept.write_text((out / "playwright.json").read_text())
        report = json.loads((out / "playwright.json").read_text())
        stats = report.get("stats", {})
        st.evidence("ui-" + mode, "playwright", {k: stats.get(k) for k in ("expected", "unexpected", "flaky", "skipped")})
    except (OSError, ValueError):
        st.evidence("ui-" + mode, "playwright", "no JSON report")
    return p.returncode


def scenario(mode, keep, no_e2e, grep, screens):
    stack = start(mode, keep)
    failed = True
    try:
        st.evidence("ui-" + mode, "clean_start_seconds", st.timed_up(stack))
        manifest = seed_stack(stack, mode)
        if no_e2e:
            session = HERE / "out" / "dev-session.json"
            session.parent.mkdir(parents=True, exist_ok=True)
            manifest_path = HERE / "out" / "dev-manifest.json"
            manifest_path.write_text(json.dumps(manifest, indent=2))
            compose_cmd = ["docker", "compose", "-p", stack.project, "--env-file", str(stack.env_file)]
            for f in stack.files:
                compose_cmd += ["-f", str(f)]
            session.write_text(json.dumps({"base_url": "http://127.0.0.1:%d" % stack.port, "mode": mode,
                                           "manifest": str(manifest_path), "compose": compose_cmd,
                                           "compose_env": stack.env}, indent=2))
            print("\nstack left running: http://127.0.0.1:%d   (project %s)" % (stack.port, stack.project))
            print("remove it: docker compose -p %s down -v" % stack.project)
            failed = False
            return 0
        rc = run_playwright(stack, mode, manifest, grep, screens)
        st.check(rc == 0, "Playwright suite passed against the %s stack" % mode, rc)
        failed = False
        return rc
    finally:
        st.finish(stack, keep or no_e2e, failed)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", nargs="?", default="all", choices=("sync", "distributed", "all"))
    ap.add_argument("--keep", action="store_true")
    ap.add_argument("--no-e2e", action="store_true")
    ap.add_argument("--grep")
    ap.add_argument("--screens", action="store_true")
    ap.add_argument("--out", default=str(HERE / "out" / ("uitest-%d.json" % int(time.time()))))
    a = ap.parse_args()
    if not (BROWSERS.exists() or a.no_e2e):
        print("Playwright Chromium is not installed (see this file's docstring).", file=sys.stderr)
        sys.exit(2)
    REPORT["started"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    REPORT["live_database_before"] = st.live_database_fingerprint()
    before = st.all_test_resources()
    if any(before.values()):
        print("refusing to start: leftover test resources from an earlier run: %s" % before, flush=True)
        sys.exit(2)
    failed = []
    for mode in ("sync", "distributed"):
        if a.mode in (mode, "all"):
            print("== console browser tests: %s" % mode, flush=True)
            try:
                scenario(mode, a.keep, a.no_e2e, a.grep, a.screens)
                REPORT["scenarios"][mode] = "PASS"
            except Exception as e:  # report and go on to the next mode
                REPORT["scenarios"][mode] = "FAIL: %s" % e
                print("  FAIL %s" % e, flush=True)
                failed.append(mode)
    REPORT["live_database_after"] = st.live_database_fingerprint()
    REPORT["live_database_untouched"] = REPORT["live_database_before"] == REPORT["live_database_after"]
    REPORT["leftover_test_resources"] = {} if (a.keep or a.no_e2e) else st.all_test_resources()
    leftover = any(REPORT["leftover_test_resources"].values())
    REPORT["evidence"] = st.REPORT["scenarios"]
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(REPORT, indent=2, sort_keys=True, default=str))
    print("[3C evidence] live_database_untouched = %s" % REPORT["live_database_untouched"])
    print("[3C evidence] leftover_test_resources = %s" % REPORT["leftover_test_resources"])
    print("[3C evidence] failed = %s" % failed)
    print("report: %s" % a.out)
    sys.exit(1 if failed or leftover or not REPORT["live_database_untouched"] else 0)


if __name__ == "__main__":
    main()
