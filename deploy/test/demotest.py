"""LedgerFlow demo tests (Stage 3E, ADR-0029). Python standard library only.

    python3 -I deploy/test/demotest.py [guards|lookalike|sync|distributed|all] [--keep] [--out FILE]

lookalike    foreign data with exactly the demo's counts (every amount one cent higher) is refused by `seed` and by
             `recovery-batch` before any write: counts alone do not identify the demo.
guards       an EMPTY default stack: the demo overlay is opt-in (nothing seeds itself), the seeder refuses a foreign project
             name and a tenant that already holds other data, and in every refusal nothing was sent.
sync         a fresh synchronous stack, seeded with the overlay: the demo data equals an independent SQL derivation (not
             LedgerSim's oracle, not the API's dashboard), the ledger is balanced and audited, replaying the whole dataset
             a second time (through the seeder and directly through the API) creates no new financial effect, tenants are
             isolated, exceptions can be listed and inspected.
distributed  a fresh distributed stack with the monitoring overlays: the same checks after asynchronous processing, then the
             controlled failure and recovery walkthrough, accounting for the recovery sweeper:
               A. reconciliation workers are stopped abruptly, the sweeper is left running -> the late payments are still
                  reconciled (by the sweeper, from PostgreSQL), after a measured delay;
               B. workers AND the sweeper are stopped -> the payments are accepted and the notifications published, but
                  nothing reconciles: a visible backlog (database, Kafka offset distance, dashboard) that does not move;
               restart -> the backlog drains, the end state equals the expectation, no effect was duplicated.

Isolation is the same as stacktest.py: its own `ledgerflow-st-*` compose projects, an explicit env file, verified cleanup,
and a check that the development database container was not touched. Evidence (timelines, metrics, selected log lines) is
written into the report. These are timelines built from stored timestamps and log lines; this project has no distributed
tracing and nothing here claims otherwise.
"""

import argparse
import json
import re
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "ledgersim"))
import monitortest as mt  # noqa: E402
import stacktest as st  # noqa: E402
from ledgersim.replay import Client  # noqa: E402

ROOT = st.ROOT
DEMO = ROOT / "deploy" / "compose.demo.yaml"
DATASET = ROOT / "deploy" / "demo" / "dataset"
TENANTS = ("demo-a", "demo-b")
check, evidence, Failure = st.check, st.evidence, st.Failure


def load(name):
    return json.loads((DATASET / name).read_text(encoding="utf-8"))


def events():
    return [json.loads(line) for line in (DATASET / "events.jsonl").read_text(encoding="utf-8").splitlines()]


def seeder(stack, *args, extra_env=(), expect_rc=0, label="demo-seed"):
    cmd = ["run", "--rm", "-T"]
    for e in extra_env:
        cmd += ["-e", e]
    p = stack.compose(*cmd, "demo-seed", "python", "-I", "/demo/demo.py", *args, check_exit=False)
    out = (p.stdout or "") + (p.stderr or "")
    check(p.returncode == expect_rc, "%s %s exited %d (expected %d)" % (label, " ".join(args), p.returncode, expect_rc),
          out[-1500:])
    return p.stdout or ""


# ---- an independent derivation straight from PostgreSQL --------------------------------------------------------------

SQL_STATE = """
SELECT json_build_object(
  'invoices', (SELECT count(*) FROM invoices WHERE tenant_id = '{t}'),
  'invoiced', (SELECT coalesce(sum(amount_minor::numeric), 0) FROM invoices WHERE tenant_id = '{t}'),
  'payments', (SELECT count(*) FROM payments WHERE tenant_id = '{t}'),
  'received', (SELECT coalesce(sum(amount_minor::numeric), 0) FROM payments WHERE tenant_id = '{t}'),
  'allocated', (SELECT coalesce(sum(amount_minor::numeric), 0) FROM allocations WHERE tenant_id = '{t}'),
  'allocations', (SELECT count(*) FROM allocations WHERE tenant_id = '{t}'),
  'status', (SELECT coalesce(json_object_agg(s, n), '{{}}'::json) FROM (
      SELECT CASE WHEN a.paid = 0 THEN 'OPEN' WHEN a.paid < i.amount_minor THEN 'PARTIALLY_PAID' ELSE 'PAID' END AS s,
             count(*) AS n
        FROM invoices i
        LEFT JOIN LATERAL (SELECT coalesce(sum(x.amount_minor), 0) AS paid FROM allocations x
                            WHERE x.tenant_id = i.tenant_id AND x.invoice_id = i.id) a ON true
       WHERE i.tenant_id = '{t}' GROUP BY 1) q),
  'state', (SELECT coalesce(json_object_agg(reconciliation_state, n), '{{}}'::json) FROM (
      SELECT reconciliation_state, count(*) AS n FROM payments WHERE tenant_id = '{t}' GROUP BY 1) q),
  'open_exceptions', (SELECT coalesce(json_object_agg(reason_code, n), '{{}}'::json) FROM (
      SELECT reason_code, count(*) AS n FROM reconciliation_exceptions
       WHERE tenant_id = '{t}' AND status = 'OPEN' GROUP BY 1) q),
  'ingest', (SELECT coalesce(json_object_agg(status, n), '{{}}'::json) FROM (
      SELECT status, count(*) AS n FROM payment_ingest WHERE tenant_id = '{t}' GROUP BY 1) q),
  'journals', (SELECT coalesce(json_object_agg(kind, n), '{{}}'::json) FROM (
      SELECT kind, count(*) AS n FROM journal_transactions WHERE tenant_id = '{t}' GROUP BY 1) q),
  'debits', (SELECT coalesce(json_object_agg(account_code, d), '{{}}'::json) FROM (
      SELECT account_code, sum(debit_minor::numeric) AS d FROM journal_lines WHERE tenant_id = '{t}' GROUP BY 1) q),
  'credits', (SELECT coalesce(json_object_agg(account_code, c), '{{}}'::json) FROM (
      SELECT account_code, sum(credit_minor::numeric) AS c FROM journal_lines WHERE tenant_id = '{t}' GROUP BY 1) q))
"""


def sql_state(stack, tenant):
    return stack.psql_json(SQL_STATE.replace("{t}", tenant).replace("{{", "{").replace("}}", "}"))


def num(v):
    return int(float(v)) if not isinstance(v, int) else v


def compare_sql_with_truth(stack, sc, label, dashboards, exact):
    """dashboards: tenant -> expected dashboard (truth.json shape). exact=False for asynchronous processing, where the
    order-dependent fields (which payment carries a residual, how many allocation rows) are compared by invariant."""
    for t in TENANTS:
        want, got = dashboards[t], sql_state(stack, t)
        tag = "%s/%s" % (label, t)
        check(got["invoices"] == want["invoices"]["count"] and num(got["invoiced"]) == int(want["invoices"]["amount_minor"]),
              "[%s] invoices: count and total equal the expectation (SQL: %d, %d)" % (tag, got["invoices"], num(got["invoiced"])))
        check(got["payments"] == want["payments"]["count"] and num(got["received"]) == int(want["payments"]["received_minor"]),
              "[%s] payments: count and total equal the expectation (SQL: %d, %d)" % (tag, got["payments"], num(got["received"])))
        check(num(got["allocated"]) == int(want["allocations"]["amount_minor"]),
              "[%s] allocated total %d equals the expectation" % (tag, num(got["allocated"])))
        check({k: v for k, v in got["status"].items() if v} == {k: v for k, v in want["invoices"]["by_status"].items() if v},
              "[%s] invoices by status derived from the allocation rows equal the expectation" % tag, got["status"])
        w_state = {k: v for k, v in want["payments"]["by_reconciliation_state"].items() if v}
        g_state = dict(got["state"])
        if exact:
            check(g_state == w_state, "[%s] payments by reconciliation state equal the expectation" % tag, (g_state, w_state))
            w_exc = {k: v for k, v in want["review_items"]["open_by_reason"].items() if v}
            check(got["open_exceptions"] == w_exc, "[%s] open exceptions by reason equal the expectation" % tag,
                  (got["open_exceptions"], w_exc))
            check(got["allocations"] == want["allocations"]["count"], "[%s] allocation rows equal the expectation" % tag)
        else:
            settled = lambda d: d.get("RECONCILED", 0) + d.get("NEEDS_REVIEW", 0)  # noqa: E731
            check(settled(g_state) == settled(w_state) and g_state.get("AWAITING_INVOICE", 0) == w_state.get("AWAITING_INVOICE", 0)
                  and g_state.get("PENDING_EVALUATION", 0) == 0, "[%s] payments settled, none pending (order-independent)" % tag,
                  (g_state, w_state))
            gx = {k: v for k, v in got["open_exceptions"].items() if k != "OVERPAYMENT"}
            wx = {k: v for k, v in want["review_items"]["open_by_reason"].items() if v and k != "OVERPAYMENT"}
            check(gx == wx, "[%s] open exceptions other than OVERPAYMENT equal the expectation" % tag, (gx, wx))
        # the ledger, from the lines themselves
        d, c = got["debits"], got["credits"]
        check(sum(map(num, d.values())) == sum(map(num, c.values())), "[%s] debits equal credits over all journal lines" % tag)
        check(num(c.get("REVENUE", 0)) == num(got["invoiced"]), "[%s] REVENUE credits equal the invoiced total" % tag)
        check(num(d.get("CASH", 0)) == num(got["received"]), "[%s] CASH debits equal the received total" % tag)
        check(num(d.get("ACCOUNTS_RECEIVABLE", 0)) - num(c.get("ACCOUNTS_RECEIVABLE", 0)) == num(got["invoiced"]) - num(got["allocated"]),
              "[%s] net accounts receivable equals invoiced minus allocated" % tag)
        check(num(c.get("UNAPPLIED_RECEIPTS", 0)) - num(d.get("UNAPPLIED_RECEIPTS", 0)) == num(got["received"]) - num(got["allocated"]),
              "[%s] net unapplied receipts equal received minus allocated" % tag)
        j = got["journals"]
        check(j.get("INVOICE_ISSUED", 0) == got["invoices"] and j.get("PAYMENT_RECEIVED", 0) == got["payments"]
              and j.get("ALLOCATION", 0) == got["allocations"] and j.get("COMPENSATION", 0) == 0,
              "[%s] one journal per financial effect: %s" % (tag, j))
        evidence(sc, "sql_%s_%s" % (label, t), got)


def effects(stack):
    """Every row count that a duplicate financial effect would change."""
    return stack.psql_json(
        "SELECT json_build_object('invoices',(SELECT count(*) FROM invoices),'payments',(SELECT count(*) FROM payments),"
        "'allocations',(SELECT count(*) FROM allocations),'journals',(SELECT count(*) FROM journal_transactions),"
        "'journal_lines',(SELECT count(*) FROM journal_lines),'ingest',(SELECT count(*) FROM payment_ingest),"
        "'exceptions',(SELECT count(*) FROM reconciliation_exceptions),'outbox',(SELECT count(*) FROM outbox),"
        "'cash',(SELECT coalesce(sum(debit_minor::numeric),0) FROM journal_lines WHERE account_code='CASH'))")


def resend_everything(stack, sc, label):
    """Posts every delivery of the dataset again, directly to the API: each answer must be a replay or the same
    rejection as the first time, and the effect counts must not move."""
    before = effects(stack)
    client = Client("127.0.0.1", stack.port)
    seen = {"replayed": 0, "rejected": 0, "other": []}
    try:
        for ev in events():
            path = "/v1/invoices" if ev["op"] == "invoice" else "/v1/payment-events"
            r = client.send("POST", path, ev["tenant"], json.dumps(ev["body"]).encode())
            doc = r.doc or {}
            if r.status == 409:
                seen["rejected"] += 1
            elif ev["op"] == "invoice" and r.status == 200:
                seen["replayed"] += 1
            elif (ev["op"] == "payment-event" and r.status == 202 and doc.get("ingestion", {}).get("replayed") is True
                  and doc["ingestion"].get("financial_effect") == "NONE"):
                seen["replayed"] += 1
            else:
                seen["other"].append({"seq": ev["seq"], "status": r.status, "doc": doc})
    finally:
        client.close()
    time.sleep(2)
    after = effects(stack)
    evidence(sc, "resend_" + label, {"deliveries": len(events()), "replayed": seen["replayed"], "rejected": seen["rejected"],
                                     "before": before, "after": after})
    check(not seen["other"], "[%s] every re-sent delivery was a replay or the same rejection (%d replayed, %d rejected)"
          % (label, seen["replayed"], seen["rejected"]), seen["other"][:3])
    check(before == after, "[%s] re-sending all %d deliveries created no row and no money anywhere" % (label, len(events())),
          {"before": before, "after": after})


def check_isolation(stack, sc, label):
    ev = events()
    invoices = {}
    for e in ev:
        if e["op"] == "invoice":
            invoices.setdefault((e["body"]["source"], e["body"]["external_ref"]), {})[e["tenant"]] = e["body"]["amount_minor"]
    shared = sorted(k for k, v in invoices.items() if len(v) == 2)
    check(len(shared) >= 5, "[%s] the two tenants use the same invoice references (%d)" % (label, len(shared)))
    cross = [e for e in ev if e["op"] == "payment-event" and e["tenant"] == "demo-b" and e["body"].get("invoice_ref")
             and "demo-b" not in invoices.get((e["body"].get("invoice_source"), e["body"]["invoice_ref"]), {"demo-b": 0})]
    check(len(cross) == 2, "[%s] two demo-b payments name an invoice that exists only in demo-a" % label)
    for e in cross:
        b = e["body"]
        row = stack.psql("SELECT reconciliation_state, unapplied_minor, amount_minor FROM payments WHERE tenant_id='demo-b' "
                         "AND source='%s' AND payment_ref='%s'" % (b["source"], b["payment_ref"]))
        state, unapplied, amount = row.split("|")
        check(state == "AWAITING_INVOICE" and unapplied == amount,
              "[%s] demo-b payment %s (exactly demo-a's invoice amount) is AWAITING_INVOICE and fully unapplied" % (label, b["payment_ref"]))
        hit = stack.scalar("SELECT count(*) FROM allocations a JOIN invoices i ON i.id = a.invoice_id "
                           "JOIN payments p ON p.id = a.payment_id WHERE i.tenant_id <> p.tenant_id OR i.tenant_id <> a.tenant_id")
        check(hit == 0, "[%s] no allocation joins an invoice and a payment of different tenants" % label)
        alien = stack.scalar("SELECT count(*) FROM allocations a JOIN payments p ON p.id = a.payment_id WHERE p.tenant_id='demo-b' "
                             "AND p.payment_ref='%s'" % b["payment_ref"])
        check(alien == 0, "[%s] that payment has no allocation to demo-a's invoice" % label)
    # the API
    s_a, a = stack.http("GET", "/v1/invoices?limit=200", None, "demo-a")
    s_b, b = stack.http("GET", "/v1/invoices?limit=200", None, "demo-b")
    ids_a, ids_b = {i["id"] for i in a["items"]}, {i["id"] for i in b["items"]}
    check(s_a == s_b == 200 and ids_a and ids_b and not ids_a & ids_b, "[%s] the two tenants' invoice lists share no id" % label)
    some = sorted(ids_a)[0]
    status, _ = stack.http("GET", "/v1/invoices/%s" % some, None, "demo-b")
    check(status == 404, "[%s] a demo-a invoice id read as demo-b is 404, not found" % label, status)
    status, _ = stack.http("GET", "/v1/invoices/%s/timeline" % some, None, "demo-b")
    check(status == 404, "[%s] its timeline read as demo-b is 404 too" % label, status)
    status, _ = stack.http("GET", "/v1/dashboard/summary", None, "no-such-tenant")
    check(status in (400, 404), "[%s] an unknown tenant is refused (%s)" % (label, status))


def check_exceptions(stack, sc, label, dashboards):
    for t in TENANTS:
        s, doc = stack.http("GET", "/v1/exceptions?limit=200", None, t)
        items = [i for i in doc["items"] if i["status"] == "OPEN"]
        by = {}
        for i in items:
            by[i["reason"]] = by.get(i["reason"], 0) + 1
        want = {k: v for k, v in dashboards[t]["review_items"]["open_by_reason"].items() if v}
        check(s == 200 and by == want, "[%s/%s] the exception queue equals the expected open reasons %s" % (label, t, want), by)
        # inspect one: the payment, its timeline and (when present) the reason's evidence
        sample = items[0]
        s, tl = stack.http("GET", "/v1/payments/%s/timeline" % sample["payment_id"], None, t)
        kinds = [e["kind"] for e in tl["entries"]]
        check(s == 200 and "PAYMENT_DELIVERY" in kinds, "[%s/%s] an exception's payment timeline opens (%s)" % (label, t, kinds))
        evidence(sc, "exception_sample_%s_%s" % (label, t), {"reason": sample["reason"], "evidence": sample["evidence"],
                                                              "timeline_kinds": kinds})


def check_resources_default_empty(stack, sc):
    for t in TENANTS:
        s, d = stack.http("GET", "/v1/dashboard/summary", None, t)
        check(s == 200 and d["invoices"]["count"] == 0 and d["payments"]["count"] == 0 and d["payment_events"]["stored"] == 0,
              "%s starts empty on the default stack (no demo data without asking)" % t)


# ---- scenarios -------------------------------------------------------------------------------------------------------

def scenario_guards(keep):
    sc = "guards"
    stack = st.Stack("demoguard", [st.BASE, DEMO])
    evidence(sc, "project", {"name": stack.project, "http_port": stack.port})
    failed = True
    try:
        evidence(sc, "clean_start_seconds", st.timed_up(stack))
        check("demo-seed" not in {c["Service"] for c in stack.ps()}, "`up` with the demo overlay did not start the seeder")
        check_resources_default_empty(stack, sc)
        # a foreign project name is refused before anything is sent
        seeder(stack, "seed", extra_env=["LEDGERFLOW_DEMO_PROJECT=ledgerflow-postgres"], expect_rc=2, label="foreign project")
        seeder(stack, "seed", extra_env=["LEDGERFLOW_DEMO_PROJECT=ledgerflow-demo-extra"], expect_rc=2, label="similar project")
        seeder(stack, "recovery-batch", extra_env=["LEDGERFLOW_DEMO_PROJECT=production"], expect_rc=2, label="recovery, foreign")
        check_resources_default_empty(stack, sc)
        # a non-loopback target is refused by LedgerSim's own guard
        seeder(stack, "seed", extra_env=["LEDGERFLOW_DEMO_BASE_URL=http://192.0.2.10:8080"], expect_rc=2, label="remote target")
        # the recovery batch needs the seeded state
        seeder(stack, "recovery-batch", expect_rc=2, label="recovery before seed")
        check_resources_default_empty(stack, sc)
        # foreign data in a demo tenant: refused, nothing sent, nothing deleted
        body = {"source": "billing", "external_ref": "INV-OTHER-1", "amount_minor": "1000", "currency": "USD",
                "issued_at": "2026-10-01T00:00:00Z"}
        status, _ = stack.http("POST", "/v1/invoices", body, "demo-a")
        check(status == 201, "a foreign invoice was created in demo-a", status)
        before = effects(stack)
        out = seeder(stack, "seed", expect_rc=2, label="seed over foreign data")
        check("not the demo dataset" in out and "nothing was sent" in out, "the refusal says why and that nothing was sent", out[-400:])
        check(effects(stack) == before, "the refusal changed nothing")
        seeder(stack, "status", label="status is read-only and works")
        check(effects(stack) == before, "status changed nothing")
        evidence(sc, "refusals", {"effects_unchanged": True})
        failed = False
    finally:
        st.finish(stack, keep, failed)


def seed_and_check(stack, sc, mode, dashboards, exact):
    out = seeder(stack, "seed")
    evidence(sc, "seed_output", out.strip().splitlines())
    check("demo data is in place and matches the expectation" in out, "the seeder reported success")
    check('"unexpected_failure": 0' in out and '"mismatch": 0' in out, "no delivery failed unexpectedly or mismatched")
    check_status = stack.http("GET", "/v1/processing/status", None, "demo-a")[1]
    check(check_status["configuration"]["processing_mode"] == mode.upper(), "the stack reports %s processing" % mode)
    compare_sql_with_truth(stack, sc, "seeded", dashboards, exact)
    st.run_audit(stack, sc, "seeded")
    check_isolation(stack, sc, "seeded")
    check_exceptions(stack, sc, "seeded", dashboards)
    return out


def scenario_sync(keep):
    sc = "sync"
    stack = st.Stack("demosync", [st.BASE, DEMO])
    evidence(sc, "project", {"name": stack.project, "http_port": stack.port})
    truth = load("truth.json")
    manifest = load("manifest.json")
    dashboards = {t: truth["tenants"][t]["dashboard"] for t in TENANTS}
    failed = True
    try:
        evidence(sc, "clean_start_seconds", st.timed_up(stack))
        check_resources_default_empty(stack, sc)
        t0 = time.monotonic()
        seed_and_check(stack, sc, "synchronous", dashboards, True)
        evidence(sc, "seed_command_seconds", round(time.monotonic() - t0, 1))
        once = effects(stack)
        evidence(sc, "effects_after_seed", once)
        fx = truth["tenants"]
        check(once["journals"] == sum(fx[t]["financial_effects"]["journals_total"] for t in TENANTS),
              "journal count equals the independently computed expectation (%d)" % once["journals"])
        check(once["allocations"] == sum(fx[t]["financial_effects"]["allocation_journals"] for t in TENANTS),
              "allocation count equals the expectation (%d)" % once["allocations"])
        # replay it all: through the seeder (a verified no-op) and directly through the API
        out = seeder(stack, "seed")
        check("nothing is sent" in out, "the second seed sent nothing", out[-400:])
        check(effects(stack) == once, "the second seed changed no row")
        resend_everything(stack, sc, "sync")
        seeder(stack, "verify")
        # the recovery batch is idempotent too
        seeder(stack, "recovery-batch")
        after_batch = effects(stack)
        seeder(stack, "recovery-batch")
        check(effects(stack) == after_batch, "delivering the recovery batch a second time created no effect")
        recovery = load("recovery.json")
        compare_sql_with_truth(stack, sc, "after_recovery_batch", recovery["expected_after"], True)
        st.run_audit(stack, sc, "after_recovery_batch")
        evidence(sc, "manifest_counts", manifest["counts"])
        st.check_guards(stack, sc)
        failed = False
    finally:
        st.finish(stack, keep, failed)


def scenario_lookalike(keep):
    """Foreign data whose counts equal the demo's: the demo dataset with every amount raised by one cent. Counts of invoices,
    payments and stored deliveries are identical, so a counts-only check would call it the demo. Both `seed` and
    `recovery-batch` must refuse it before writing anything."""
    sc = "lookalike"
    stack = st.Stack("demolook", [st.BASE, DEMO])
    evidence(sc, "project", {"name": stack.project, "http_port": stack.port})
    truth = load("truth.json")
    failed = True
    try:
        evidence(sc, "clean_start_seconds", st.timed_up(stack))
        client = Client("127.0.0.1", stack.port)
        try:
            for ev in events():
                body = dict(ev["body"])
                body["amount_minor"] = int(body["amount_minor"]) + 1
                path = "/v1/invoices" if ev["op"] == "invoice" else "/v1/payment-events"
                r = client.send("POST", path, ev["tenant"], json.dumps(body).encode())
                if r.status not in (200, 201, 202, 409):
                    raise Failure("lookalike delivery %d answered %s" % (ev["seq"], r.status))
        finally:
            client.close()
        check(True, "the %d lookalike deliveries were all answered by the API" % len(events()))
        for t in TENANTS:
            d = stack.http("GET", "/v1/dashboard/summary", None, t)[1]
            want = truth["tenants"][t]["dashboard"]
            got = (d["invoices"]["count"], d["payments"]["count"], d["payment_events"]["stored"])
            check(got == (want["invoices"]["count"], want["payments"]["count"], want["payment_events"]["stored"]),
                  "%s: the lookalike has exactly the demo's invoice, payment and delivery counts %s" % (t, got))
        before = effects(stack)
        out = seeder(stack, "seed", expect_rc=2, label="seed over a lookalike")
        check("not the demo dataset" in out and "nothing was sent" in out, "seed refused and said nothing was sent", out[-300:])
        out = seeder(stack, "recovery-batch", expect_rc=2, label="recovery-batch over a lookalike")
        check("seeded demo state" in out and "nothing was sent" in out, "recovery-batch refused before writing", out[-300:])
        seeder(stack, "verify", expect_rc=1, label="verify of a lookalike")
        check(effects(stack) == before, "no row or amount changed by any of the three")
        failed = False
    finally:
        st.finish(stack, keep, failed)


# ---- the failure walkthrough ------------------------------------------------------------------------------------------

def backlog(stack, tenant="demo-a"):
    return stack.http("GET", "/v1/processing/status", None, tenant)[1]


def batch_refs(recovery, tenant):
    return [e["body"]["payment_ref"] for e in recovery["events"] if e["tenant"] == tenant]


def timeline(stack, refs):
    """Stored timestamps for the given payments, from one database clock: accepted, notification published, processed by a
    worker (a consumer marker) and allocated."""
    quoted = ",".join("'%s'" % r for r in refs)
    rows = stack.psql(
        "SELECT p.tenant_id, p.payment_ref, p.reconciliation_state, "
        "to_char(p.created_at AT TIME ZONE 'UTC','HH24:MI:SS.MS'), "
        "coalesce(to_char(o.published_at AT TIME ZONE 'UTC','HH24:MI:SS.MS'),'-'), "
        "coalesce(to_char(cpe.processed_at AT TIME ZONE 'UTC','HH24:MI:SS.MS'),'-'), "
        "coalesce(to_char(al.created_at AT TIME ZONE 'UTC','HH24:MI:SS.MS'),'-') "
        "FROM payments p "
        "JOIN payment_ingest pi ON pi.tenant_id = p.tenant_id AND pi.payment_id = p.id "
        "LEFT JOIN outbox o ON o.tenant_id = pi.tenant_id AND o.payment_ingest_id = pi.id "
        "LEFT JOIN consumer_processed_events cpe ON cpe.event_id = o.event_id "
        "LEFT JOIN allocations al ON al.payment_id = p.id AND al.tenant_id = p.tenant_id "
        "WHERE p.payment_ref IN (%s) ORDER BY p.tenant_id, p.payment_ref" % quoted)
    keys = ("tenant", "payment_ref", "state", "accepted_at", "notification_published_at", "processed_by_worker_at",
            "allocated_at")
    return [dict(zip(keys, r.split("|"))) for r in rows.splitlines()]


def correlated_logs(stack, since):
    """Selected, unedited log lines of the pipeline's services since `since` (container clock, UTC). These are log lines,
    ordered by their own timestamps: they are not a trace and carry no correlation id."""
    wanted = {"recovery-sweeper": r"sweep pass=|started:|stopped:", "reconciliation-worker": r"assigned \[|started:|stopped|revoked",
              "outbox-relay": r"started|stopped"}
    out = {}
    for service, pattern in wanted.items():
        lines = []
        for name in stack.containers(service):
            p = st.run(["docker", "logs", "--since", since, name], check_exit=False)
            lines += [re.sub(r"Config\[.*", "Config[...]", l)[:240] for l in ((p.stdout or "") + (p.stderr or "")).splitlines()
                      if re.search(pattern, l)]
        out[service] = sorted(lines)[:14]
    return out


def scenario_distributed(keep):
    sc = "distributed"
    files = [st.BASE, st.DISTRIBUTED, mt.MONITORING, mt.MONITORING_D, DEMO]
    stack, grafana = mt.mon_stack("demodist", files, replicas=2)
    evidence(sc, "project", {"name": stack.project, "http_port": stack.port, "grafana_port": grafana.port})
    truth = load("truth.json")
    recovery = load("recovery.json")
    dashboards = {t: truth["tenants"][t]["dashboard"] for t in TENANTS}
    failed = True
    try:
        evidence(sc, "clean_start_seconds", st.timed_up(stack))
        check_resources_default_empty(stack, sc)
        mt.await_targets(grafana, {"prometheus": 1, "api": 1, "outbox-relay": 1, "reconciliation-worker": 2,
                                   "recovery-sweeper": 1, "recovery-worker": 1, "kafka-lag-monitor": 1})
        st.await_members(stack, 2)
        t0 = time.monotonic()
        seed_and_check(stack, sc, "asynchronous", dashboards, False)
        evidence(sc, "seed_command_seconds", round(time.monotonic() - t0, 1))
        st.await_drained(stack, sc, "seeded")
        once = effects(stack)
        evidence(sc, "effects_after_seed", once)
        check(once["journals"] > 0 and once["outbox"] > 0, "the distributed seed produced journals and notifications")
        out = seeder(stack, "seed")
        check("nothing is sent" in out, "the second seed sent nothing", out[-400:])
        resend_everything(stack, sc, "distributed")
        st.await_drained(stack, sc, "after_resend")
        time.sleep(20)
        check(effects(stack) == once, "after re-sending everything and letting the pipeline run, no effect changed")
        dup = stack.scalar("SELECT count(*) FROM (SELECT consumer_group, event_id FROM consumer_processed_events "
                           "GROUP BY 1, 2 HAVING count(*) > 1) x")
        check(dup == 0, "at most one processed marker per (consumer group, event)", dup)
        check(grafana.value("sum(ledgerflow_outbox_pending_rows)") == 0.0
              and grafana.value("sum(ledgerflow_kafka_consumer_offset_distance)") == 0.0,
              "Prometheus: outbox pending and Kafka offset distance read 0 when drained")

        # ---- A: workers die, the sweeper survives -> delayed reconciliation, by the sweeper ----
        a_refs, b_refs = batch_refs(recovery, "demo-a"), batch_refs(recovery, "demo-b")
        mark = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        stack.compose("stop", "--timeout", "0", "reconciliation-worker")
        check(not [c for c in stack.ps() if c["Service"] == "reconciliation-worker" and c["State"] == "running"],
              "A: the reconciliation workers are stopped (abruptly, no grace period)")
        t_a = time.monotonic()
        seeder(stack, "recovery-batch", "--tenant", "demo-a", "--no-wait")
        seen_pending = None
        reconciled_after = None
        while time.monotonic() - t_a < 90:
            d = stack.http("GET", "/v1/dashboard/summary", None, "demo-a")[1]
            pending = d["payments"]["by_reconciliation_state"]["PENDING_EVALUATION"]
            if pending and seen_pending is None:
                seen_pending = round(time.monotonic() - t_a, 1)
            if d["invoices"]["by_status"]["PAID"] == dashboards["demo-a"]["invoices"]["by_status"]["PAID"] + len(a_refs):
                reconciled_after = round(time.monotonic() - t_a, 1)
                break
            time.sleep(0.5)
        marker_rows = stack.scalar(
            "SELECT count(*) FROM consumer_processed_events cpe "
            "JOIN payment_ingest pi ON pi.tenant_id = cpe.tenant_id AND pi.id = cpe.payment_ingest_id "
            "JOIN payments p ON p.tenant_id = pi.tenant_id AND p.id = pi.payment_id "
            "WHERE p.payment_ref IN (%s)" % ",".join("'%s'" % r for r in a_refs))
        evidence(sc, "phase_a", {"workers": "stopped", "sweeper": "running", "first_seen_pending_seconds": seen_pending,
                                 "reconciled_after_seconds": reconciled_after, "worker_markers_for_batch": marker_rows,
                                 "sweeper_interval_seconds": 5})
        check(reconciled_after is not None, "A: the payments were reconciled although every worker was down "
              "(by the recovery sweeper, after %ss)" % reconciled_after)
        check(marker_rows == 0, "A: no worker processed those notifications, so the sweeper did the work", marker_rows)
        stack.compose("up", "-d", "--wait", "--wait-timeout", "300", "reconciliation-worker")
        st.await_members(stack, 2)
        st.await_drained(stack, sc, "phase_a")
        compare_sql_with_truth(stack, sc, "after_phase_a", {"demo-a": recovery["expected_after"]["demo-a"],
                                                           "demo-b": dashboards["demo-b"]}, False)
        evidence(sc, "phase_a_timeline", timeline(stack, a_refs))
        logs_a = correlated_logs(stack, mark)
        evidence(sc, "phase_a_logs", logs_a)
        check(any("sweep pass=" in l and "outcomes={MATCHED=" in l for l in logs_a["recovery-sweeper"]),
              "A: the sweeper's own log shows the pass that matched the payments", logs_a["recovery-sweeper"][-3:])
        mark_b = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

        # ---- B: workers AND sweeper down -> a visible backlog that does not move ----
        stack.compose("stop", "--timeout", "0", "reconciliation-worker", "recovery-sweeper")
        t_b = time.monotonic()
        seeder(stack, "recovery-batch", "--tenant", "demo-b", "--no-wait")
        samples = []
        for _ in range(8):
            st_b = backlog(stack, "demo-b")
            samples.append({"t": round(time.monotonic() - t_b, 1),
                            "pending_evaluation": st_b["reconciliation_backlog"]["pending_evaluation"],
                            "oldest_since": st_b["reconciliation_backlog"]["oldest_since"],
                            "outbox_published": st_b["outbox"]["published"],
                            "outbox_not_published": st_b["outbox"]["pending"] + st_b["outbox"]["leased"] + st_b["outbox"]["retrying"],
                            "published_not_processed": st_b["notification_processing"]["published_not_processed"]})
            time.sleep(4)
        evidence(sc, "phase_b_backlog_samples", samples)
        n_b = len(b_refs)
        check(all(s["pending_evaluation"] == n_b for s in samples),
              "B: %d payments stay PENDING_EVALUATION for %.0f s, longer than five sweeper intervals" % (n_b, samples[-1]["t"]), samples)
        check(samples[-1]["published_not_processed"] >= n_b and samples[-1]["outbox_not_published"] == 0,
              "B: the notifications were published to Kafka but not processed (the relay is up, the consumers are down)", samples[-1])
        d = stack.http("GET", "/v1/dashboard/summary", None, "demo-b")[1]
        check(d["payments"]["by_reconciliation_state"]["PENDING_EVALUATION"] == n_b
              and d["invoices"]["by_status"]["PAID"] == dashboards["demo-b"]["invoices"]["by_status"]["PAID"],
              "B: the dashboard shows the invoices still unpaid and the payments pending")
        st.wait_until(lambda: (grafana.value("sum(ledgerflow_kafka_consumer_offset_distance)") or 0) >= n_b or None,
                                    "Prometheus shows a Kafka offset distance of at least %d" % n_b, 90, 5)
        dist_value = grafana.value("sum(ledgerflow_kafka_consumer_offset_distance)")
        evidence(sc, "phase_b_metrics", {"kafka_offset_distance": dist_value,
                                         "sweeper_target_up": grafana.value('up{job="recovery-sweeper"}'),
                                         "worker_targets_up": grafana.value('count(up{job="reconciliation-worker"} == 1)')})
        check(dist_value >= n_b, "B: Kafka offset distance %s >= %d (undelivered notifications)" % (dist_value, n_b))
        evidence(sc, "phase_b_timeline_before_restart", timeline(stack, b_refs))

        # restart: everything catches up, nothing is applied twice
        t_r = time.monotonic()
        stack.compose("up", "-d", "--wait", "--wait-timeout", "300", "reconciliation-worker", "recovery-sweeper")
        st.await_members(stack, 2)
        st.await_drained(stack, sc, "phase_b")
        evidence(sc, "phase_b_recovery_seconds", round(time.monotonic() - t_r, 1))
        evidence(sc, "phase_b_timeline_after_restart", timeline(stack, b_refs))
        logs_b = correlated_logs(stack, mark_b)
        evidence(sc, "phase_b_logs", logs_b)
        check(any("sweep pass=" in l and "examined=" in l and "examined=0" not in l for l in logs_b["recovery-sweeper"]),
              "recovery: the restarted sweeper logged a pass that examined the stranded payments", logs_b["recovery-sweeper"][-3:])
        compare_sql_with_truth(stack, sc, "after_recovery", recovery["expected_after"], False)
        st.run_audit(stack, sc, "after_recovery")
        final = effects(stack)
        evidence(sc, "effects_after_recovery", final)
        expected_effects = {t: recovery["expected_after"][t]["allocations"]["count"] for t in TENANTS}
        check(final["payments"] == once["payments"] + len(recovery["events"]) and final["invoices"] == once["invoices"],
              "recovery: exactly the %d late payments were added, no invoice, nothing else" % len(recovery["events"]))
        dup = stack.scalar("SELECT count(*) FROM (SELECT consumer_group, event_id FROM consumer_processed_events "
                           "GROUP BY 1, 2 HAVING count(*) > 1) x")
        check(dup == 0, "recovery: at most one processed marker per (consumer group, event)", dup)
        dup_alloc = stack.scalar("SELECT count(*) FROM (SELECT payment_id, invoice_id FROM allocations GROUP BY 1, 2 HAVING count(*) > 1) x")
        check(dup_alloc == 0, "recovery: no payment is allocated twice to the same invoice", dup_alloc)
        seeder(stack, "verify")
        # replaying the whole demo after the failure still changes nothing
        resend_everything(stack, sc, "after_recovery")
        st.await_drained(stack, sc, "after_recovery_resend")
        check(effects(stack) == final, "after the failure, the recovery and a full replay, the effect counts are unchanged")
        evidence(sc, "grafana_alerts_after", len(grafana.prom("alerts")["alerts"]))
        st.check_guards(stack, sc)
        failed = False
    finally:
        st.finish(stack, keep, failed)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("scenario", nargs="?", default="all", choices=("guards", "lookalike", "sync", "distributed", "all"))
    ap.add_argument("--keep", action="store_true")
    ap.add_argument("--out", default=str(ROOT / "deploy" / "test" / "out" / ("demotest-%d.json" % int(time.time()))))
    a = ap.parse_args()
    st.REPORT["started"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    st.REPORT["docker"] = st.run(["docker", "version", "--format", "{{.Server.Version}} {{.Server.Os}}/{{.Server.Arch}}"]).stdout.strip()
    st.REPORT["live_database_before"] = st.live_database_fingerprint()
    before = st.all_test_resources()
    if any(before.values()):
        print("refusing to start: leftover test resources: %s" % before, flush=True)
        sys.exit(2)
    failed = []
    for name, fn in (("guards", scenario_guards), ("lookalike", scenario_lookalike), ("sync", scenario_sync), ("distributed", scenario_distributed)):
        if a.scenario in (name, "all"):
            print("== scenario %s" % name, flush=True)
            try:
                fn(a.keep)
                st.REPORT["scenarios"].setdefault(name, {})["result"] = "PASS"
            except Exception as e:  # report and carry on
                st.REPORT["scenarios"].setdefault(name, {})["result"] = "FAIL: %s" % e
                print("  FAIL %s" % e, flush=True)
                failed.append(name)
    st.REPORT["live_database_after"] = st.live_database_fingerprint()
    st.REPORT["live_database_untouched"] = st.REPORT["live_database_before"] == st.REPORT["live_database_after"]
    st.REPORT["leftover_test_resources"] = {} if a.keep else st.all_test_resources()
    leftover = any(st.REPORT["leftover_test_resources"].values())
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(st.REPORT, indent=1, sort_keys=True) + "\n")
    print("report: %s" % out)
    print("live database untouched: %s; leftovers: %s" % (st.REPORT["live_database_untouched"], leftover))
    sys.exit(1 if failed or leftover or not st.REPORT["live_database_untouched"] else 0)


if __name__ == "__main__":
    main()
