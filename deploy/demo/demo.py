#!/usr/bin/env python3
"""LedgerFlow demo seeder and walkthrough helper (Stage 3E, ADR-0029). Python standard library only.

It runs INSIDE the optional `demo-seed` container of deploy/compose.demo.yaml, which shares the gateway's network
namespace and is configured to talk only to the gateway at 127.0.0.1:8080 of that project (its target must be loopback, checked
in code). That namespace also has the project's `edge` and `backend` networks attached, so this is a software safeguard plus
the rules below, not a network-level isolation. Nothing is installed on the
host, and nothing is written except through the public REST API: every invoice, payment, journal and allocation is created
by the real application. The dataset is the curated, deterministic one in deploy/demo/dataset (ledgersim/demo.py).

    python /demo/demo.py seed              populate (default); idempotent; refuses anything that is not the demo state
    python /demo/demo.py status            mode, per-tenant figures, backlog and outbox (read-only)
    python /demo/demo.py recovery-batch    deliver the small second batch used by the failure/recovery walkthrough
                                           (--tenant demo-a|demo-b: only that tenant's share; --no-wait: do not wait)
    python /demo/demo.py verify            compare the live state with the independently computed expectation (read-only)

Fail closed. `seed` and `recovery-batch` send nothing unless ALL of these hold:
  1. the compose project is `ledgerflow-demo` (or an isolated `ledgerflow-st-*` test project), or the operator named
     it explicitly in LEDGERFLOW_DEMO_ALLOW_PROJECT;
  2. the target is loopback inside the project's own network namespace;
  3. the dataset's checksums match its manifest;
  4. both demo tenants exist, and each is either EMPTY or already holds exactly the demo dataset: the same counts AND every
     invoice and payment matching by source, reference and amount (counts alone can be matched by other data). Any other
     data, including a half-finished earlier run, is refused rather than guessed at. `recovery-batch` applies the same test
     before it writes anything.
Re-running is therefore safe: an already seeded stack is verified and left untouched (the API's own idempotency keys would
also turn a resend into replays, never into new financial effects).

Exit codes: 0 success, 1 the live state differs from the expectation or did not settle, 2 refused (nothing was sent).
"""

import json
import os
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, os.environ.get("LEDGERSIM_PATH", "/ledgersim"))

from ledgersim.replay import (FAILURE, MISMATCH, Client, Refused, async_differences, check_dataset,  # noqa: E402
                              dashboard, diff, load_manifest, parse_target, run_replay, verify, view)

DATASET = Path(os.environ.get("LEDGERFLOW_DEMO_DATASET", "/demo/dataset"))
BASE_URL = os.environ.get("LEDGERFLOW_DEMO_BASE_URL", "http://127.0.0.1:8080")
PROJECT = os.environ.get("LEDGERFLOW_DEMO_PROJECT", "")
ALLOW = os.environ.get("LEDGERFLOW_DEMO_ALLOW_PROJECT", "")
CONSOLE = os.environ.get("LEDGERFLOW_DEMO_CONSOLE_URL", "http://127.0.0.1:18080/")
PACE_MS = int(os.environ.get("LEDGERFLOW_DEMO_PACE_MS", "0") or 0)
DRAIN_SECONDS = int(os.environ.get("LEDGERFLOW_DEMO_DRAIN_SECONDS", "180") or 180)
OWNED_PROJECT = re.compile(r"^ledgerflow-(demo|st-[a-z0-9-]+)$")


def say(text=""):
    print(text, flush=True)


# ---- guards -----------------------------------------------------------------------------------------------------

def guard_target():
    """Raise Refused unless this is the intended demo environment. Reads only."""
    if not PROJECT:
        raise Refused("LEDGERFLOW_DEMO_PROJECT is not set: run this through deploy/compose.demo.yaml, which sets it")
    if not (OWNED_PROJECT.match(PROJECT) or (ALLOW and ALLOW == PROJECT)):
        raise Refused("compose project %r is not the demo project (ledgerflow-demo). To seed a differently named, "
                      "disposable project, set LEDGERFLOW_DEMO_ALLOW_PROJECT=%s explicitly" % (PROJECT, PROJECT))
    host, port = parse_target(BASE_URL)          # loopback only
    return host, port


def tenants_of(manifest):
    return list(manifest["tenants"])


def counts(block):
    return {"invoices": block["invoices"]["count"], "payments": block["payments"]["count"],
            "events": block["payment_events"]["stored"]}


def load_truth():
    return json.loads((DATASET / "truth.json").read_text(encoding="utf-8"))


def load_recovery(manifest):
    path = DATASET / manifest["recovery_batch"]["file"]
    raw = path.read_bytes()
    import hashlib
    if hashlib.sha256(raw).hexdigest() != manifest["recovery_batch"]["sha256"]:
        raise Refused("recovery.json does not match the manifest (checksum)")
    return json.loads(raw)


def live(client, tenants):
    out = {}
    for t in tenants:
        status, doc = dashboard(client, t)
        if status == 400 and doc and doc.get("code") == "UNKNOWN_TENANT":
            raise Refused("tenant %s does not exist: start the stack with LEDGERFLOW_DEMO_TENANTS including %s "
                          "(the default does)" % (t, ",".join(tenants)))
        if status != 200:
            raise Refused("cannot read tenant %s (HTTP %s)" % (t, status))
        out[t] = view(doc)
    return out


def expected_identity(tenant, recovery, with_batch):
    """The business facts the demo tenant must hold, from the dataset itself: first delivery of each invoice key and of each
    payment key wins (a later duplicate or conflicting delivery changes nothing)."""
    invoices, payments = {}, {}
    rows = [json.loads(line) for line in (DATASET / "events.jsonl").read_text(encoding="utf-8").splitlines()]
    if with_batch:
        rows += [{"op": "payment-event", "tenant": e["tenant"], "body": e["body"]} for e in recovery["events"]]
    for e in rows:
        if e["tenant"] != tenant:
            continue
        b = e["body"]
        if e["op"] == "invoice":
            invoices.setdefault((b["source"], b["external_ref"]), str(b["amount_minor"]))
        else:
            payments.setdefault((b["source"], b["payment_ref"]),
                                (str(b["amount_minor"]), b.get("invoice_source"), b.get("invoice_ref")))
    return ({(s, r, a) for (s, r), a in invoices.items()},
            {(s, r) + v for (s, r), v in payments.items()})


def fetch_all(client, tenant, kind):
    items, cursor = [], None
    while True:
        path = "/v1/%s?limit=200%s" % (kind, "&cursor=" + cursor if cursor else "")
        status, doc = client.call("GET", path, tenant)
        if status != 200:
            raise Refused("cannot list %s of %s (HTTP %s)" % (kind, tenant, status))
        items += doc["items"]
        cursor = doc.get("next_cursor")
        if not cursor:
            return items


def holds_exactly(client, tenant, recovery, with_batch):
    """True only if the tenant's invoices and payments are, key for key and amount for amount, the demo's. Equal counts are not
    enough: another dataset can have the same numbers."""
    want_i, want_p = expected_identity(tenant, recovery, with_batch)
    got_i = {(i["source"], i["external_ref"], str(i["amount_minor"])) for i in fetch_all(client, tenant, "invoices")}
    got_p = {(p["source"], p["payment_ref"], str(p["amount_minor"]), p.get("invoice_source"), p.get("invoice_ref"))
             for p in fetch_all(client, tenant, "payments")}
    return got_i == want_i and got_p == want_p


def state_of(client, manifest, truth, recovery):
    """empty | seeded | seeded+recovery | foreign, for the demo tenants as a whole. A tenant counts as seeded only if its counts
    match AND every invoice and payment is the demo's (reference, source, amount, and the invoice a payment names)."""
    tenants = tenants_of(manifest)
    now = live(client, tenants)
    kinds = set()
    for t in tenants:
        c = counts(now[t])
        if c == {"invoices": 0, "payments": 0, "events": 0}:
            kinds.add("empty")
        elif c == counts(truth["tenants"][t]["dashboard"]):
            kinds.add("seeded" if holds_exactly(client, t, recovery, False) else "foreign")
        elif c == counts(recovery["expected_after"][t]):
            kinds.add("seeded+recovery" if holds_exactly(client, t, recovery, True) else "foreign")
        else:
            kinds.add("foreign")
    if len(kinds) == 1:
        return kinds.pop(), now
    # one tenant with the batch and one without is still the demo, but two different base states are not
    if kinds <= {"seeded", "seeded+recovery"}:
        return "seeded+recovery", now
    return "foreign", now


# ---- processing status ------------------------------------------------------------------------------------------

def processing(client, tenant):
    status, doc = client.call("GET", "/v1/processing/status", tenant)
    if status != 200:
        raise Refused("cannot read /v1/processing/status for %s (HTTP %s)" % (tenant, status))
    return doc


def processing_mode(client, tenants):
    modes = {processing(client, t)["configuration"]["processing_mode"] for t in tenants}
    if len(modes) != 1:
        raise Refused("tenants report different processing modes: %s" % sorted(modes))
    return modes.pop().lower()


def pending_work(doc):
    """What is still in flight for one tenant (every figure is a PostgreSQL-side measure; see /v1/processing/status)."""
    work = {}
    backlog = doc["reconciliation_backlog"]
    if backlog["availability"] == "AVAILABLE":
        work["payments_awaiting_a_reconciliation_attempt"] = backlog["total"]
    outbox = doc["outbox"]
    if outbox["availability"] == "AVAILABLE":
        work["outbox_rows_not_published"] = outbox["pending"] + outbox["leased"] + outbox["retrying"]
    notif = doc["notification_processing"]
    if notif["availability"] == "AVAILABLE":
        work["published_not_yet_processed"] = notif["published_not_processed"]
    parked = doc["parked_notifications"]
    if parked["availability"] == "AVAILABLE":
        work["parked_notifications_unresolved"] = parked["unresolved"]
    return work


def wait_drained(client, tenants, seconds=DRAIN_SECONDS):
    """Poll until nothing is in flight. Returns (drained, last pending work, elapsed seconds)."""
    start, last = time.monotonic(), {}
    while True:
        last = {t: pending_work(processing(client, t)) for t in tenants}
        if all(v == 0 for work in last.values() for v in work.values()):
            return True, last, round(time.monotonic() - start, 1)
        if time.monotonic() - start > seconds:
            return False, last, round(time.monotonic() - start, 1)
        time.sleep(1.0)


# ---- commands ---------------------------------------------------------------------------------------------------

def pace():
    if PACE_MS:
        original = Client.send

        def slow(self, *args, **kwargs):
            time.sleep(PACE_MS / 1000.0)
            return original(self, *args, **kwargs)

        Client.send = slow


def expectation(truth, recovery, tenant, now):
    """The expected dashboard for one tenant: the base dataset, or the base plus its share of the recovery batch,
    chosen by the tenant's own delivered counts (the batch may have been delivered for one tenant only)."""
    if counts(now) == counts(recovery["expected_after"][tenant]) and \
            counts(now) != counts(truth["tenants"][tenant]["dashboard"]):
        return recovery["expected_after"][tenant]
    return truth["tenants"][tenant]["dashboard"]


def settle_and_verify(client, host, port, manifest, truth, recovery, mode, expect, only=None):
    tenants = only or tenants_of(manifest)
    drained, work, seconds = wait_drained(client, tenants)
    say("  drained: %s after %ss%s" % (drained, seconds, "" if drained else "  still in flight: %s" % json.dumps(work)))
    if expect == "seeded" and not only:
        result = verify(DATASET, host, port, "full" if mode == "synchronous" else "async")
        problems = result["differences"]
        say("  verification (%s check against the independently computed expectation): %d difference(s) in %d tenants"
            % ("full" if mode == "synchronous" else "async", problems, result["tenants_checked"]))
        for ex in result["examples"][:8]:
            say("    %s" % json.dumps(ex))
    else:
        now = live(client, tenants)
        problems = 0
        for t in tenants:
            want = expectation(truth, recovery, t, now[t])
            found = diff(want, now[t]) if mode == "synchronous" else async_differences(want, now[t])
            problems += len(found)
            for ex in found[:4]:
                say("    %s %s" % (t, json.dumps(ex)))
        say("  verification against the expected end state after the recovery batch: %d difference(s)" % problems)
    return drained and problems == 0


def cmd_seed(argv):
    dry = "--dry-run" in argv
    host, port = guard_target()
    manifest = check_dataset(DATASET)
    truth, recovery = load_truth(), load_recovery(manifest)
    client = Client(host, port)
    try:
        mode = processing_mode(client, tenants_of(manifest))
        state, _ = state_of(client, manifest, truth, recovery)
        say("target %s, project %s, processing mode: %s" % (BASE_URL, PROJECT, mode))
        say("dataset: %d deliveries for tenants %s (checksums match the manifest)"
            % (manifest["counts"]["events"], ", ".join(tenants_of(manifest))))
        if state == "foreign":
            raise Refused("the demo tenants already hold data that is not the demo dataset (or an interrupted earlier "
                          "seed). Nothing was sent. Nothing here deletes data. To discard THIS project's data and start over, "
                          "run on the host the same `docker compose -f ...` file list you started it with, plus `down -v` "
                          "(destructive: it removes this project's database and Kafka volumes); see docs/demo.md." )
        if dry:
            say("dry run: state is %r; nothing sent" % state)
            return 0
        if state == "empty":
            say("tenants are empty: replaying the dataset through the API ...")
            pace()
            report = run_replay(DATASET, host, port, "sequential", 1, processing=mode)
            c = report["classes"]
            say("  sent %d deliveries in %ss: %s" % (report["sent"], report["elapsed_seconds"], json.dumps(c)))
            if not report["complete"] or c[MISMATCH] or c[FAILURE]:
                say("  the replay did not match the expected responses")
                return 1
        else:
            say("tenants already hold the demo dataset (%s): nothing is sent; verifying the existing state" % state)
        ok = settle_and_verify(client, host, port, manifest, truth, recovery, mode,
                               "seeded" if state in ("empty", "seeded") else "recovery")
    finally:
        client.close()
    say("")
    say("console:  %s   (choose tenant demo-a or demo-b)" % CONSOLE)
    say("result:   %s" % ("demo data is in place and matches the expectation" if ok else "NOT verified: see above"))
    return 0 if ok else 1


def cmd_status(argv):
    host, port = guard_read_only()
    manifest = load_manifest(DATASET)
    client = Client(host, port)
    try:
        tenants = tenants_of(manifest)
        mode = processing_mode(client, tenants)
        now = live(client, tenants)
        say("processing mode: %s" % mode)
        for t in tenants:
            d, p = now[t], processing(client, t)
            inv, pay = d["invoices"], d["payments"]
            say("%s: invoices %d (%s), payments %d (%s), allocations %d, open review items %d"
                % (t, inv["count"], ", ".join("%s %d" % kv for kv in inv["by_status"].items()), pay["count"],
                   ", ".join("%s %d" % kv for kv in pay["by_reconciliation_state"].items()), d["allocations"]["count"],
                   d["review_items"]["open"]))
            say("   in flight: %s" % json.dumps(pending_work(p)))
    finally:
        client.close()
    return 0


def guard_read_only():
    return parse_target(BASE_URL)


def cmd_verify(argv):
    host, port = guard_read_only()
    manifest = check_dataset(DATASET)
    truth, recovery = load_truth(), load_recovery(manifest)
    client = Client(host, port)
    try:
        state, _ = state_of(client, manifest, truth, recovery)
        if state in ("empty", "foreign"):
            say("state is %r: nothing to verify against the demo expectation" % state)
            return 1
        mode = processing_mode(client, tenants_of(manifest))
        ok = settle_and_verify(client, host, port, manifest, truth, recovery, mode,
                               "seeded" if state == "seeded" else "recovery")
    finally:
        client.close()
    return 0 if ok else 1


def cmd_recovery_batch(argv):
    host, port = guard_target()
    manifest = check_dataset(DATASET)
    truth, recovery = load_truth(), load_recovery(manifest)
    client = Client(host, port)
    try:
        mode = processing_mode(client, tenants_of(manifest))
        state, _ = state_of(client, manifest, truth, recovery)
        if state not in ("seeded", "seeded+recovery"):
            raise Refused("the recovery batch needs the seeded demo state (found %r): run `seed` first" % state)
        only = None
        if "--tenant" in argv:
            only = [argv[argv.index("--tenant") + 1]]
            if only[0] not in tenants_of(manifest):
                raise Refused("unknown demo tenant %r" % only[0])
        batch = [ev for ev in recovery["events"] if not only or ev["tenant"] in only]
        say("delivering %d late payments%s through the API (processing mode: %s)"
            % (len(batch), " for " + only[0] if only else "", mode))
        outcomes = {}
        for ev in batch:
            reply = client.send("POST", "/v1/payment-events", ev["tenant"], json.dumps(ev["body"]).encode("utf-8"))
            doc = reply.doc or {}
            key = "HTTP %s %s%s" % (reply.status, doc.get("outcome", ""), " (replayed)" if doc.get("replayed") else "")
            outcomes[key] = outcomes.get(key, 0) + 1
            if reply.status not in (200, 202):
                raise Refused("unexpected response %s for %s" % (reply.status, ev["body"]["payment_ref"]))
        say("  responses: %s" % json.dumps(outcomes))
        if "--no-wait" in argv:
            say("  not waiting for reconciliation (--no-wait): see `status`")
            return 0
        ok = settle_and_verify(client, host, port, manifest, truth, recovery, mode, "recovery", only)
    finally:
        client.close()
    return 0 if ok else 1


COMMANDS = {"seed": cmd_seed, "status": cmd_status, "verify": cmd_verify, "recovery-batch": cmd_recovery_batch}


def main(argv):
    command = argv[0] if argv and not argv[0].startswith("-") else "seed"
    rest = argv[1:] if argv and not argv[0].startswith("-") else argv
    if command not in COMMANDS:
        say("usage: demo.py [%s]" % "|".join(COMMANDS))
        return 2
    try:
        return COMMANDS[command](rest)
    except Refused as e:
        say("demo: refused: %s" % e)
        say("nothing was sent")
        return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
