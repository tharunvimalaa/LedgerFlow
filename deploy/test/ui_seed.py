"""Synthetic workload for the console's browser tests (Stage 3C, ADR-0026). Standard library only.

Runs against an ISOLATED test stack (deploy/test/stacktest.py's Stack), never the development or demo database. Three
tenants: demo-a (rich: 60+ invoices, a partial payment, every exception reason, a duplicate delivery, amounts at the
edge of 64 bits), demo-b (small, with refs that exist nowhere in demo-a, and one payment that names a demo-a-only
invoice and must NOT match), demo-empty (nothing).

The expected figures in the manifest come from SQL straight on PostgreSQL (exact numeric sums), not from the API under
test.
"""

import json
from datetime import datetime, timedelta, timezone

MAX_INT64 = 9223372036854775807
TWO53_PLUS_1 = 9007199254740993
BASE = datetime(2026, 1, 5, 9, 0, 0, tzinfo=timezone.utc)

TENANTS = "demo-a,demo-b,demo-empty"


def ts(minutes):
    return (BASE + timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")


class Seeder:
    def __init__(self, stack):
        self.stack = stack
        self.n = 0

    def post(self, path, body, tenant, expect):
        status, resp = self.stack.http("POST", path, body, tenant)
        if status not in expect:
            raise AssertionError("seed %s %s: HTTP %s %s" % (path, tenant, status, resp))
        self.n += 1
        return status, resp

    def invoice(self, tenant, ref, amount, minutes, due_days=30):
        body = {"source": "billing", "external_ref": ref, "amount_minor": str(amount), "currency": "USD",
                "issued_at": ts(minutes)}
        if due_days:
            body["due_at"] = ts(minutes + due_days * 1440)
        return self.post("/v1/invoices", body, tenant, (201,))

    def payment(self, tenant, ref, amount, invoice_ref, minutes, invoice_source="billing", event_id=None, expect=(202,)):
        body = {"event_id": event_id or ("evt-" + ref), "schema_version": 1, "type": "payment.received",
                "source": "ledgersim", "payment_ref": ref, "amount_minor": str(amount), "currency": "USD",
                "occurred_at": ts(minutes)}
        if invoice_ref is not None:
            body["invoice_ref"] = invoice_ref
            if invoice_source is not None:
                body["invoice_source"] = invoice_source
        return self.post("/v1/payment-events", body, tenant, expect)


def seed(stack):
    s = Seeder(stack)
    facts = {"tenants": TENANTS.split(","), "page_probe": {}}

    # ---- demo-a ----
    for i in range(1, 61):
        s.invoice("demo-a", "INV-A-%04d" % i, 10000 + i * 137, i)
    for i in range(1, 41):                       # 40 exact payments -> RECONCILED
        s.payment("demo-a", "PAY-A-%04d" % i, 10000 + i * 137, "INV-A-%04d" % i, 100 + i)
    # one partial payment on invoice 50
    s.invoice("demo-a", "INV-A-PART", 5000, 200)
    s.payment("demo-a", "PAY-A-PART", 3000, "INV-A-PART", 201)
    # edge of 64 bits: one exact, one off by one cent, one above 2^53
    s.invoice("demo-a", "INV-A-BIG1", MAX_INT64, 210, due_days=0)
    s.payment("demo-a", "PAY-A-BIG1", MAX_INT64, "INV-A-BIG1", 211)
    s.invoice("demo-a", "INV-A-BIG2", MAX_INT64, 212)
    s.payment("demo-a", "PAY-A-BIG2", MAX_INT64 - 1, "INV-A-BIG2", 213)
    s.invoice("demo-a", "INV-A-2P53", TWO53_PLUS_1, 214)
    # waiting for an invoice that does not exist yet (the async test issues it later)
    s.payment("demo-a", "PAY-A-WAIT", 4242, "INV-A-FUTURE", 220)
    # exceptions: one of each reason
    s.invoice("demo-a", "INV-A-OVER", 10000, 230)
    s.payment("demo-a", "PAY-A-OVER", 25000, "INV-A-OVER", 231)                          # OVERPAYMENT
    s.payment("demo-a", "PAY-A-NOREF", 777, None, 232)                                   # MISSING_REFERENCE
    s.payment("demo-a", "PAY-A-UNQ", 888, "INV-A-0001", 233, invoice_source=None)        # UNQUALIFIED_REFERENCE
    s.payment("demo-a", "PAY-A-0001", 999, "INV-A-0001", 234, event_id="evt-PAY-A-0001-dup",
              expect=(409,))                                                             # CONFLICTING_DUPLICATE
    s.payment("demo-a", "PAY-A-EVT", 1234, "INV-A-0002", 235, event_id="evt-PAY-A-0001",
              expect=(409,))                                                             # EVENT_ID_CONFLICT
    # a replay (identical) and a legitimate duplicate delivery (same payment, new event id)
    s.payment("demo-a", "PAY-A-0003", 10000 + 3 * 137, "INV-A-0003", 103, event_id="evt-PAY-A-0003")           # replay
    s.payment("demo-a", "PAY-A-0003", 10000 + 3 * 137, "INV-A-0003", 103, event_id="evt-PAY-A-0003-again")    # duplicate

    # ---- demo-b: refs that exist nowhere in demo-a ----
    for i in range(1, 6):
        s.invoice("demo-b", "INV-B-%04d" % i, 50000 + i, i)
    for i in range(1, 4):
        s.payment("demo-b", "PAY-B-%04d" % i, 50000 + i, "INV-B-%04d" % i, 50 + i)
    # names an invoice that exists only in demo-a: must stay AWAITING_INVOICE in demo-b
    s.payment("demo-b", "PAY-B-XT", 10137, "INV-A-0001", 60)
    return s


def oracle(stack, tenant):
    """Exact figures of one tenant straight from PostgreSQL (numeric sums), independent of the API."""
    def q(sql):
        return stack.psql(sql.replace("{t}", tenant))
    inv = q("SELECT count(*), coalesce(sum(amount_minor::numeric),0), coalesce(sum(allocated_minor::numeric),0) "
            "FROM invoices WHERE tenant_id='{t}'").split("|")
    pay = q("SELECT count(*), coalesce(sum(amount_minor::numeric),0), coalesce(sum(unapplied_minor::numeric),0) "
            "FROM payments WHERE tenant_id='{t}'").split("|")
    states = dict(row.split("|") for row in q(
        "SELECT reconciliation_state, count(*) FROM payments WHERE tenant_id='{t}' GROUP BY 1").splitlines() if row)
    open_items = q("SELECT count(*) FROM reconciliation_exceptions WHERE tenant_id='{t}' AND status='OPEN'")
    by_reason = dict(row.split("|") for row in q(
        "SELECT reason_code, count(*) FROM reconciliation_exceptions WHERE tenant_id='{t}' AND status='OPEN' GROUP BY 1").splitlines() if row)
    invoiced, allocated = int(inv[1]), int(inv[2])
    received, unapplied = int(pay[1]), int(pay[2])
    return {
        "invoice_count": int(inv[0]), "invoiced": str(invoiced), "allocated": str(allocated),
        "outstanding": str(invoiced - allocated),
        "payment_count": int(pay[0]), "received": str(received), "unapplied": str(unapplied),
        "applied": str(received - unapplied),
        "states": {k: int(v) for k, v in states.items()},
        "open_exceptions": int(open_items), "open_by_reason": {k: int(v) for k, v in by_reason.items()},
    }


def ids(stack, tenant):
    """Ids and a few lookups the browser tests need, from PostgreSQL."""
    def one(sql):
        return stack.psql(sql.replace("{t}", tenant))
    return {
        "invoice_big1": one("SELECT id FROM invoices WHERE tenant_id='{t}' AND external_ref='INV-A-BIG1'"),
        "invoice_part": one("SELECT id FROM invoices WHERE tenant_id='{t}' AND external_ref='INV-A-PART'"),
        "payment_0003": one("SELECT id FROM payments WHERE tenant_id='{t}' AND payment_ref='PAY-A-0003'"),
        "payment_wait": one("SELECT id FROM payments WHERE tenant_id='{t}' AND payment_ref='PAY-A-WAIT'"),
        "payment_big1": one("SELECT id FROM payments WHERE tenant_id='{t}' AND payment_ref='PAY-A-BIG1'"),
        "receipt_journal_0003": one(
            "SELECT id FROM journal_transactions WHERE tenant_id='{t}' AND operation_key='payment-received/ledgersim/PAY-A-0003'"),
    } if tenant == "demo-a" else {}


def manifest(stack):
    out = {"tenants": {t: {"oracle": oracle(stack, t)} for t in TENANTS.split(",")}}
    out["tenants"]["demo-a"]["ids"] = ids(stack, "demo-a")
    return out


if __name__ == "__main__":
    print(json.dumps({"module": "ui_seed", "tenants": TENANTS}))
