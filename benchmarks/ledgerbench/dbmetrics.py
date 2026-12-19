"""Database-side measurements: financial work started in a window, reconciliation latency, engine counters.

These separate delivery throughput (HTTP responses) from financial work, taken from the database's own rows.

IMPORTANT: every `created_at` here is `now()`, i.e. the START time of the transaction that wrote the row, not the
time it committed (commit time is not recorded; `track_commit_timestamp` is off and enabling it would change the
database under test). So the numbers derived from them are PROXIES: a transaction that started inside a window is
counted whether or not it had committed by the window's end, and a latency computed from two start times is the
distance between two transaction starts, which excludes the time each transaction took to commit. Rows only exist
for transactions that did commit, so over a whole drained run the totals are exact; the per-window split and the
latencies are proxies. The names say so (`*_proxy`).
"""

import json
import time


def clock_offset(db):
    """Database epoch minus host epoch, from the midpoint of one round trip."""
    a = time.time()
    d = float(db.psql("SELECT extract(epoch FROM clock_timestamp())"))
    b = time.time()
    return d - (a + b) / 2.0, (b - a)


def engine_counters(db):
    """Cumulative counters; the benchmark reports the difference between two readings."""
    out = {}
    queries = {
        "database": """SELECT row_to_json(x) FROM (SELECT xact_commit, xact_rollback, blks_read, blks_hit,
                         tup_inserted, tup_updated, deadlocks, temp_files, conflicts
                       FROM pg_stat_database WHERE datname = 'ledgerflow') x""",
        "wal": "SELECT row_to_json(x) FROM (SELECT wal_records, wal_fpi, wal_bytes, wal_buffers_full FROM pg_stat_wal) x",
        "io": """SELECT row_to_json(x) FROM (SELECT sum(reads) AS reads, sum(writes) AS writes, sum(fsyncs) AS fsyncs,
                   sum(read_bytes) AS read_bytes, sum(write_bytes) AS write_bytes FROM pg_stat_io) x""",
    }
    for name, sql in queries.items():
        try:
            out[name] = db.psql_json(sql)
        except Exception as e:  # a view or column missing on some version: say so, never guess
            out[name] = {"unavailable": str(e)[:120]}
    return out


def counter_delta(before, after):
    d = {}
    for group, vals in after.items():
        b = before.get(group, {})
        if not isinstance(vals, dict) or "unavailable" in vals or "unavailable" in b:
            d[group] = {"unavailable": True}
            continue
        d[group] = {k: (None if v is None or b.get(k) is None else round(float(v) - float(b[k]), 3))
                    for k, v in vals.items()}
    return d


def business_counts(db):
    return db.psql_json("""SELECT json_build_object(
        'invoices', (SELECT count(*) FROM invoices),
        'payments', (SELECT count(*) FROM payments),
        'allocations', (SELECT count(*) FROM allocations),
        'journals', (SELECT json_object_agg(kind, n) FROM (SELECT kind, count(*) n FROM journal_transactions GROUP BY kind) k),
        'ingest_by_status', (SELECT json_object_agg(status, n) FROM (SELECT status, count(*) n FROM payment_ingest GROUP BY status) s),
        'payment_ingest_conflicts', (SELECT count(*) FROM payment_ingest_conflicts),
        'payment_states', (SELECT json_object_agg(reconciliation_state, n)
                             FROM (SELECT reconciliation_state, count(*) n FROM payments GROUP BY 1) s),
        'open_review_items', (SELECT count(*) FROM reconciliation_exceptions WHERE status = 'OPEN'),
        'open_review_items_by_reason', (SELECT json_object_agg(reason_code, n)
                             FROM (SELECT reason_code, count(*) n FROM reconciliation_exceptions WHERE status = 'OPEN' GROUP BY 1) s)
    )""")


def outstanding(db):
    """Work that is not terminal. `pending_evaluation` and `unresolved_ingest` should be zero when drained;
    `awaiting_invoice` is a legitimate resting state (a payment whose invoice has not arrived)."""
    return db.psql_json("""SELECT json_build_object(
        'pending_evaluation', (SELECT count(*) FROM payments WHERE reconciliation_state = 'PENDING_EVALUATION'),
        'unresolved_ingest', (SELECT count(*) FROM payment_ingest WHERE status = 'RECEIVED'),
        'active_transactions', (SELECT count(*) FROM pg_stat_activity WHERE datname = 'ledgerflow'
             AND backend_type = 'client backend' AND state <> 'idle' AND pid <> pg_backend_pid()),
        'awaiting_invoice', (SELECT count(*) FROM payments WHERE reconciliation_state = 'AWAITING_INVOICE'))""")


def work_started_in_window(db, window_start_epoch, window_end_epoch, offset):
    """Committed financial rows whose transaction STARTED inside the window, per kind (a proxy for work done in it)."""
    lo, hi = window_start_epoch + offset, window_end_epoch + offset
    sql = """SELECT json_build_object(
        'journals', (SELECT json_object_agg(kind, n) FROM (SELECT kind, count(*) n FROM journal_transactions
                      WHERE created_at >= to_timestamp({lo}) AND created_at < to_timestamp({hi}) GROUP BY kind) k),
        'allocations', (SELECT count(*) FROM allocations WHERE created_at >= to_timestamp({lo}) AND created_at < to_timestamp({hi})),
        'payments', (SELECT count(*) FROM payments WHERE created_at >= to_timestamp({lo}) AND created_at < to_timestamp({hi})),
        'invoices', (SELECT count(*) FROM invoices WHERE created_at >= to_timestamp({lo}) AND created_at < to_timestamp({hi})),
        'first_journal_epoch', (SELECT extract(epoch FROM min(created_at)) FROM journal_transactions),
        'last_journal_epoch', (SELECT extract(epoch FROM max(created_at)) FROM journal_transactions)
    )""".format(lo=repr(lo), hi=repr(hi))
    d = db.psql_json(sql)
    j = d.get("journals") or {}
    window = window_end_epoch - window_start_epoch
    d["journals_total"] = sum(j.values())
    d["financial_operations_started_per_s_proxy"] = round(d["journals_total"] / window, 3)
    d["window_seconds"] = window
    d["first_journal_epoch"] = None if d["first_journal_epoch"] is None else d["first_journal_epoch"] - offset
    d["last_journal_epoch"] = None if d["last_journal_epoch"] is None else d["last_journal_epoch"] - offset
    d["note"] = ("PROXY: journals (invoice issued, payment received, allocation; one financial effect each) that are now "
                 "committed and whose transaction STARTED in the window (created_at = now() = transaction start). Not exact "
                 "commit throughput, and not the same as HTTP responses per second.")
    return d


def reconciliation_latency_proxy(db):
    """PROXY for the time from a payment to its allocation, in milliseconds, in two groups (see docs/benchmarking.md).
    Both ends are transaction START times, not commit times, so commit duration is excluded from each:
    `payment_after_invoice`: allocation - payment (inline reconciliation inside the payment request);
    `invoice_after_payment`: allocation - invoice (the payment was waiting; the invoice's arrival woke it up).
    The second group's latency is the system's wake-up delay, not the time the payment waited for its invoice."""
    sql = """WITH a AS (
          SELECT al.created_at AS al_at, p.created_at AS p_at, i.created_at AS i_at
            FROM allocations al JOIN payments p ON p.id = al.payment_id JOIN invoices i ON i.id = al.invoice_id),
        g AS (
          SELECT CASE WHEN p_at >= i_at THEN 'payment_after_invoice' ELSE 'invoice_after_payment' END AS grp,
                 CASE WHEN p_at >= i_at THEN extract(epoch FROM al_at - p_at) ELSE extract(epoch FROM al_at - i_at) END * 1000 AS ms
            FROM a)
        SELECT json_build_object('basis', 'difference of transaction start times (created_at = now()), not commit times', 'groups', coalesce(json_object_agg(grp, s), '{}'::json)) FROM (
          SELECT grp, json_build_object('count', count(*), 'p50_ms', round(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms)::numeric, 3),
            'p95_ms', round(percentile_cont(0.95) WITHIN GROUP (ORDER BY ms)::numeric, 3),
            'p99_ms', round(percentile_cont(0.99) WITHIN GROUP (ORDER BY ms)::numeric, 3),
            'max_ms', round(max(ms)::numeric, 3)) AS s FROM g GROUP BY grp) t"""
    return db.psql_json(sql)
