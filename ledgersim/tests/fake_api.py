"""A stand-in for the LedgerFlow API, used only to test the replay client.

It answers each request from the dataset's own expected.jsonl (keyed by request body, in file order),
so it is not an implementation of the API: it can only say what the oracle already expects. Faults can be
injected per sequence number. The real API is exercised by api/src/test/java/.../LedgerSimFixtureIT.
"""

import json
import threading
import time
from collections import defaultdict, deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from helpers import lines


def api_shape(dashboard):
    """truth.json 'dashboard' -> GET /v1/dashboard/summary."""
    i, p, a = dashboard["invoices"], dashboard["payments"], dashboard["allocations"]
    return {
        "invoices": {"count": i["count"], "by_status": i["by_status"], "totals": {"USD": {
            "amount_minor": i["amount_minor"], "allocated_minor": i["allocated_minor"],
            "outstanding_minor": i["outstanding_minor"]}}},
        "payments": {"count": p["count"], "by_reconciliation_state": p["by_reconciliation_state"], "totals": {"USD": {
            "received_minor": p["received_minor"], "applied_minor": p["applied_minor"],
            "unapplied_minor": p["unapplied_minor"]}}},
        "allocations": {"count": a["count"], "totals": {"USD": {"amount_minor": a["amount_minor"]}}},
        "payment_events": dashboard["payment_events"],
        "review_items": dashboard["review_items"],
    }


class FakeApi:
    def __init__(self, dataset, faults=None, dashboards=None, delay=None, processing="synchronous"):
        self.expect = defaultdict(deque)
        self.seq_of_body = {}
        for ev, exp in zip(lines(Path(dataset) / "events.jsonl"), lines(Path(dataset) / "expected.jsonl")):
            self.expect[json.dumps(ev["body"], sort_keys=True)].append(exp)
        self.faults = faults or {}          # seq -> ("status", http status) | ("swap", doc)
        self.dashboards = dashboards or {}
        self.requests = []                  # (tenant, path, body) in arrival order
        self.committed = {}                 # body -> {"exp", "lost"}: committed requests whose response was lost
        self.replays = 0
        self.delay = delay                  # optional: seq -> seconds the server takes before answering
        self.lock = threading.Lock()
        self.processing = processing        # "asynchronous": answer as an API with ledgerflow.processing.mode=asynchronous
        api = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            # The handler writes the status line and headers, then the body, as two small writes. With Nagle's algorithm on
            # Linux the second write waits for the client's delayed ACK (about 40 ms per request), which made a 3,000-request
            # replay test take minutes on GitHub's runners and in a Linux container; macOS loopback does not do this.
            disable_nagle_algorithm = True

            def log_message(self, *a):
                pass

            def _send(self, status, doc):
                data = json.dumps(api.as_processed(doc)).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):
                tenant = self.headers.get("X-LedgerFlow-Tenant")
                if self.path == "/v1/dashboard/summary" and tenant in api.dashboards:
                    return self._send(200, api.dashboards[tenant])
                self._send(400, {"code": "UNKNOWN_TENANT"})

            def _drop(self):
                self.close_connection = True
                self.connection.close()

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                key = json.dumps(json.loads(body), sort_keys=True)
                with api.lock:
                    api.requests.append((self.headers.get("X-LedgerFlow-Tenant"), self.path, json.loads(body)))
                    committed = api.committed.get(key)
                    exp = committed["exp"] if committed else api.expect[key].popleft()
                fault = api.faults.get(exp["seq"])
                if api.delay and (d := api.delay(exp["seq"])):
                    time.sleep(d)
                if committed:
                    # An identical resubmission of a request whose first attempt was committed: a replay.
                    if committed["lost"] > 0:
                        committed["lost"] -= 1
                        return self._drop()
                    with api.lock:
                        api.committed.pop(key)
                        api.replays += 1
                    return self._send(*api.replay_of(exp))
                if fault and fault[0] == "status":
                    return self._send(fault[1], {"code": "INTERNAL_ERROR"})
                if fault and fault[0] in ("transport", "unavailable"):
                    # Nothing was committed: the same request is served again on the client's next attempt.
                    with api.lock:
                        api.expect[key].appendleft(exp)
                        left = (fault[1] if len(fault) > 1 else 1) - 1
                        api.faults[exp["seq"]] = (fault[0], left)
                        if left <= 0:
                            api.faults.pop(exp["seq"])
                    if fault[0] == "unavailable":
                        return self._send(503, {"code": "SERVICE_UNAVAILABLE"})
                    return self._drop()
                if fault and fault[0] == "lose_response":
                    # Processed and committed, but the response never arrives. Further identical attempts are replays.
                    with api.lock:
                        api.committed[key] = {"exp": exp, "lost": (fault[1] if len(fault) > 1 else 1) - 1}
                        api.faults.pop(exp["seq"])
                    return self._drop()
                self._send(*(fault[1:] if fault else api.respond(exp)))

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def as_processed(self, doc):
        """Asynchronous processing: the same answer, but nothing was reconciled or woken by the request."""
        if self.processing != "asynchronous" or not isinstance(doc, dict):
            return doc
        doc = dict(doc)
        if "reconciliation" in doc:
            doc["reconciliation"] = {"status": "DEFERRED", "outcome": None, "applied_minor": None,
                                     "residual_minor": None, "failure_kind": None, "recovery": "deferred"}
        if "wake_up" in doc:
            doc["wake_up"] = {"status": "DEFERRED", "reconciled": 0, "failed": 0, "more_pending": None}
        return doc

    @staticmethod
    def replay_of(exp):
        """What the real API answers to an identical resubmission of an already committed delivery."""
        if "reconciliation" in exp:                       # payment event: still 202, replayed, no effect
            rec = exp["reconciliation"]
            state = ("RECONCILED" if rec == "MATCHED" else rec if rec == "AWAITING_INVOICE" else "NEEDS_REVIEW")
            ing = {"outcome": exp["outcome"], "replayed": True, "financial_effect": "NONE"}
            return 202, {"ingestion": ing, "reconciliation": {"status": "COMPLETED", "outcome": "UNCHANGED_" + state},
                         "payment_state": "CURRENT"}
        if exp["status"] == 201:                          # invoice created: identical replay is 200 REPLAYED
            return 200, {"outcome": "REPLAYED", "wake_up": {"status": "COMPLETED"}}
        return FakeApi.respond(exp)

    @staticmethod
    def respond(exp):
        s = exp["status"]
        if "reconciliation" in exp:
            ing = {"outcome": exp["outcome"], "replayed": exp["replayed"], "financial_effect": exp["effect"]}
            rec = {"status": "COMPLETED", "outcome": exp["reconciliation"]}
            for k in ("applied_minor", "residual_minor"):
                if k in exp:
                    rec[k] = exp[k]
            return s, {"ingestion": ing, "reconciliation": rec, "payment_state": "CURRENT"}
        if s == 409:
            doc = {"code": exp["code"]}
            if "outcome" in exp:
                doc["ingestion"] = {"outcome": exp["outcome"]}
            return s, doc
        if "outcome" in exp and s in (200, 201) and "replayed" not in exp:
            return s, {"outcome": exp["outcome"], "wake_up": {"status": "COMPLETED"}}
        return s, {"code": exp.get("code"), "ingestion": {"outcome": exp.get("outcome")}}

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *a):
        self.server.shutdown()
        self.server.server_close()
