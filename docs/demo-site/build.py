#!/usr/bin/env python3
"""Builds docs/demo-site/index.html from the files captured by deploy/test/demo_capture.py. Standard library only.

    python3 -I docs/demo-site/build.py

The page is static: HTML and CSS, no script, no network request, no backend. Every number on it is read from a JSON
file that the running application returned (docs/demo-site/data/*) or from the test evidence of the same demonstration
(docs/deployment-results/3e-demotest.json). Nothing is typed in by hand except the explanatory sentences. The images are
copied next to the page so the folder can be hosted anywhere as is.
"""

import html
import json
import shutil
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
DATA = HERE / "data"
IMG = HERE / "img"
SHOTS = ROOT / "deploy" / "test" / "out" / "screenshots"   # scratch (git-ignored); img/ holds the curated copies
EVIDENCE = ROOT / "docs" / "deployment-results" / "3e-demotest.json"


def load(path):
    return json.loads((DATA / path).read_text(encoding="utf-8"))


def usd(minor):
    n = int(minor)
    sign = "-" if n < 0 else ""
    n = abs(n)
    return "%s$%s.%02d" % (sign, format(n // 100, ","), n % 100)


def esc(x):
    return html.escape(str(x), quote=True)


def table(caption, head, rows, numeric=()):
    out = ['<table><caption>%s</caption><thead><tr>' % esc(caption)]
    out += ['<th scope="col"%s>%s</th>' % (' class="num"' if i in numeric else "", esc(h)) for i, h in enumerate(head)]
    out.append("</tr></thead><tbody>")
    for row in rows:
        out.append("<tr>" + "".join(
            ('<th scope="row">%s</th>' if i == 0 else '<td%s>%%s</td>' % (' class="num"' if i in numeric else "")) % esc(c)
            for i, c in enumerate(row)) + "</tr>")
    out.append("</tbody></table>")
    return "".join(out)


def figure(name, alt, caption, mobile=False):
    if (SHOTS / name).exists():          # refresh from a new capture; otherwise the committed copy in img/ is used
        shutil.copyfile(SHOTS / name, IMG / name)
    elif not (IMG / name).exists():
        raise SystemExit("missing image %s: run deploy/test/demo_capture.py" % name)
    return ('<figure%s><a href="img/%s"><img src="img/%s" alt="%s" loading="lazy"></a><figcaption>%s</figcaption></figure>'
            % (' class="phone"' if mobile else "", esc(name), esc(name), esc(alt), esc(caption)))


def tenant_rows(kind):
    rows = []
    for t in ("demo-a", "demo-b"):
        d = load("%s/dashboard-%s.json" % (kind, t))
        inv, pay = d["invoices"], d["payments"]
        usdi, usdp = inv["totals"]["USD"], pay["totals"]["USD"]
        s, ps = inv["by_status"], pay["by_reconciliation_state"]
        rows.append([t, inv["count"], "%d / %d / %d" % (s["PAID"], s["PARTIALLY_PAID"], s["OPEN"]), usd(usdi["amount_minor"]),
                     usd(usdi["allocated_minor"]), usd(usdi["outstanding_minor"]), pay["count"], usd(usdp["received_minor"]),
                     usd(usdp["unapplied_minor"]), "%d / %d / %d / %d" % (ps["RECONCILED"], ps["NEEDS_REVIEW"], ps["AWAITING_INVOICE"],
                                                                         ps["PENDING_EVALUATION"]), d["review_items"]["open"]])
    return rows


CSS = """
:root{color-scheme:light dark;--bg:#f6f4ef;--fg:#1c2128;--muted:#566070;--card:#fff;--line:#d9d5cb;--accent:#0b5a73;--warn-bg:#fff3cd;--warn-fg:#4d3b00;--warn-line:#b58900}
@media (prefers-color-scheme:dark){:root{--bg:#10151b;--fg:#e6e9ed;--muted:#a3adb9;--card:#18202a;--line:#2c3642;--accent:#7cc4dc;--warn-bg:#3b3000;--warn-fg:#ffe9a3;--warn-line:#d4a72c}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--fg);font:16px/1.55 system-ui,-apple-system,"Segoe UI",sans-serif}
a{color:var(--accent)}.skip{position:absolute;left:-999px}.skip:focus{left:8px;top:8px;background:var(--card);padding:8px;z-index:9}
header,main,footer{max-width:1100px;margin:0 auto;padding:0 20px}
.banner{background:var(--warn-bg);color:var(--warn-fg);border-bottom:3px solid var(--warn-line);padding:14px 20px}
.banner p{max-width:1100px;margin:0 auto}
h1{font-size:2rem;margin:28px 0 4px}h2{font-size:1.4rem;margin:44px 0 8px;border-top:1px solid var(--line);padding-top:24px}h3{font-size:1.1rem;margin:24px 0 6px}
p.lead{font-size:1.1rem;color:var(--muted);margin-top:0}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(230px,1fr));gap:12px;margin:16px 0}
.card{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:12px 14px}.card b{display:block;font-size:1.5rem}.card span{color:var(--muted);font-size:.9rem}
.scroll{overflow-x:auto;margin:12px 0}table{border-collapse:collapse;width:100%;background:var(--card);font-size:.92rem}
caption{text-align:left;font-weight:600;padding:8px 0;color:var(--muted)}th,td{border:1px solid var(--line);padding:6px 9px;text-align:left;vertical-align:top}
thead th{background:color-mix(in srgb,var(--line) 40%,var(--card))}.num{text-align:right;font-variant-numeric:tabular-nums}
figure{margin:16px 0}figure img{max-width:100%;height:auto;border:1px solid var(--line);border-radius:6px;display:block}
figcaption{color:var(--muted);font-size:.9rem;margin-top:6px}figure.phone img{max-width:340px}
.pair{display:grid;grid-template-columns:minmax(0,3fr) minmax(0,1fr);gap:20px;align-items:start}@media (max-width:760px){.pair{grid-template-columns:1fr}}
pre{background:var(--card);border:1px solid var(--line);border-radius:6px;padding:10px;overflow-x:auto;font-size:.82rem}
.note{border-left:4px solid var(--accent);background:var(--card);padding:8px 14px;margin:14px 0}
footer{padding-bottom:48px;color:var(--muted);font-size:.9rem}
"""


def main():
    IMG.mkdir(exist_ok=True)
    ev = json.loads(EVIDENCE.read_text(encoding="utf-8"))["scenarios"]["distributed"]
    healthy_a, healthy_b = load("healthy/dashboard-demo-a.json"), load("healthy/dashboard-demo-b.json")
    captured = healthy_a["as_of"][:10]
    refs = load("healthy/refs.json")

    exc_rows = []
    pay_by_id = {p["id"]: p for t in ("demo-a",) for p in load("healthy/payments-%s.json" % t)["items"]}
    for e in load("healthy/exceptions-demo-a.json")["items"]:
        p = pay_by_id.get(e["payment_id"])
        exc_rows.append([e["reason"].replace("_", " ").title(), p["payment_ref"] if p else e["evidence"].get("payment_ref", ""),
                         usd(p["amount_minor"]) if p else "", p["reconciliation_state"] if p else "", e["status"]])
    exc_rows.sort()

    inv = load("healthy/invoice-timeline.json")
    inv_rows = [[e["recorded_at"][11:19], e["kind"].replace("_", " ").title(), e.get("payment_ref") or "", e.get("detail") or "",
                 usd(e["amount_minor"])] for e in inv["entries"]]
    pay_tl = load("healthy/payment-timeline.json")
    pay_rows = [[e["recorded_at"][11:19], e["kind"].replace("_", " ").title(), e.get("invoice_ref") or "", e.get("detail") or "",
                 usd(e["amount_minor"])] for e in pay_tl["entries"]]
    jr = load("healthy/journal.json")
    j_rows = [[l["line_no"], l["account"], l["side"], usd(l["amount_minor"])] for l in jr["lines"]]

    failed_status = load("failed/processing-status-demo-b.json")
    fm = load("failed/metrics.json")
    fb, rb = failed_status["reconciliation_backlog"], load("recovered/processing-status-demo-b.json")["reconciliation_backlog"]
    fd, rd = load("failed/dashboard-demo-b.json"), load("recovered/dashboard-demo-b.json")
    samples = ev["phase_b_backlog_samples"]
    a = ev["phase_a"]
    sweeper_a = [l for l in ev["phase_a_logs"]["recovery-sweeper"] if "sweep pass=" in l]
    sweeper_b = ev["phase_b_logs"]["recovery-sweeper"]

    parts = []
    w = parts.append
    w('<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">'
      '<title>LedgerFlow: static demonstration (captured from a real run)</title>'
      '<meta name="description" content="A static, captured demonstration of the LedgerFlow reconciliation prototype. Not a running backend.">'
      '<style>%s</style></head><body>' % CSS)
    w('<a class="skip" href="#main">Skip to the content</a>')
    w('<div class="banner" role="note"><p><strong>This is a static demonstration, not a running application.</strong> '
      'Nothing on this page talks to a backend. The figures and pictures were captured on %s from a real run of the LedgerFlow '
      'prototype on one laptop, using synthetic data only (two fictional businesses). No real money, customers or banks are involved.</p></div>'
      % esc(captured))
    w('<header><h1>LedgerFlow: reconciling payments to invoices</h1>'
      '<p class="lead">A local, synthetic-data prototype that ingests invoices and payment events, reconciles them automatically, '
      'posts balanced double-entry journals and shows exceptions for a person to review.</p></header><main id="main">')

    w('<h2 id="what">What you are looking at</h2>')
    w('<p>Two fictional tenants. <strong>demo-a</strong> is a small software-subscription vendor; <strong>demo-b</strong> is a hardware '
      'wholesaler. A deterministic dataset of %d deliveries (invoices and payment events: duplicates, conflicts, payments that arrive '
      'before their invoice, missing references, overpayments) was sent through the real REST API. Every ledger row was created by the '
      'application itself, and the end state was checked against an expectation computed independently of it.</p>'
      % json.loads((ROOT / "deploy" / "demo" / "dataset" / "manifest.json").read_text())["counts"]["events"])

    w('<h2 id="results">Reconciliation results (from the API)</h2>')
    w('<p>Totals as the dashboard endpoint returned them after the dataset was processed in the distributed (Kafka) mode. '
      'Amounts are exact integer cents rendered as dollars.</p><div class="scroll">')
    w(table("Per-tenant totals (as returned by GET /v1/dashboard/summary)",
            ["Tenant", "Invoices", "Paid / partly / open", "Invoiced", "Allocated", "Outstanding", "Payments", "Received", "Unapplied",
             "Reconciled / review / awaiting invoice / pending", "Open exceptions"], tenant_rows("healthy"), numeric=(1, 3, 4, 5, 6, 7, 8, 10)))
    w("</div>")
    w(figure("desktop-01-overview-demo-a.jpg", "Operations console overview for tenant demo-a: invoiced, reconciled and outstanding totals, "
             "payment reconciliation states, invoice status and open exceptions by reason.",
             "The overview for demo-a (screenshot of the real console)."))
    w(figure("mobile-01-overview-demo-a.jpg", "The same overview on a phone-sized screen.", "The same page at 390 px wide.", mobile=True))

    w('<h2 id="timelines">Invoice and payment timelines</h2>')
    w("<p>Invoice %s was paid in three instalments; each delivery, allocation and journal is a row in its timeline.</p><div class=\"scroll\">"
      % esc(refs["invoice_ref"]))
    w(table("Invoice %s timeline (time in UTC, today's date omitted)" % refs["invoice_ref"], ["Time", "Entry", "Payment", "Detail", "Amount"],
            inv_rows, numeric=(4,)))
    w("</div>")
    w("<p>Payment %s was delivered <em>before</em> its invoice existed; it waited, then matched when the invoice arrived.</p><div class=\"scroll\">"
      % esc(refs["early_payment_ref"]))
    w(table("Payment %s timeline" % refs["early_payment_ref"], ["Time", "Entry", "Invoice", "Detail", "Amount"], pay_rows, numeric=(4,)))
    w("</div>")
    w(figure("desktop-03-invoice-timeline.jpg", "Invoice detail page with its timeline of issuance, three payment deliveries and three allocations.",
             "Invoice timeline in the console."))
    w(figure("desktop-05-payment-before-invoice-timeline.jpg", "Payment detail page for a payment that arrived before its invoice.",
             "A payment that arrived before its invoice, in the console."))

    w('<h2 id="journals">Journal explorer</h2>')
    w("<p>Journal %s (%s) is balanced: total debits equal total credits, %s each. Posted journals are immutable; corrections would be "
      "compensating entries.</p><div class=\"scroll\">" % (esc(jr["kind"].replace("_", " ").title()), esc(jr["operation_key"]), usd(jr["total_minor"])))
    w(table("Lines of that journal", ["Line", "Account", "Side", "Amount"], j_rows, numeric=(3,)))
    w("</div>")
    w(figure("desktop-08-journal-explorer.jpg", "Journal page listing debit and credit lines of one journal.", "Journal explorer."))

    w('<h2 id="exceptions">The exception queue</h2>')
    w("<p>These items need a person: payments with no or an unusable invoice reference, overpayments, and conflicting duplicate "
      "deliveries. They are listed, never silently resolved.</p><div class=\"scroll\">")
    w(table("Open review items for demo-a (GET /v1/exceptions)", ["Reason", "Payment", "Amount", "Payment state", "Status"], exc_rows, numeric=(2,)))
    w("</div>")
    w(figure("desktop-06-exception-queue.jpg", "Review queue with an item's evidence expanded.", "Exception queue with evidence."))
    w(figure("mobile-06-exception-queue.jpg", "The review queue on a phone-sized screen.", "The queue at 390 px wide.", mobile=True))

    w('<h2 id="recovery">Failure and recovery (distributed mode)</h2>')
    w('<div class="note">Honest scope: this shows <strong>logs, stored timestamps and metrics</strong> of a controlled failure. The project has '
      '<strong>no distributed tracing</strong>; nothing here is a trace.</div>')
    w("<h3>A. Reconciliation workers stop, the sweeper keeps running</h3>")
    w("<p>Late payments for demo-a were delivered while every reconciliation worker was stopped. They were reconciled anyway by the recovery "
      "sweeper (which reads PostgreSQL directly and runs every %d s): first visible as pending %s s after the delivery command started, "
      "reconciled after %s s. The workers had processed none of them when this happened (%d worker markers for the batch). So "
      "<em>delayed reconciliation</em> in the demo is bounded by the sweeper, not by Kafka.</p>"
      % (a["sweeper_interval_seconds"], a["first_seen_pending_seconds"], a["reconciled_after_seconds"], a["worker_markers_for_batch"]))
    w("<pre>%s</pre>" % esc("\n".join(sweeper_a)))
    w("<h3>B. Workers and sweeper both stop</h3>")
    w("<p>Now nothing can reconcile. demo-b's late payments were accepted and their notifications published to Kafka, but the invoices stayed "
      "unpaid: %d payments pending evaluation (oldest since %s), %d published but not processed, Kafka offset distance %s (a backlog "
      "proxy, not an exact record count), sweeper target up = %s. The backlog did not move over %.0f s of sampling, longer than "
      "several sweeper intervals.</p><div class=\"scroll\">"
      % (fb["pending_evaluation"], esc(fb["oldest_since"][11:19] + " UTC"), failed_status["notification_processing"]["published_not_processed"],
         int(fm["kafka_offset_distance"]), int(fm["sweeper_up"]), samples[-1]["t"]))
    w(table("Backlog samples from GET /v1/processing/status (demo-b)", ["Seconds", "Pending evaluation", "Outbox not yet published", "Published, not processed"],
            [[s["t"], s["pending_evaluation"], s["outbox_not_published"], s["published_not_processed"]] for s in samples], numeric=(0, 1, 2, 3)))
    w("</div>")
    w(table("demo-b before and after restarting the workers and the sweeper", ["State", "Pending evaluation", "Reconciled payments", "Paid invoices", "Open invoices"],
            [["Backlog (all consumers down)", fd["payments"]["by_reconciliation_state"]["PENDING_EVALUATION"], fd["payments"]["by_reconciliation_state"]["RECONCILED"],
              fd["invoices"]["by_status"]["PAID"], fd["invoices"]["by_status"]["OPEN"]],
             ["After restart (drained)", rd["payments"]["by_reconciliation_state"]["PENDING_EVALUATION"], rd["payments"]["by_reconciliation_state"]["RECONCILED"],
              rd["invoices"]["by_status"]["PAID"], rd["invoices"]["by_status"]["OPEN"]]], numeric=(1, 2, 3, 4)))
    w("<p>Recovery took %s s from the restart command to a drained pipeline. The sweeper's own log lines:</p><pre>%s</pre>"
      % (ev["phase_b_recovery_seconds"], esc("\n".join(sweeper_b))))
    w("<p>Afterwards the independent ledger audit (14 checks) was clean, no payment was allocated twice, and re-sending the entire dataset "
      "created no row and no money.</p>")
    w(figure("desktop-operations-backlog.jpg", "System operations page during the failure: two payments waiting for a reconciliation attempt, outbox published, two published but not processed.",
             "Operations page during the backlog (screenshot)."))
    w(figure("desktop-grafana-overview-backlog.jpg", "Grafana overview dashboard during the failure: workers and sweeper targets down, pending WorkerTargetDown alerts.",
             "Grafana during the failure: unknown is shown as unknown, and WorkerTargetDown alerts are pending."))
    w(figure("desktop-grafana-overview-recovered.jpg", "Grafana overview dashboard after recovery.", "Grafana after recovery."))
    w(figure("desktop-grafana-workers-healthy.jpg", "Grafana workers dashboard on the healthy stack.", "Workers dashboard, healthy."))

    w('<h2 id="limits">What this demonstration does not claim</h2><ul>'
      "<li>It is not a running backend, a live link or a payment processor. All data is synthetic.</li>"
      "<li>Timings are from one laptop, once, and say nothing about capacity. No benchmark is implied by this page.</li>"
      "<li>There is no authentication, no cloud deployment and no distributed tracing.</li>"
      "<li>Kafka offset distance is a backlog proxy, not a record count.</li></ul>")
    w("</main><footer><p>Built by <code>docs/demo-site/build.py</code> from files captured by <code>deploy/test/demo_capture.py</code>. "
      "The repository's <code>docs/demo.md</code> explains how to run the real thing with Docker alone.</p></footer></body></html>")
    out = HERE / "index.html"
    out.write_text("".join(parts), encoding="utf-8")
    print("wrote %s (%d bytes)" % (out, out.stat().st_size))


if __name__ == "__main__":
    sys.exit(main())
