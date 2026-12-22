# LedgerFlow API (Stage 1E.1; dashboard read APIs added in Stage 3B)

**Local demo only.** It uses synthetic data, listens on 127.0.0.1, and has **no authentication**.
The `X-LedgerFlow-Tenant` header selects a demo tenant; it is not a security boundary.

- Contract: [`openapi.yaml`](openapi.yaml) (OpenAPI 3.1)
- Design decisions: [ADR-0009](../decisions/0009-rest-api-contract.md)

## Run it with demo tenants

```sh
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
docker compose -f infra/compose.yaml up -d --wait
./mvnw -pl api -am package -DskipTests
java -jar api/target/ledgerflow-api-0.1.0-SNAPSHOT.jar --ledgerflow.demo.seed-tenants=demo-a,demo-b
```

Seeding:
- It is explicit, idempotent and non-destructive. It only creates the named tenants if they are
  missing, and never writes invoices, payments or journals.
- Without the property, startup writes nothing.
- You can also set it with `LEDGERFLOW_DEMO_SEED_TENANTS=demo-a,demo-b`.

## Conventions

| topic | rule |
|---|---|
| money | integer minor units (cents). Responses: always a decimal **string** (`"125000"` = 1,250.00 USD), exact even beyond 2^53. Requests: JSON integer or digit string; no fractions, exponents, leading zeros, `+` or whitespace |
| timestamps | RFC 3339 with offset, at most microseconds; responses in UTC |
| JSON | snake_case; unknown fields, duplicate keys and type coercion are rejected; body at most 16 KiB |
| pagination | pass `next_cursor` back as `cursor` until it is `null`. Cursors are bound to tenant, endpoint and filters. `limit` out of range is a 400 |
| errors | `application/problem+json` with a stable `code`; validation errors list `errors[].field` |

## If a response is lost

Both POST endpoints are idempotent. When a request times out, the connection resets, or a 5xx
arrives without a body, do not guess whether it committed: send the identical request again. You
get the original outcome (an invoice replay is 200; a payment-event replay is 202 with
`ingestion.replayed: true`), and no financial effect is repeated.

After a committed result, the server also reads the invoice or payment back (best effort). If
that read fails you still get 201/200/202 and the status URL, with `invoice_state:
AS_OF_ISSUANCE` or `payment_state: UNAVAILABLE`. Read the resource or `status_url` for the
current state.

## curl examples

Every request needs the tenant header.

```sh
API=http://127.0.0.1:8080
T='X-LedgerFlow-Tenant: demo-a'
J='Content-Type: application/json'
```

**Issue an invoice.** 201 when new, 200 for an identical replay, 409 when the same
`source` + `external_ref` comes with different content.
```sh
curl -si -X POST "$API/v1/invoices" -H "$T" -H "$J" -d '{
  "source": "billing", "external_ref": "INV-1001",
  "amount_minor": "125000", "currency": "USD",
  "issued_at": "2026-01-05T09:00:00Z", "due_at": "2026-02-04T00:00:00Z"}'
```

**Submit a payment event.**
- 202 for an accepted delivery, an identical replay, or a legitimate duplicate delivery (same
  payment, new event id).
- 409 for a payment-ref or event-id conflict.

`ingestion` is the immutable result of this request. `reconciliation` is the matching attempt
afterwards; its `status` can be FAILED while the ingestion is durable.
```sh
curl -si -X POST "$API/v1/payment-events" -H "$T" -H "$J" -d '{
  "event_id": "evt-9001", "schema_version": 1, "type": "payment.received",
  "source": "ledgersim", "payment_ref": "PAY-9001",
  "invoice_source": "billing", "invoice_ref": "INV-1001",
  "amount_minor": 125000, "currency": "USD",
  "occurred_at": "2026-01-06T12:30:00Z"}'
```

**Status of a stored delivery** (`status_url` from the response above):
```sh
curl -s "$API/v1/payment-events/<ingest_id>" -H "$T"
```

**Lists**
```sh
curl -s "$API/v1/invoices?status=OPEN&limit=20" -H "$T"
curl -s "$API/v1/invoices?status=OPEN&limit=20&cursor=<next_cursor>" -H "$T"
curl -s "$API/v1/invoices/<invoice_id>" -H "$T"
curl -s "$API/v1/invoices/<invoice_id>/timeline" -H "$T"
curl -s "$API/v1/exceptions?reason=OVERPAYMENT&status=OPEN" -H "$T"
```

**Dashboard** (one consistent snapshot):
```sh
curl -s "$API/v1/dashboard/summary" -H "$T"
```

**An error, for comparison:**
```sh
curl -s -X POST "$API/v1/invoices" -H "$T" -H "$J" -d '{"source":"billing","external_ref":"INV-2",
  "amount_minor":12.5,"currency":"USD","issued_at":"2026-01-05T09:00:00Z"}'
# {"type":"urn:ledgerflow:problem:validation-failed","title":"Bad Request","status":400,
#  "code":"VALIDATION_FAILED","errors":[{"field":"amount_minor","message":"..."}], ...}
```

## Reading for a dashboard (Stage 3B, ADR-0025)
Everything below is read-only, tenant-scoped, bounded and served from one consistent snapshot per request.

| need | endpoint |
|---|---|
| headline figures | `GET /v1/dashboard/summary` (unchanged) |
| list payments, filter, page | `GET /v1/payments?reconciliation_state=&status=&source=&payment_ref=&invoice_source=&invoice_ref=&occurred_from=&occurred_to=&order=asc\|desc&limit=&cursor=` |
| one payment and what is recorded about it | `GET /v1/payments/{id}` |
| its recorded history (deliveries, duplicates, allocations, review items) | `GET /v1/payments/{id}/timeline` |
| the double-entry behind a timeline entry | `GET /v1/journals/{id}` |
| find an invoice by the reference a customer knows | `GET /v1/invoices?source=&external_ref=` (plus the existing `status`) |
| invoice history, review queue | `GET /v1/invoices/{id}/timeline`, `GET /v1/exceptions` (unchanged) |
| is anything still in flight? | `GET /v1/processing/status` |

**Financial state versus processing state.** `reconciliation_state`, invoice `status` and review items say what the
ledger records. `/v1/processing/status` says whether work is pending in the pipeline. In synchronous mode (the
default) there is no outbox, no Kafka consumer and no parking, so those blocks say `NOT_APPLICABLE` and carry `null`,
never `0` and never an invented Kafka figure.

**Zero, not applicable, unavailable.** `AVAILABLE` is measured (and `0` is a real zero), `NOT_APPLICABLE` means it
does not exist in this configuration, `UNAVAILABLE` means it exists but the API cannot know it. Worker liveness,
Kafka consumer lag, throughput and history are listed under `not_provided` and are never estimated (health and
metrics are Stage 3D).

**Payments are listed in id order**, which is creation order (ids are time-ordered UUIDv7); `order=desc` shows the
newest first. `occurred_from` is inclusive and `occurred_to` exclusive. Write a timestamp's offset as `Z`, or encode
`+` as `%2B`. A walk by cursor never repeats a row, and every row that existed when the walk began is seen once;
rows added meanwhile may or may not be (they sort after the cursor's position). Separate page requests do not share
one database snapshot, so a walk is not a point-in-time export. A filtered query returns a bounded page, but the work to
fill it is not necessarily bounded (large-tenant profiling is a Stage 4 task). In the status, alert on
`parked_notifications.unresolved`; `parked_ever` is history and includes recovered notifications.

```sh
curl -s "$API/v1/payments?reconciliation_state=NEEDS_REVIEW&order=desc&limit=20" -H "$T"
curl -s "$API/v1/payments/$PAYMENT_ID" -H "$T"            # counts of deliveries, allocations, review items
curl -s "$API/v1/payments/$PAYMENT_ID/timeline" -H "$T"   # entries carry journal_id
curl -s "$API/v1/journals/$JOURNAL_ID" -H "$T"            # balanced lines, seal, compensation link
curl -s "$API/v1/invoices?source=billing&external_ref=INV-1001" -H "$T"
curl -s "$API/v1/processing/status" -H "$T"
```

## Not in this stage
- review decisions (resolving items)
- refunds and reversals
- Kafka
- the frontend (Stage 3C)
- worker health, Prometheus, Grafana and engineering telemetry (Stage 3D)
- LedgerSim
- an endpoint for the recovery sweep
- authentication, TLS and rate limiting
