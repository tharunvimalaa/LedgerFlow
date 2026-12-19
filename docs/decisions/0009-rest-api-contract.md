# ADR-0009: REST API contract for the financial engine

Date: 2026-12-19 · Status: accepted (Stage 1E.1, approved with one correction, applied)

## Context
Stage 1E.1 puts the 1B–1E.0 engine behind HTTP. The engine already decides every financial
outcome: issuance, idempotent ingestion, reconciliation, and their unique keys and journals. The
API must expose those decisions faithfully and must not add any of its own. It also has to fix
the questions an HTTP contract raises:
- exact money in JSON
- how a tenant is named
- the error shape
- pagination
- consistent dashboards
- network exposure

ADR-0002 said JSON consumers lose precision above 2^53 and that "API input validation will bound
amounts well below that". This ADR replaces that consequence: amounts are not bounded below the
domain's range; they are transported as strings instead.

The full contract is `docs/api/openapi.yaml`.

## Decisions

**1. Controllers translate; services decide.** Each endpoint:
- parses and validates the request
- calls one existing service: `InvoiceIssuanceService`, `PaymentIntake.accept`, or a read query
- maps the result

No controller computes an amount, a state or an idempotency outcome. The domain constructors
(`InvoiceSubmission`, `PaymentSubmission`, `Money`) stay the last line of validation.

**2. Money in JSON.**
- Responses: always a JSON string of a decimal integer in minor units (`"125000"`). Totals may
  exceed 64 bits, and stay exact.
- Requests: accept either a JSON integer or such a string. Both are read exactly into a `long`.
- Rejected, never rounded: fractions (`1.0`), exponents, leading zeros, `+`, whitespace, and
  values outside the signed 64-bit range. Request amounts must also be positive.
- Counts and versions stay JSON numbers; they are far below 2^53.

**3. Timestamps.** RFC 3339 with an explicit offset; at most microsecond precision (PostgreSQL's),
otherwise rejected rather than truncated; between 1970 and 9999. Responses use UTC.

**4. Strict JSON.**
- snake_case names
- unknown fields, duplicate keys, trailing tokens and scalar coercions are refused
- bodies are capped at 16 KiB: by `Content-Length` and while streaming
- unknown or repeated query parameters are refused

A misspelled optional field (`invoce_ref`) must not silently become a payment without a reference.

**5. Tenant selection is a header, not authentication.**
- `X-LedgerFlow-Tenant` names a tenant that must already exist.
- It must match the tenant format (one value only).
- Request bodies never carry a tenant; a `tenant_id` member is an unknown field.
- Every repository call and query takes the tenant and filters on it. Another tenant's id is a 404.
- A cursor carries its tenant, so it is refused under another tenant.

Production authentication and authorization are out of scope; see decision 10.

**6. Status codes follow the engine's outcomes.**
| endpoint | outcome | HTTP |
|---|---|---|
| POST /v1/invoices | CREATED | 201 + `Location` |
| | REPLAYED (identical) | 200 + `Content-Location` |
| | CONFLICT | 409 `INVOICE_CONFLICT`, with the conflicting fields and the existing invoice |
| POST /v1/payment-events | ACCEPTED, replayed or not; DUPLICATE_PAYMENT | 202 + `Location` |
| | PAYMENT_CONFLICT | 409 `PAYMENT_CONFLICT`: the conflicting delivery is stored as evidence with a review item |
| | EVENT_CONFLICT | 409 `EVENT_ID_CONFLICT`: the attempt is stored as conflict evidence; the original stands |

Replaying a conflicting submission returns the same 409.

**7. Immutable ingestion outcome vs current reconciliation state.** A payment-event response has
separate members:
- `ingestion`: what this request's ingestion transaction did. It is immutable; `replayed` and
  `financial_effect` make clear whether money moved.
- `reconciliation`: the attempt made after that commit. Its `status` is COMPLETED, FAILED or
  NOT_ATTEMPTED.
- `payment`: current state, read afterwards.

`GET /v1/payment-events/{id}` does the same: it keeps the stored delivery apart from the current
payment, allocations and open review items.

**8. A failure after a durable commit is not a failed request.**
- `PaymentIntake.accept` returns a reconciliation failure as data, next to the committed
  ingestion result. The API answers 202 with `reconciliation.status = FAILED`, the failure kind,
  whether it is retryable, and how it recovers (resubmit the same event, or the sweep).
- `InvoiceIssuanceService` does the same for the post-commit wake-up (`wake_up.status = FAILED`
  with the 201 or 200).
- A failure before the commit is an error response, and nothing was written.

The same rule covers the enrichment reads that follow a confirmed commit. After issuance, the
invoice is re-read to include wake-up allocations; after ingestion, the payment is read back.
Both are best effort. If a read fails, the response keeps its 201, 200 or 202, its `Location`
and `status_url`, and says what it cannot show:
- `invoice_state`: CURRENT, or AS_OF_ISSUANCE, in which case `invoice` is the snapshot the
  issuance transaction saw and later allocations are not reflected.
- `payment_state`: CURRENT, or UNAVAILABLE, in which case `payment` is null.

Nothing is inferred: a failed reconciliation attempt does not mean the payment is still
PENDING_EVALUATION (another attempt may have completed), so `recovery` says the state is not
known from this attempt and points to `payment` or `status_url`. The failure is logged without
its message, and is never sent to the client.

**Uncertain outcomes are resolved by resubmission.** If a response is lost, or the commit
outcome is unknown (timeout, reset, 5xx before a body), the client repeats the identical
request. Both POST endpoints are idempotent through database keys, so the repeat returns the
original outcome (invoice 200; payment event a replayed 202) and cannot repeat a financial
effect. A 409 on resubmission means the content really differs.

**9. Errors are RFC 9457 problems** (`application/problem+json`). Each carries:
- `type` `urn:ledgerflow:problem:<code>`
- a stable upper-case `code`
- `errors[]`, which names snake_case fields or parameters, for validation

Unexpected failures:
- 500 `INTERNAL_ERROR`, with a random `error_id` that the server log repeats with the stack trace
- transient database failures (connection loss, lock timeouts on every bounded attempt):
  503 `SERVICE_UNAVAILABLE` with `Retry-After: 1`

No exception message, SQL, SQLState, class name or credential reaches a client.

**10. Network exposure.**
- `server.address` is 127.0.0.1.
- `LoopbackGuard` refuses to start the application on any non-loopback address, or on none.
- There is no authentication, TLS or rate limiting. They are not needed for a loopback-only
  synthetic demo, and are required before any other deployment.

**11. Pagination is keyset-based and deterministic.**
| list | order |
|---|---|
| invoices | `id` (UUIDv7, creation order) |
| review items | `(created_at, id)` |
| timeline | `(recorded_at, kind rank, entry_id)` |

- The service fetches `limit + 1` rows to decide whether `next_cursor` exists.
- Cursors are base64url of a versioned text that names the endpoint, the tenant and the filters.
  A cursor used anywhere else is `INVALID_CURSOR`.
- Cursors are not secret or signed. A forged cursor can only name a position within the caller's
  own tenant-scoped query.
- Limits have per-endpoint defaults and maxima (50/200; timeline 100/500). Values out of range
  are refused, not clamped.

**12. Read models use one snapshot.** These read in one `REPEATABLE READ, READ ONLY` transaction
(`ReadSnapshot`), whose first statement fixes `as_of`:
- the dashboard
- the payment-event status
- the timeline

So related figures always agree; `DashboardApiIT` checks this under concurrent writes.

Dashboard sums:
- are computed as PostgreSQL `numeric` and read as text into `BigInteger`, so they cannot
  overflow or round
- are never added across currencies

**13. Demo data is opt-in.**
- `ledgerflow.demo.seed-tenants` (comma-separated) creates missing tenants at startup. It never
  changes or deletes rows, and never writes financial data.
- With the property unset, startup writes nothing.

## Consequences
- JavaScript clients must parse amount strings, with `BigInt` or a decimal library. This is the
  price of exactness, and it is documented in the OpenAPI description.
- The tenant header gives no security. Anyone who can reach the loopback port can read every
  tenant.
- A rejected invoice conflict (409) leaves no durable evidence. Unlike payment conflicts, there is
  no invoice-conflict table, and adding one is a schema change for a later stage.
- The review queue is read-only. Review decisions, refunds and reversals come later.
- The recovery sweep has no endpoint. It stays a service call (`ReconciliationService.sweep`).
