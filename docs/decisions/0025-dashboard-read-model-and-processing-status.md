# ADR-0025: Dashboard read APIs and an honest processing status

Date: 2026-12-22, amended 2026-12-23 (review corrections) · Status: accepted (2026-12-23, after the verification in
`docs/progress.md`, Stage 3B review corrections)

## Context
Stage 3C builds a reconciliation dashboard. The API already had the summary, invoice list and timeline, payment
status and the review queue (ADR-0009, Stage 1E.1). It lacked a payment list, a payment drill-down, a journal view, an
invoice search and any answer to "is work still in flight?". The system now runs in two processing modes (ADR-0016) with
different infrastructure: synchronous has no outbox, Kafka consumer or parking; asynchronous has all of them. A
dashboard that showed one set of figures for both, or a zero where nothing is measured, would mislead.

## Decision
1. **Reuse, do not rebuild.** The summary, invoice list and timeline, payment status and exception queue are
   unchanged. New: `GET /v1/payments`, `/v1/payments/{id}`, `/v1/payments/{id}/timeline`, `/v1/journals/{id}`,
   `/v1/processing/status`, and `source` / `external_ref` filters on the invoice list.
2. **No migration.** The benchmark harness and its guards assume the 10 existing migrations, and the live development
   database holds V1 to V7. Payments are ordered by `id` (UUIDv7: creation order, the `(tenant_id, id)` unique index);
   `order=desc` reads the same index backwards. Filters are residual predicates inside one tenant's rows, the same cost
   model as the invoice list. A filtered page may therefore scan more than its size; every query stays bounded by
   `limit` (default 50, max 200) and by the tenant. A dedicated index is a measured, future decision.
3. **Keyset pagination, cursors bound to tenant, endpoint, every filter and the order.** Out-of-range limits are
   rejected, as everywhere. Unknown and repeated parameters are rejected. The binding is a SHA-256 digest of the
   length-prefixed parts (`Paging.scope`), not the parts themselves: embedding a long tenant id, references, sources
   and timestamps overflowed the 512-character cursor limit (review correction 1; the invoice list and both timelines
   use it too). The digest binds; it does not authenticate (cursors are unsigned, and every query is tenant-scoped
   anyway). Pagination across separate requests does **not** share one database snapshot: each page is read from its
   own snapshot, so a walk is not a point-in-time export. Rows are never repeated, and every row that existed when the
   walk began is seen once, unless a filtered attribute changed in between.
4. **Payment drill-down is the recorded history.** The timeline merges four stored record kinds (deliveries with their
   status, rejected event-id reuses, allocations, review items) ordered by `(recorded_at, kind rank, entry id)`, and
   links each to its journal. Counts and the page come from one `REPEATABLE READ, READ ONLY` snapshot (`as_of`).
   Nothing is synthesised: an entry exists only if a row exists.
5. **Journal drill-down** returns the lines, the seal and the compensation link in one snapshot. Business journals
   cannot yet be compensated (V5, ADR-0005), so the link is `null` in practice; it is tested at the repository level.
6. **Processing status separates the two kinds of state and says what it does not know.**
   - Every block has `availability`: `AVAILABLE` (measured; zero is a real zero), `NOT_APPLICABLE` (does not exist in
     this configuration; figures `null`), `UNAVAILABLE` (exists but the API cannot know it).
   - `reconciliation_backlog` applies in both modes: the same predicate the sweeper uses (`findPendingWork`), plus
     `waiting_for_invoice`, which is business state and deliberately not part of the backlog total.
   - `outbox`, `notification_processing`, `parked_notifications` apply when notifications exist: when
     `notifications.mode=outbox`, or when rows exist for the tenant from an earlier configuration (then reported with a
     reason). Otherwise `NOT_APPLICABLE`. Synchronous mode therefore never shows a Kafka-derived figure.
   - `published_not_processed` is the PostgreSQL-side measure: PUBLISHED outbox rows without a processed marker in the
     consumer group. It includes parked ones. It is not Kafka lag, and is not named as such.
   - Parked notifications are attributed to a tenant through the claimed tenant the V9 guard verified against the
     outbox. Quarantined records could not be verified, belong to no tenant, and are not reported.
   - `by_recovery` always carries all five keys (`NOT_ENROLLED`, `SCHEDULED`, `LEASED`, `RECOVERED`,
     `MANUAL_REVIEW`) and sums to `parked_ever`.
   - **History is not alarm** (review correction 3): `parked_ever` counts every notification ever parked, including
     those since recovered; `unresolved` counts parked and not `RECOVERED` (not enrolled, scheduled, leased, manual
     review); `recovered` is resolved. `unresolved + recovered = parked_ever`. A dashboard alerts on `unresolved`.
   - **Retry is a recorded failure** (correction 2): `outbox.retrying` is a pending row with a recorded `last_error`,
     the predicate of `OutboxRepository.summary`. The claim counts the first attempt, so `attempts > 0` is not a retry.
     `leased` (a publisher holds it now) is exposed separately.
   - `not_provided`: worker liveness, Kafka consumer lag, throughput and history are always listed with their
     availability and reason; throughput and history are always `UNAVAILABLE` because nothing records them.
7. **The consumer group is configuration** (`ledgerflow.status.consumer-group`, default `ledgerflow.reconciliation.v1`).
   A test pins the default to the worker's `ConsumerSettings.DEFAULT_GROUP`.
8. **Exact money and times.** Amounts are decimal strings (exact beyond 2^53); timestamps are UTC RFC 3339. Counts are
   integers from SQL aggregates, never from summing floats.
9. **Deferred to 3D:** worker heartbeats and liveness, Kafka lag, Prometheus, Grafana, healthchecks, throughput and
   history. Adding any of them changes `not_provided` entries from `UNAVAILABLE` to `AVAILABLE`, an additive change.

## Consequences
- The front end can render a payment table, a drill-down and a processing panel without inventing anything, and can
  tell "none" from "not applicable" from "cannot know".
- Costs: filtered queries have bounded **result** sizes but not necessarily bounded **scan** costs: a selective filter
  on a large tenant can examine many of the tenant's rows to fill one page. Profiling the read queries on a large
  tenant, and adding indexes if it shows a need, is a **Stage 4 optimisation task**. The status reads aggregates over the tenant's own outbox and marker rows, like the dashboard.
- The status is per API instance configuration: if the API is synchronous but a worker deployment exists, the status
  still reports rows that exist (`EARLIER_NOTIFICATIONS` reason) rather than hiding them.

## Verification
See `docs/progress.md`, Stage 3B. The OpenAPI document is checked against the implemented routes by `ApiSurfaceIT`, and
its examples against real responses by `OpenApiExamplesIT`.
