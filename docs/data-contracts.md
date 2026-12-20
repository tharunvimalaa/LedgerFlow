# Event data contracts (version 1)

Status: Stage 2A contract; Stage 2B producer; Stage 2C.0 consumer. Decision records: [ADR-0013](decisions/0013-kafka-and-event-contracts.md)
(contract), [ADR-0014](decisions/0014-transactional-outbox-and-publisher-leases.md) (outbox and relay). Code: the
`events/` module (`EventCodec`, `LedgerEvent`, `LedgerTopics`). Since 2B these messages are produced, when the opt-in
`NotificationMode.OUTBOX` is selected, by the transactional outbox (V6, `OutboxRepository`) and published by the relay
(`worker/`, `OutboxPublisher`). Since 2C.0 the reconciliation worker (`worker/`, `ReconciliationWorker`, group
`ledgerflow.reconciliation.v1`, [ADR-0015](decisions/0015-reconciliation-consumer-and-processing-state.md)) consumes
them and implements every requirement in "Consumer requirements" below.

**Which records are announced (2B).** Exactly one `invoice.created` per newly created invoice, and exactly one
`payment.received` per new `payment_ingest` row resolved `PROCESSED` or `DUPLICATE_PAYMENT`, written in the same
PostgreSQL transaction as the record. Replays, `PAYMENT_CONFLICT` and `EVENT_CONFLICT` deliveries, records written
before V6 and records written with `NotificationMode.NONE` are never announced. The stored payload is the exact Kafka
value, so every (re)publication of a notification carries identical bytes. Publication order is not guaranteed, even
for one key (retries, crashes, several relays).

A Kafka message is a **notification that an authoritative PostgreSQL record exists**. It carries references and
the record's own hash, never amounts, balances or statuses. A consumer reads the financial facts from PostgreSQL,
inside its own transaction. If a message is lost, duplicated, reordered or malformed, PostgreSQL is still correct.

## Topics

| Topic | Message type | Key | Partitions |
|---|---|---|---|
| `ledger.invoice.v1` | `invoice.created` | `tenant/source/invoice_ref` | 8 |
| `ledger.payment.v1` | `payment.received` | `tenant/invoice_source/invoice_ref` only if the payment names a **source-qualified** invoice; otherwise (no reference, or an unqualified one) `tenant/source/payment_ref` | 8 |

`.v1` is the contract generation of the topic. The `schema_version` field is the version of one message. A topic's
generation changes only for an incompatible change that cannot be negotiated per message (then a new topic is created
and the old one drained). `ledger.reconciled.v1` and `ledger.exception.v1` of the blueprint are not part of 2A.

## Envelope and payloads

Wire format: one UTF-8 JSON object, at most 4096 bytes, fixed field order, no whitespace (byte-for-byte
deterministic). Every field is required. Unknown fields, duplicate keys and trailing content are rejected.

| Field | Type | Meaning |
|---|---|---|
| `schema_version` | integer | `1`. Anything else is `UNSUPPORTED_VERSION`; a later version is not judged by v1 rules. |
| `type` | string | `invoice.created` or `payment.received`. Must match the topic. |
| `event_id` | UUID (lower case) | **Message identity.** Derived, see below. |
| `tenant_id` | string | Same pattern as `tenants.id`. Every message is tenant-scoped. |
| `recorded_at` | string | The record's immutable persisted timestamp: `invoices.created_at` (invoice.created) or `payment_ingest.received_at` (payment.received). UTC, exactly six fractional digits (PostgreSQL `timestamptz` precision). **Not an exact commit time**: both columns default to `now()`, the start of the writing transaction, so the real commit can be later. Not the payment's business time (`occurred_at` in the payment event), not the publish time. Because it is read from the stored row, rebuilding a notification yields identical bytes. |
| `record.id` | UUID | Primary key of the authoritative row: `invoices.id` or `payment_ingest.id`. |
| `record.hash` | 64 lower-case hex | The row's stored `payload_hash`. It pins *which content* the message refers to. |
| `invoice` | `{source, ref}` | invoice.created: the invoice's source-qualified identity (`invoices` unique key). payment.received: the payment's *claimed* invoice, in one of three forms (below), or `null`. |
| `payment` | `{source, ref, transport_event_id}` | payment.received only. `ref` is `payment_ref`; `transport_event_id` is `payment_ingest.event_id`. |
| `payload_sha256` | 64 lower-case hex | Integrity digest, see below. |

`source` and `ref` use exactly the patterns of the database CHECK constraints (`Identifiers`), so a value the
database could not hold cannot appear in a message, and none of them can contain `/`.

### invoice.created, topic `ledger.invoice.v1`

```json valid-invoice-created
{"schema_version":1,"type":"invoice.created","event_id":"174eb5dd-a758-843a-ac02-c29e307b70dd","tenant_id":"demo-tenant","recorded_at":"2026-01-01T10:00:00.123456Z","record":{"id":"0198a000-0000-7000-8000-000000000001","hash":"57d7fa1da18641367ee9bc97ee88816e9c9269c9480c5deddbaa200d426b7308"},"invoice":{"source":"ledgersim","ref":"inv-000001"},"payload_sha256":"a9af42778c2affc4ce3a99620316459a43be4cdebfc50d0c276a9d3867e98c01"}
```

Kafka key: `demo-tenant/ledgersim/inv-000001`

### payment.received, topic `ledger.payment.v1`: the three invoice-reference forms

`payment_ingest` stores `invoice_source` and `invoice_ref`, both nullable, with a source never present without a
reference. So a payment names its invoice in exactly one of three ways, and the notification preserves which:

| Stored | `invoice` on the wire | Treated as | Partition key |
|---|---|---|---|
| neither | `null` | no claim | payment key |
| `invoice_ref` only | `{"source":null,"ref":"..."}` | **unqualified**: preserved as received; the source is never guessed (not from the payment's source, not from anything else) | payment key |
| both | `{"source":"...","ref":"..."}` | fully qualified invoice identity | invoice key |

An unqualified reference is not an identity, so it must not route as if it were one; it falls back to the stable payment
key. The explicit `"source":null` is required (a missing `source` key is `MISSING_FIELD`): absent and unqualified are
different statements.

Fully qualified:

```json valid-payment-received-qualified
{"schema_version":1,"type":"payment.received","event_id":"9c1a52cf-5c77-8176-a559-fb61afb91b68","tenant_id":"demo-tenant","recorded_at":"2026-01-01T10:05:00.000000Z","record":{"id":"0198a000-0000-7000-8000-000000000011","hash":"5f4f8c4acd441b18a98cc6c9124360dc702d21b3f8ac096b9b0b684a7854e34a"},"payment":{"source":"ledgersim","ref":"pay-000001","transport_event_id":"evt-000001"},"invoice":{"source":"ledgersim","ref":"inv-000001"},"payload_sha256":"657344893f06b013ee2a70ca99013f54c9271aab27c487753fed96decc269f61"}
```

Kafka key: `demo-tenant/ledgersim/inv-000001`

Unqualified:

```json valid-payment-received-unqualified
{"schema_version":1,"type":"payment.received","event_id":"88fe7c83-f2da-8521-be18-a5b810e27472","tenant_id":"demo-tenant","recorded_at":"2026-01-01T10:05:00.000000Z","record":{"id":"0198a000-0000-7000-8000-000000000012","hash":"9664bfbeefd30cfb7f28725d45438c2ae672285baa7bbe7c78672078e7bcb545"},"payment":{"source":"ledgersim","ref":"pay-000002","transport_event_id":"evt-000002"},"invoice":{"source":null,"ref":"inv-000001"},"payload_sha256":"181ceefaf9da8ece612a60be0e0cac6e45298c647bebb8f83ee620b8b9574fec"}
```

Kafka key: `demo-tenant/ledgersim/pay-000002`

No invoice reference:

```json valid-payment-received-no-invoice
{"schema_version":1,"type":"payment.received","event_id":"72f82cab-8da4-8ef5-8c91-c9ccb1d7dd9f","tenant_id":"demo-tenant","recorded_at":"2026-01-01T10:05:00.000000Z","record":{"id":"0198a000-0000-7000-8000-000000000013","hash":"a93dd0633b76ff8556c6773caf6c163833b222743c5f2e37f1826444bd2867cb"},"payment":{"source":"ledgersim","ref":"pay-000003","transport_event_id":"evt-000003"},"invoice":null,"payload_sha256":"e028bbe47ebcea1f03c4d5c257eb109e1f2a3a20e0b4ccd9ea040303766c98ce"}
```

Kafka key: `demo-tenant/ledgersim/pay-000003`

All four examples above are parsed by `EventsInfrastructureTest`, so this document cannot drift from the code. Their
digests were computed with an independent Python implementation, not the Java code. Since 2B a third, SQL
implementation (V6 `ledger_event_payload`) reproduces each of them byte for byte (`OutboxPayloadIT`), and the outbox
stores a payload only if it is exactly what that SQL builds from the record.

## Identity

- **Message identity** `event_id` is a name-based UUID (version nibble 8): the first 128 bits of SHA-256 over the canonical
  text of `(type, tenant_id, record.id)`, with the RFC 4122 variant bits. The same record always yields the same id,
  so a retry by the outbox relay, a replay or a rebuild produces *the same message identity*. A consumer
  verifies the derivation (`IDENTITY_MISMATCH`), so an id cannot be chosen freely.
- **Aggregate references are source-qualified**: always `(source, ref)` inside a tenant, never a bare reference.
  `invoice.created` identifies the invoice by `invoices (tenant_id, source, external_ref)`. `payment.received`
  identifies the payment by `payments (tenant_id, source, payment_ref)` and the claimed invoice by
  `(invoice_source, invoice_ref)`, the same qualified pair stored in `payment_ingest`.
- **Business identity is not message identity.** One business payment delivered twice under two transport event ids is
  two `payment_ingest` rows and so two messages with two `event_id`s. Deduplicating the *financial effect* is the job
  of the database unique keys, never of Kafka or of `event_id`.

## Partition key

`tenant_id/source/ref` (UTF-8). The Java producer picks `murmur2(key) mod partitions`, which `PartitionKeys.partitionFor`
reproduces for tests.

- invoice.created: the invoice's reference.
- payment.received: the claimed invoice's reference **only when it is source-qualified**, otherwise the payment's own reference (including when the reference is unqualified).
- Consequence: all notifications about one invoice, and every payment claiming it, share a key and so a partition
  *within each topic*. Per-key order inside one partition is the only ordering Kafka provides here.
- **No ordering across topics is assumed.** `ledger.invoice.v1` and `ledger.payment.v1` are independent logs. An
  invoice's notification can arrive after a payment's notification, or not at all in time. Reconciliation resolves this
  with PostgreSQL (pending payments, the wake-up and the sweeper), exactly as in the synchronous baseline.
- The key is validated against the content on receipt (`KEY_MISMATCH`), because a wrong key silently breaks per-key order.
- Raising the partition count later re-maps keys: a new count needs a drained topic or a new topic generation.

## Integrity

`payload_sha256` is SHA-256 over the canonical text (`CanonicalText`, the same builder as ADR-0006/0007 hashes) of
every other field, in a fixed order, with length-prefixed values. It detects corruption and accidental edits of any field
and binds `event_id`, tenant, record id and record hash together. It is **not** authentication: anyone who can write to
the topic can compute it. **A consumer must never treat a valid digest as proof that a message is genuine or that the
record it names exists**; see "Consumer requirements" below. Authenticity is out of scope (loopback, plaintext, no ACLs,
synthetic data).

## Validation, versions and incompatible messages

`EventCodec.parse(expectedType, key, value)` returns a typed event or throws `EventContractException` with one reason:

| Reason | Cause |
|---|---|
| `TOO_LARGE`, `MALFORMED_JSON` | Over 4096 bytes; not one JSON object; duplicate keys; trailing content; empty value. |
| `UNSUPPORTED_VERSION` | `schema_version` is an integer other than 1. Checked before any other field. |
| `MISSING_FIELD`, `UNKNOWN_FIELD`, `INVALID_FIELD` | Shape or format violation. Never coerced (`"1"` or `1.0` is not `1`). |
| `UNKNOWN_TYPE`, `WRONG_TOPIC_TYPE` | Type not in this contract, or not the type of this topic. |
| `IDENTITY_MISMATCH` | `event_id` is not the derived identity. |
| `INTEGRITY_MISMATCH` | `payload_sha256` does not match the content. |
| `KEY_MISMATCH` | Record key is absent or is not the contract partition key. |

**Every reason is permanent.** The same bytes cannot succeed on redelivery, so a consumer must never retry one in place.
It must **durably quarantine** the message (topic, partition, offset, raw key and value, reason, time) and only then
acknowledge the offset and move on, so one bad message never blocks a partition (the skipping is proven by
`EventTransportIT`; the durable store is V7 `consumer_quarantine`, since 2C.0). **If the quarantine write fails, the offset
must not be acknowledged**: the message is polled again, so an invalid message is never silently lost.

**Evolution.** Version 1 is closed (unknown fields rejected), so every change to the fields or to the canonical text is a
new `schema_version`. A consumer rolling out version 2 must accept 1 and 2 until the topic holds no version 1 within
its retention; a producer must not emit version 2 until every consumer group accepts it. A consumer that meets a version it
does not know rejects it as `UNSUPPORTED_VERSION` and, for now, stops treating it as v1 data. The golden vectors in
`EventCodecTest` pin the wire form, the identity derivation and the digest; changing any of them is a new version.

## Delivery, redelivery and duplicates

Delivery is **at least once**. A message can be delivered again when:
- the producer re-sends after an ambiguous failure or a crash between the broker acknowledgment and the outbox update
  (the idempotent producer only removes duplicates caused by its own internal retries within a session);
- a consumer crashes or rebalances after processing but before committing its offset;
- an operator resets a group's offsets to replay.

All of these re-deliver the same `event_id` (and identical bytes). A consumer therefore must (a) treat a repeat as normal,
(b) never let a repeat cause a second financial effect, which is enforced by PostgreSQL keys and atomic writes and not by
remembering `event_id` in memory or Kafka, and (c) re-read the record from PostgreSQL rather than trust the message.
If `record.hash` differs from the stored `payload_hash` the message is stale or wrong: do not act on its contents.

## Consumer requirements (binding on phases 2C to 2E; implemented by the 2C.0 reconciliation worker)

Every Kafka consumer of these topics, starting with the reconciliation workers, must satisfy all of the following. They are
requirements for later phases, recorded here so that 2A's contract is not read as permission to trust the message.

1. **Quarantine before acknowledgment.** A permanently invalid message (any `EventContractException`, or any failure of
   requirement 3 that cannot succeed on retry) is written durably to a quarantine store in PostgreSQL, with its coordinates,
   raw bytes and reason, **before** its offset is acknowledged. If that write fails, do not acknowledge: back off and
   re-poll. Acknowledging first would make a crash lose the evidence.
2. **A message is a hint, never an instruction.** Never act on the message's contents alone. Read the referenced record
   from PostgreSQL inside the consumer's own transaction.
3. **Verify against PostgreSQL**, in the tenant named by the message and no other:
   - the record exists: `invoices.id` or `payment_ingest.id` equal to `record.id` **and** `tenant_id` equal to `tenant_id`
     (a record id from another tenant is a mismatch, never a match);
   - the stored `payload_hash` equals `record.hash`;
   - the stored references equal the message's: for an invoice `(source, external_ref)`; for a payment `payment_ref`,
     `source`, `event_id` (= `transport_event_id`) and the stored `invoice_source`/`invoice_ref` (including their nullness:
     an unqualified or absent claim must not become qualified);
   - the stored `recorded_at` column equals `recorded_at`.
   A record that does not exist **yet** is not permanently invalid (a replica or a lagging reader may not see it): retry it
   boundedly, and only then quarantine. A record that exists with a different hash, tenant or reference is a permanent
   mismatch: quarantine.
4. **The digest is not authentication.** `payload_sha256` is recomputable by anyone who can write to the topic. It detects
   corruption only. Authenticity rests on requirement 3 (the database is authoritative) and, in a real deployment, on broker
   authentication and ACLs, which this local prototype does not have.
5. **Idempotent and at-least-once safe.** A redelivered message must not cause a second financial effect; that is enforced by
   PostgreSQL unique keys and atomic transactions, never by remembering `event_id`.
6. **Acknowledge only after the PostgreSQL transaction (or the quarantine write) has committed**, per the contract in ADR-0013.
7. **No cross-topic ordering.** An invoice notification may follow the payment notification that names it, or not arrive in
   time; reconciliation must not depend on arrival order.

**How 2C.0 meets them** (ADR-0015): (1) `consumer_quarantine` (V7) is written in its own transaction before the offset
is committed; a failed write is not acknowledged. (2, 3) `NotificationProcessor` reads the record by `(tenant_id, id)`
only, rebuilds the notification from the stored row and requires field-for-field equality (hash, references,
transport id, the claim's exact form, `recorded_at`); a missing record is retried for a bounded number of deliveries
and then quarantined as `RECORD_NOT_FOUND` (another tenant's record ends the same way), a mismatch is `RECORD_MISMATCH`,
a `CONFLICT` delivery is `RECORD_NOT_ELIGIBLE`. (4) The digest is checked by the codec and never trusted beyond that.
(5) Effects are de-duplicated by the Stage 1 unique keys; the processed-event marker (`consumer_processed_events`,
keyed by consumer group and `event_id`) is written in the same transaction as a payment's reconciliation and lets
redeliveries skip work, but it is not what prevents a second effect. (6) Offsets are committed with `commitSync`,
contiguously per partition, after the transaction or quarantine has committed. (7) Payments processed before their
invoice wait (`AWAITING_INVOICE`) and are woken by issuance or by the invoice notification, whose marker the database
refuses while any payment still waits.

**Since 2D.0** (ADR-0017): (1) quarantine rows are keyed per topic incarnation (`topic_id`, the Kafka topic id,
V8), so a recreated topic's records get their own evidence; rows written under V7 keep `topic_id` NULL. (6) The
committed offset is the end of the contiguous handled prefix, moved over offset gaps (transaction markers,
compaction) but never past a failed record. A failed commit stays pending and is retried while the partition is
owned, and a lost partition is never committed. Commit metadata names the topic id; only an offset stamped with
the current incarnation is trusted, and any other (another incarnation, unstamped, none) replays from the earliest
retained offset. Committed offsets never decrease within one intact incarnation; a recreated topic starts a new
sequence. A same-incarnation regression halts the partition with the stamp `... halted=offset-regression`.
