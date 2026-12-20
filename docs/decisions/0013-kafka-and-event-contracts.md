# ADR-0013: Kafka infrastructure, event contracts and reliability settings

Date: 2026-12-19 · Status: accepted (Stage 2A review; four corrections applied, see "Corrections")

## Context
Stage 2 moves reconciliation to replicated workers. Kafka will carry notifications; PostgreSQL stays the only
authority for money (CLAUDE.md invariants, ADR-0006/0007). 2A adds the broker, the message contracts and the client
settings, and proves them on disposable brokers. It does **not** add the transactional outbox (2B) and changes no
ingestion or reconciliation behaviour, no migration (V1 to V5 untouched) and not the live database.

## Decisions

### 1. Kafka 4.4.0, KRaft, one broker
- **Version.** Apache Kafka **4.4.0** (released 2026-10-22; the downloads page lists 4.4.0, 4.3.2 and 4.2.2 as supported).
  Chosen because Spring Boot 4.2.1's dependency management pins `kafka-clients` **4.4.0**, so client and broker match and
  no version override is needed (CLAUDE.md: override only via ADR). 4.3.2 and 4.2.2 are also supported and remain the fallback.
  A `.0` minor is a newer line than 4.3.x; the single-broker, notification-only use limits the exposure, and moving to 4.4.x
  patches is a tag change.
- **Image.** `apache/kafka:4.4.0` (official Apache image; free). The manifest lists `linux/arm64`; the pulled image is
  `arm64`, 707 MB, digest `sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f` (recorded, not
  enforced: a tag can in principle be re-pointed). The tag lives in `infra/compose.yaml` and in
  `ledgerflow.kafka.image` (root `pom.xml`, used by Testcontainers); `EventsInfrastructureTest` fails if they differ.
- **KRaft, no ZooKeeper.** One node with `process.roles=broker,controller` (combined mode). Apache's KRaft documentation says combined
  mode "can be used in development environments, but it should be avoided in critical deployment environments"; that
  fits this local prototype. A real deployment would use dedicated controllers (three or more for redundancy).
- **Compose profile `distributed`**; the default (core) profile is PostgreSQL only and its configuration is unchanged
  (the `postgres` service block is unchanged in the diff, and starting Kafka left the running `ledgerflow-postgres`
  container's id and start time identical).
  `infra/kafka-up.sh` wraps `docker compose ... up -d --wait kafka kafka-init` and then **checks `kafka-init`'s exit status**:
  `up --wait` returns when the one-shot has started, and `docker wait` itself exits 0 whatever the code, so the script reads the
  code and fails unless it is 0.
- **Ports.** Host `127.0.0.1:59092` (override `LEDGERFLOW_KAFKA_PORT`), mapped to the container's `EXTERNAL` listener;
  advertised as `127.0.0.1:59092` so a host client is handed a reachable address. Containers use `kafka:9092`
  (`INTERNAL`); the controller listener (9093) is not published. 59092 was free (checked with `lsof` against every
  listening TCP port on the host before starting) and is not among the ports in ADR-0003's list.
- **Resource bounds.** Container limit 1 CPU and 1 GiB; JVM heap 256 to 512 MiB (observed ~350 MiB resident at idle).
  Logs rotate at 10 MB x 3. Disk growth is *limited by retention settings, not capped* (see "Retention is not a disk quota" in section 3), with 16 MiB
  segments and 8 partitions for the internal offsets topic (default 50). Docker Desktop's allocation (8 CPUs, 7.75 GiB) was not changed.
- **Explicit topics.** `auto.create.topics.enable=false`. The one-shot `kafka-init` service creates both topics with
  `--if-not-exists`; `TopicProvisioner` does the same from Java and verifies the partition count, **the replica count of every partition**
  and every contract setting (`checkLayout` is a pure function with unit tests, since a wrong replication factor cannot be
  produced on one broker).

### 2. Event contracts (full specification: [`docs/data-contracts.md`](../data-contracts.md))
- Two JSON message types, `invoice.created` on `ledger.invoice.v1` and `payment.received` on `ledger.payment.v1`, `schema_version` 1.
- **Notifications, not state.** A message carries `tenant_id`, the source-qualified reference, the authoritative record's id
  and its stored `payload_hash` (`record.hash`), plus `recorded_at`: the record's immutable persisted timestamp (`invoices.created_at` or `payment_ingest.received_at`). It carries no amounts,
  balances or statuses. A consumer reads those from PostgreSQL in its own transaction, so a stale or forged message cannot
  move money, and there is no second copy of financial state to keep consistent.
- **Message identity** is deterministic: name-based UUID over `(type, tenant, record id)`. A relay retry or a replay
  re-creates the same id. It is verified on receipt.
- **Invoice references on payments have three forms** (none, unqualified, fully source-qualified), mirroring `payment_ingest`
  (`invoice_source` never present without `invoice_ref`). The unqualified form is preserved as `{"source":null,"ref":...}`
  and is never given a guessed source; an absent claim is `null`.
- **Partition key** `tenant/source/ref`: the invoice reference for invoices and for payments that claim a *source-qualified* invoice, else the
  payment reference (blueprint section 5). Same key, same partition, in order, within a topic.
- **No cross-topic ordering is assumed** (blueprint section 3). Matching must not depend on which notification arrives first;
  PostgreSQL (pending payment, wake-up on invoice creation, sweeper) closes the gap as in 1D.
- **Integrity**: `payload_sha256` over the canonical text of all other fields (the existing `CanonicalText`, ADR-0006/0007).
  Corruption detection, not authentication.
- **Validation**: hand-written strict validation in `EventCodec`: unknown and duplicate fields, wrong JSON types, non-canonical
  values, size, topic/type, identity derivation, digest and key are all rejected with one of eleven permanent reasons.
- **Version handling**: `schema_version` is read first. An integer other than 1 is `UNSUPPORTED_VERSION` and its other fields
  are not judged. v1 is closed, so every field change is a new version, with consumers accepting N and N-1 during a rollout.
  Examples in the docs are parsed by a test, and golden vectors (computed independently in Python) pin the wire form, identity
  derivation and digest.
- **No JSON Schema file.** A second schema implementation next to the Java validator would drift, and the test-only
  dependency needed to check one is not managed by Spring Boot. Revisit if a non-Java consumer appears (Stage 6 Rust option).
- **Jackson** is the Spring-Boot-managed Jackson 3 (`tools.jackson`) parsing to a tree; no data binding, so no coercion.

### 3. Reliability settings (`KafkaClientConfigs`)
- **Producer**: `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection=5` (the idempotence
  maximum), `retries=Integer.MAX_VALUE` bounded by `delivery.timeout.ms=120000`, `request.timeout.ms=30000`. Byte-array
  serialisation, so `EventCodec` alone defines the format. The broker removes duplicates created by the producer's own
  retries within one producer session; it cannot remove an application re-send after a crash. Consumers must therefore
  still tolerate repeats.
- **Consumer groups.** `enable.auto.commit=false`, `auto.offset.reset=earliest`, `group.protocol=classic` (explicit, so a
  client default change cannot silently switch protocols; KIP-848's `consumer` protocol is a later option),
  `max.poll.records=100`, `max.poll.interval.ms=300000`, `session.timeout.ms=30000`. Planned group, from 2C:
  `ledgerflow.reconciliation.v1`, subscribing to both topics; replicas share it, so each partition has one owner at a time.
  A different group id (for example an analytics projector, Stage 5) reads independently.
- **Manual acknowledgment contract** (to be implemented by the 2C worker; `EventTransportIT` demonstrates the Kafka semantics):
  1. `poll`, then validate each record with `EventCodec.parse`;
  2. a contract violation is a *permanent* failure: **durably quarantine it in PostgreSQL (coordinates, raw bytes, reason)
     before acknowledging its offset**. If the quarantine write fails, **do not acknowledge**: back off and re-poll. Never
     acknowledge first and quarantine afterwards;
  3. otherwise verify the message against PostgreSQL (requirements below), run the PostgreSQL transaction for the record,
     keyed by its stable identity, and **commit it first**;
  4. only then `commitSync` the offset of that record **+ 1** per partition, contiguous (never past an unprocessed or failed
     record); on a database failure do not commit, back off (bounded) and re-poll;
  5. after a crash, rebalance or reset, everything after the last committed offset is redelivered, and must be harmless.
- **Consumer requirements for 2C to 2E** (specified in `docs/data-contracts.md`, "Consumer requirements"; **not implemented
  in 2A**): a message is a hint, never an instruction. A consumer must read the referenced record from PostgreSQL in its own
  transaction and verify, within the message's tenant only: the record exists with that id and tenant; its stored
  `payload_hash` equals `record.hash`; its stored references (source, reference, transport event id and the invoice claim's
  exact nullness) and `recorded_at` equal the message's. A not-yet-visible record is retried boundedly; a record with a
  different tenant, hash or reference is a permanent mismatch and is quarantined. **`payload_sha256` is not authentication**:
  anyone able to write to the topic can recompute it, so it must never be taken as proof that a message is genuine or that
  its record exists.
- **Partitions: 8 per topic.** Matches the blueprint's 1/2/4/8 worker scaling (every replica busy at each size, no idle consumer
  below 8) and costs little on one broker. Keys are `tenant/source/ref`, so one hot tenant still spreads across partitions
  (checked: 120 keys reach all 8). Raising the count later re-maps keys, so it is a deliberate change, not a tuning knob.
- **Retention and replay.** `cleanup.policy=delete`, `retention.ms` 7 days, `retention.bytes` 64 MiB per partition
  (2 topics x 8 x 64 MiB: about 1 GiB worst case), 16 MiB segments, `max.message.bytes` 4096. Replay = a new group id (starts at
  `earliest`) or `kafka-consumer-groups.sh --reset-offsets` on a stopped group, bounded by retention. Notifications older than
  retention, or a consumer lagging past `retention.bytes`, are gone from Kafka by design; the 2B/2C sweeper rebuilds them
  from PostgreSQL, which is why the message identity is derived from the record rather than assigned at publish time.
  Replay is safe because every consumer step is idempotent in PostgreSQL.
- **Retention is not a disk quota.** `retention.ms` and `retention.bytes` are *deletion triggers*, not limits. Kafka deletes
  whole closed segments on a periodic check (default every 5 minutes) and never the active segment, so a partition can hold
  more than `retention.bytes` (by up to one segment, 16 MiB) and more than 7 days of data; internal topics (offsets, transaction
  state) and broker logs are outside these settings; a producer can outrun the check. The 1 GiB figure is an expected
  order of magnitude for these tiny messages, not a guarantee, and the Docker volume has no size limit. Operators watch
  `docker system df -v` / the volume and stop or reset Kafka (its data is disposable) if it grows.
- **A single broker is not highly available.** One broker and one controller in one container on one laptop:
  stopping or crashing it halts all publishing and consuming until it returns; `replication.factor=1` and
  `min.insync.replicas=1` mean `acks=all` is acknowledged by the leader alone, so there is no replica to fail over to and
  losing the volume loses unconsumed messages. Kafka does not fsync each message by default, so an OS crash or power
  loss can lose recently acknowledged messages. None of this threatens money: PostgreSQL holds the facts and the
  outbox (2B) will keep unpublished notifications. A 3-broker experiment (factor 3, min ISR 2) remains the blueprint's
  separate, optional failure test.

### 4. Verification (disposable Testcontainers brokers, no PostgreSQL, no financial code)
`events/` has no dependency on `persistence` or `api`; its tests cannot reach the database. Unit tests (no Docker): the
codec, rejection reasons, golden vectors, key and partition functions, client settings, Compose/ADR drift and the
documented examples. Integration tests (`*IT`): broker readiness, topic specification and drift detection, publish and
receive of both types, stable routing across two producers, consumer-group splitting and independence, manual-acknowledgment
redelivery, rejection of invalid contracts without blocking, and a broker stop/start that keeps messages, topic
configuration and committed offsets. Counts and results are in `docs/progress.md`.

## Corrections applied at the 2A review
1. `recorded_at` replaces `occurred_at` and is defined as the persisted `invoices.created_at` / `payment_ingest.received_at`
   (the start of the writing transaction by default), not a commit time and not the payment's business `occurred_at`.
   Rebuilding a notification from the stored row yields identical bytes (tested).
2. The payment's invoice reference has three forms (absent, unqualified, qualified); unqualified is preserved without a
   guessed source and routes by the payment key. Round-trip and partition-key tests cover all three.
3. `TopicProvisioner` checks the replication factor of every partition; retention is documented as not a quota;
   `infra/kafka-up.sh` checks `kafka-init`'s exit status.
4. The consumer contract requires durable quarantine before acknowledgment (no acknowledgment if it fails) and verification
   against PostgreSQL, and states that the digest is not authentication. Golden vectors and examples were recomputed
   independently in Python.

## Consequences and limits
- New module `events` (Java 25, depends only on `domain`, Kafka clients and Jackson). Nothing in `api` or `persistence` uses it yet.
- `EventCodec` rejects ids and references the database could not hold; a future outbox must therefore build events from
  committed rows, not from request payloads.
- Authentication, TLS and ACLs are absent (loopback, PLAINTEXT, synthetic data). Not a production configuration.
- The combined controller/broker mode, the 4.4.0 `.0` line and the single replica are accepted for local development only.
- `kafka-init` uses `--if-not-exists`: it does not repair a topic whose settings were changed by hand. `TopicProvisioner.verify`
  detects such drift; fixing it is a manual `kafka-configs.sh --alter`.

## Alternatives considered
- Kafka 4.3.2 or 4.2.2: supported and fine, but clients 4.4.0 are what Spring Boot manages. Not chosen only for alignment.
- `apache/kafka-native` image (GraalVM native): published by Apache for the same versions, not evaluated here; the JVM image
  is what Testcontainers' `KafkaContainer` defaults to and what the Kafka documentation describes.
- Fat events (full amounts in the message): faster consumers, but a second copy of financial state and a path for a stale
  message to cause a wrong posting. Rejected for correctness.
- Key by tenant only: simple, but a hot tenant would pin one partition and cap parallelism at one worker.
- Confluent Schema Registry / Avro / Protobuf: heavier infrastructure; the blueprint starts with readable JSON and an optional
  later Protobuf benchmark.
