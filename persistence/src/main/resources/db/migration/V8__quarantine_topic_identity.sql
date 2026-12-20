-- Stage 2D.0: topic-incarnation-aware quarantine (ADR-0017).
-- Append-only: never edit this file once applied; add a new version instead.
--
-- V7 identified a quarantined record by (consumer group, topic NAME, partition, offset). Deleting and
-- recreating a topic restarts its offsets at 0, so a record of the new incarnation can arrive at
-- coordinates that already hold a quarantined record of the old one; V7 could only fail closed and stall
-- the partition (ADR-0015 section 6.1). From V8 on every quarantine row names the incarnation it belongs
-- to: the Kafka topic id (a UUID the broker assigns when a topic is created, never reused).
--
--   topic_id      the topic id the consumer verified with the broker for the partition assignment that
--                 delivered the record. Required for every row written from V8 on (CHECK ... NOT VALID:
--                 enforced on every new row, deliberately not validated against V7 rows).
--                 V7 rows keep NULL: their incarnation was never recorded and is NOT invented here.
--   uniqueness    one row per (group, topic, topic_id, partition, offset): two incarnations get two rows.
--                 V7 rows (topic_id NULL) keep their own uniqueness on the V7 coordinates (partial index),
--                 so nothing V7 guaranteed is lost. A new row never conflicts with a V7 row: a V7 record
--                 redelivered after the upgrade is stored again under its now-known incarnation (duplicate
--                 evidence, never lost or merged evidence).
--
-- No row is changed: the column is added without a default (no rewrite, no UPDATE, the V7 immutability
-- triggers are untouched). No grant changes: the runtime role's table-level SELECT, INSERT covers the new
-- column. Nothing here holds money.

ALTER TABLE consumer_quarantine ADD COLUMN topic_id uuid;

COMMENT ON COLUMN consumer_quarantine.topic_id IS
    'Kafka topic id of the incarnation that delivered the record (ADR-0017). NULL only for rows written under V7.';

-- Every new row names its incarnation. NOT VALID: PostgreSQL enforces it for every INSERT from now on but
-- does not check existing rows. Never run VALIDATE CONSTRAINT: V7 rows have no topic id, by design.
ALTER TABLE consumer_quarantine
    ADD CONSTRAINT consumer_quarantine_topic_id_required CHECK (topic_id IS NOT NULL) NOT VALID;

-- Kafka reserves the all-zero id ("no id") and ...0001 (the cluster metadata topic); neither names a
-- user topic, so neither may stand for an incarnation.
ALTER TABLE consumer_quarantine
    ADD CONSTRAINT consumer_quarantine_topic_id_assignable CHECK (
        topic_id IS NULL OR topic_id NOT IN ('00000000-0000-0000-0000-000000000000',
                                             '00000000-0000-0000-0000-000000000001'));

-- Replace V7's name-only coordinates key by the incarnation-aware key, keeping V7 rows unique as before.
ALTER TABLE consumer_quarantine DROP CONSTRAINT consumer_quarantine_coordinates_key;

ALTER TABLE consumer_quarantine
    ADD CONSTRAINT consumer_quarantine_incarnation_coordinates_key
        UNIQUE (consumer_group, topic, topic_id, kafka_partition, kafka_offset);

CREATE UNIQUE INDEX consumer_quarantine_v7_coordinates_key
    ON consumer_quarantine (consumer_group, topic, kafka_partition, kafka_offset)
    WHERE topic_id IS NULL;

COMMENT ON TABLE consumer_quarantine IS
    'Permanently invalid Kafka records (ADR-0015, ADR-0017), stored before their offset is acknowledged; '
    'one row per group, topic incarnation (topic_id) and coordinates.';
