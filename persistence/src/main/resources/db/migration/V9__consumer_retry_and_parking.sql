-- Stage 2E.0: durable retry evidence and parking of notifications that cannot be processed (ADR-0019).
-- Append-only: never edit this file once applied; add a new version instead.
--
-- Three tables, append-only for everyone (no UPDATE, DELETE or TRUNCATE, not even for the owner):
--
--   consumer_failed_records        one row per Kafka record that failed at least once for a consumer group,
--                                  identified like a quarantined record: (group, topic, topic id = incarnation,
--                                  partition, offset). Holds the raw key and value bytes exactly as received
--                                  (nullness included) and the identity the message carried once it parsed
--                                  (event id, tenant, type, record id; the codec checked the event id's
--                                  derivation, PostgreSQL did not check that the record exists). Written once;
--                                  a later failure of a DIFFERENT record at the same coordinates is a collision
--                                  the consumer detects by exact byte comparison and refuses (fail closed).
--
--   consumer_retry_attempts        one row per failed processing attempt of such a record: a contiguous attempt
--                                  number (1, 2, 3, ... enforced here), the failure category, the SQLSTATE if
--                                  any, a fixed-template detail, the consumer's in-memory delivery attempt (for
--                                  evidence only) and the database time. The durable attempt count is what the
--                                  retry budgets use, so it survives restarts and rebalances.
--
--   consumer_parked_notifications  at most one row per failed record: the consumer stopped retrying it
--                                  automatically and acknowledged its offset AFTER this row committed. Only
--                                  categories that are about the record itself may be parked
--                                  (WAKE_INCOMPLETE, PROCESSING_FAILED); infrastructure failures and failures
--                                  before verification (VERIFICATION_FAILED) are never parked, and a missing
--                                  record ends in quarantine (V7). On insert the database checks that the
--                                  attempt count is the number of attempts stored, that the category is the
--                                  last attempt's, that the verified event identity (required) is the one the
--                                  record carried and names an existing record of the tenant, and that the
--                                  notification is not complete at that moment (no processed-event marker for
--                                  it in the group). That check does not stop a concurrent or later genuine
--                                  copy of the notification from completing afterwards: parking blocks nothing.
--
-- Parking is not reconciliation: nothing here writes or implies a processed-event marker (V7), and no
-- financial table is touched. The payment or invoice stays in its durable pending state, which the
-- recovery sweeper (ADR-0016) reads from PostgreSQL directly.
--
-- Nothing in V1 to V8 changes except the runtime grant list, which is replaced (CREATE OR REPLACE) and
-- re-applied, as V6 and V7 did.

-- ---------------------------------------------------------------------------------------------
-- Records that failed at least once
-- ---------------------------------------------------------------------------------------------
CREATE TABLE consumer_failed_records (
    id                  uuid        NOT NULL DEFAULT gen_random_uuid(),
    consumer_group      text        NOT NULL,
    topic               text        NOT NULL,
    topic_id            uuid        NOT NULL,
    kafka_partition     integer     NOT NULL,
    kafka_offset        bigint      NOT NULL,
    -- The record exactly as received; either may be absent (null key or tombstone).
    record_key          bytea,
    record_value        bytea,
    -- What the message said once it parsed (all four, or none). Unverified: no foreign key.
    claimed_event_id    uuid,
    claimed_tenant_id   text,
    claimed_event_type  text,
    claimed_record_id   uuid,
    first_failed_at     timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT consumer_failed_records_pkey PRIMARY KEY (id),
    CONSTRAINT consumer_failed_records_coordinates_key
        UNIQUE (consumer_group, topic, topic_id, kafka_partition, kafka_offset),
    CONSTRAINT consumer_failed_records_group_format CHECK (consumer_group ~ '^[a-z0-9][a-z0-9._-]{0,127}$'),
    CONSTRAINT consumer_failed_records_topic_format CHECK (topic ~ '^[A-Za-z0-9._-]{1,249}$'),
    -- Kafka reserves the all-zero id and ...0001 (the metadata topic): neither names a user topic.
    CONSTRAINT consumer_failed_records_topic_id_assignable CHECK (
        topic_id NOT IN ('00000000-0000-0000-0000-000000000000', '00000000-0000-0000-0000-000000000001')),
    CONSTRAINT consumer_failed_records_partition_valid CHECK (kafka_partition >= 0),
    CONSTRAINT consumer_failed_records_offset_valid CHECK (kafka_offset >= 0),
    CONSTRAINT consumer_failed_records_key_size CHECK (record_key IS NULL OR octet_length(record_key) <= 1048576),
    CONSTRAINT consumer_failed_records_value_size CHECK (record_value IS NULL OR octet_length(record_value) <= 1048576),
    CONSTRAINT consumer_failed_records_claim_complete CHECK (
        num_nulls(claimed_event_id, claimed_tenant_id, claimed_event_type, claimed_record_id) IN (0, 4)),
    CONSTRAINT consumer_failed_records_claimed_tenant_format CHECK (
        claimed_tenant_id IS NULL OR claimed_tenant_id ~ '^[a-z0-9][a-z0-9-]{0,62}$'),
    CONSTRAINT consumer_failed_records_claimed_type_valid CHECK (
        claimed_event_type IS NULL OR claimed_event_type IN ('invoice.created', 'payment.received'))
);

COMMENT ON TABLE consumer_failed_records IS
    'Kafka records that failed processing at least once for a consumer group (ADR-0019); raw bytes, '
    'one row per group, topic incarnation and coordinates.';

-- ---------------------------------------------------------------------------------------------
-- Failed attempts
-- ---------------------------------------------------------------------------------------------
CREATE TABLE consumer_retry_attempts (
    failed_record_id    uuid        NOT NULL REFERENCES consumer_failed_records (id),
    attempt_no          integer     NOT NULL,
    category            text        NOT NULL,
    sql_state           text,
    -- Bounded, printable ASCII, from fixed templates over verified tokens; never payloads or driver text.
    detail              text        NOT NULL,
    -- The consumer's in-memory delivery count for this offset (resets on restart or reassignment): evidence only.
    delivery_attempt    integer     NOT NULL,
    failed_at           timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT consumer_retry_attempts_pkey PRIMARY KEY (failed_record_id, attempt_no),
    CONSTRAINT consumer_retry_attempts_attempt_range CHECK (attempt_no BETWEEN 1 AND 100000),
    CONSTRAINT consumer_retry_attempts_category_valid CHECK (category IN (
        'INFRASTRUCTURE', 'RECORD_NOT_FOUND', 'VERIFICATION_FAILED', 'WAKE_INCOMPLETE', 'PROCESSING_FAILED')),
    CONSTRAINT consumer_retry_attempts_sql_state_format CHECK (sql_state IS NULL OR sql_state ~ '^[0-9A-Z]{5}$'),
    CONSTRAINT consumer_retry_attempts_detail_bounded CHECK (char_length(detail) BETWEEN 1 AND 500),
    CONSTRAINT consumer_retry_attempts_detail_printable CHECK (detail ~ '^[ -~]+$'),
    CONSTRAINT consumer_retry_attempts_delivery_attempt_valid CHECK (delivery_attempt >= 1)
);

COMMENT ON TABLE consumer_retry_attempts IS
    'Durable failed processing attempts per failed record (ADR-0019): contiguous attempt numbers, category, time.';

-- ---------------------------------------------------------------------------------------------
-- Parked notifications
-- ---------------------------------------------------------------------------------------------
CREATE TABLE consumer_parked_notifications (
    failed_record_id    uuid        NOT NULL REFERENCES consumer_failed_records (id),
    category            text        NOT NULL,
    -- The number of attempts stored when the notification was parked (checked on insert).
    attempts            integer     NOT NULL,
    -- The event id, verified against PostgreSQL before the failure (the record exists in the tenant and the
    -- message matches it). Required: an unverified claim is never parked. Checked on insert.
    verified_event_id   uuid,
    detail              text        NOT NULL,
    parked_at           timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT consumer_parked_notifications_pkey PRIMARY KEY (failed_record_id),
    CONSTRAINT consumer_parked_notifications_category_valid CHECK (category IN ('WAKE_INCOMPLETE', 'PROCESSING_FAILED')),
    CONSTRAINT consumer_parked_notifications_attempts_valid CHECK (attempts >= 1),
    CONSTRAINT consumer_parked_notifications_detail_bounded CHECK (char_length(detail) BETWEEN 1 AND 500),
    CONSTRAINT consumer_parked_notifications_detail_printable CHECK (detail ~ '^[ -~]+$')
);

COMMENT ON TABLE consumer_parked_notifications IS
    'Notifications the consumer stopped retrying and acknowledged only after this row committed (ADR-0019). '
    'Parked is NOT processed: no marker, no financial effect.';

CREATE INDEX consumer_parked_notifications_time_idx ON consumer_parked_notifications (parked_at, failed_record_id);

-- ---------------------------------------------------------------------------------------------
-- Insert guards
-- ---------------------------------------------------------------------------------------------
CREATE FUNCTION ledger_failed_record_before_insert() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.first_failed_at IS DISTINCT FROM now() THEN
        RAISE EXCEPTION 'failed record refused: first_failed_at is the database''s time'
            USING ERRCODE = 'check_violation', CONSTRAINT = 'consumer_failed_records_database_time';
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION ledger_retry_attempt_before_insert() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    v_next integer;
BEGIN
    IF NEW.failed_at IS DISTINCT FROM now() THEN
        RAISE EXCEPTION 'retry attempt refused: failed_at is the database''s time'
            USING ERRCODE = 'check_violation', CONSTRAINT = 'consumer_retry_attempts_database_time';
    END IF;
    -- Contiguous numbering: the next number after those visible now. Two concurrent writers that both
    -- compute the same number meet at the primary key; one of them must count again.
    SELECT coalesce(max(attempt_no), 0) + 1 INTO v_next
      FROM consumer_retry_attempts WHERE failed_record_id = NEW.failed_record_id;
    IF NEW.attempt_no IS DISTINCT FROM v_next THEN
        RAISE EXCEPTION 'retry attempt refused: attempt % of failed record % is not the next one (%)',
                NEW.attempt_no, NEW.failed_record_id, v_next
            USING ERRCODE = 'check_violation', CONSTRAINT = 'consumer_retry_attempts_contiguous';
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION ledger_parked_notification_before_insert() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    v_failed   record;
    v_count    integer;
    v_last     text;
    v_exists   boolean;
    v_problem  text;
BEGIN
    SELECT consumer_group, claimed_event_id, claimed_tenant_id, claimed_event_type, claimed_record_id
      INTO v_failed FROM consumer_failed_records WHERE id = NEW.failed_record_id;
    SELECT count(*) INTO v_count FROM consumer_retry_attempts WHERE failed_record_id = NEW.failed_record_id;
    SELECT category INTO v_last FROM consumer_retry_attempts
     WHERE failed_record_id = NEW.failed_record_id ORDER BY attempt_no DESC LIMIT 1;

    IF NEW.parked_at IS DISTINCT FROM now() THEN
        v_problem := 'parked_at is the database''s time';
    ELSIF v_count = 0 THEN
        v_problem := 'no failed attempt is stored for this record';
    ELSIF NEW.attempts IS DISTINCT FROM v_count THEN
        v_problem := format('attempts is %s but %s attempts are stored', NEW.attempts, v_count);
    ELSIF NEW.category IS DISTINCT FROM v_last THEN
        v_problem := format('category %s is not the last attempt''s (%s)', NEW.category, v_last);
    ELSIF v_failed.claimed_event_id IS NOT NULL AND EXISTS (
            SELECT 1 FROM consumer_processed_events m
             WHERE m.consumer_group = v_failed.consumer_group AND m.event_id = v_failed.claimed_event_id) THEN
        v_problem := 'the notification is already complete in this group (a processed-event marker exists)';
    ELSIF NEW.verified_event_id IS NULL THEN
        v_problem := 'no verified event identity: only a notification verified against PostgreSQL is parked';
    ELSE
        IF NEW.verified_event_id IS DISTINCT FROM v_failed.claimed_event_id THEN
            v_problem := 'verified_event_id is not the event id the record carried';
        ELSIF NEW.verified_event_id IS DISTINCT FROM ledger_event_id(v_failed.claimed_event_type,
                v_failed.claimed_tenant_id, v_failed.claimed_record_id) THEN
            v_problem := 'verified_event_id is not the derived identity of the record';
        ELSE
            IF v_failed.claimed_event_type = 'invoice.created' THEN
                SELECT EXISTS (SELECT 1 FROM invoices WHERE tenant_id = v_failed.claimed_tenant_id
                                  AND id = v_failed.claimed_record_id) INTO v_exists;
            ELSE
                SELECT EXISTS (SELECT 1 FROM payment_ingest WHERE tenant_id = v_failed.claimed_tenant_id
                                  AND id = v_failed.claimed_record_id) INTO v_exists;
            END IF;
            IF NOT v_exists THEN
                v_problem := 'verified_event_id names no record of the tenant';
            END IF;
        END IF;
    END IF;

    IF v_problem IS NOT NULL THEN
        RAISE EXCEPTION 'parked notification % refused: %', NEW.failed_record_id, v_problem
            USING ERRCODE = 'check_violation', CONSTRAINT = 'consumer_parked_notifications_matches_attempts';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER consumer_failed_records_database_time
    BEFORE INSERT ON consumer_failed_records
    FOR EACH ROW EXECUTE FUNCTION ledger_failed_record_before_insert();
CREATE TRIGGER consumer_retry_attempts_contiguous
    BEFORE INSERT ON consumer_retry_attempts
    FOR EACH ROW EXECUTE FUNCTION ledger_retry_attempt_before_insert();
CREATE TRIGGER consumer_parked_notifications_matches_attempts
    BEFORE INSERT ON consumer_parked_notifications
    FOR EACH ROW EXECUTE FUNCTION ledger_parked_notification_before_insert();

CREATE TRIGGER consumer_failed_records_immutable_row
    BEFORE UPDATE OR DELETE ON consumer_failed_records
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER consumer_failed_records_immutable_truncate
    BEFORE TRUNCATE ON consumer_failed_records
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER consumer_retry_attempts_immutable_row
    BEFORE UPDATE OR DELETE ON consumer_retry_attempts
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER consumer_retry_attempts_immutable_truncate
    BEFORE TRUNCATE ON consumer_retry_attempts
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER consumer_parked_notifications_immutable_row
    BEFORE UPDATE OR DELETE ON consumer_parked_notifications
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER consumer_parked_notifications_immutable_truncate
    BEFORE TRUNCATE ON consumer_parked_notifications
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();

-- ---------------------------------------------------------------------------------------------
-- Runtime privileges: V7's complete list plus the three new tables (SELECT and INSERT only).
-- Replaces the function so the bootstrap script re-applies the same list.
-- ---------------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION ledgerflow_apply_runtime_grants() RETURNS void
    LANGUAGE plpgsql AS $$
BEGIN
    REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC, ledgerflow_runtime;
    REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM PUBLIC, ledgerflow_runtime;

    GRANT SELECT, INSERT ON tenants, invoices, payments, payment_ingest, payment_ingest_conflicts, allocations,
                            journal_transactions, journal_lines, reconciliation_exceptions, outbox,
                            consumer_processed_events, consumer_quarantine,
                            consumer_failed_records, consumer_retry_attempts, consumer_parked_notifications
        TO ledgerflow_runtime;

    GRANT UPDATE (allocated_minor, status, version) ON invoices TO ledgerflow_runtime;
    GRANT UPDATE (unapplied_minor, status, reconciliation_state, version) ON payments TO ledgerflow_runtime;
    GRANT UPDATE (status, payment_id, journal_id, result_code) ON payment_ingest TO ledgerflow_runtime;
    GRANT UPDATE (sealed_at) ON journal_transactions TO ledgerflow_runtime;
    GRANT UPDATE (status, attempts, next_attempt_at, lease_token, lease_expires_at, last_error, published_at,
                  published_partition, published_offset) ON outbox TO ledgerflow_runtime;
END;
$$;

REVOKE ALL ON FUNCTION ledgerflow_apply_runtime_grants() FROM PUBLIC;

SELECT ledgerflow_apply_runtime_grants();
