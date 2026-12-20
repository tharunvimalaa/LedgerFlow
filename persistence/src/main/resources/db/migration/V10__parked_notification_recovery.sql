-- Stage 2E.1: durable, leased recovery of parked notifications (ADR-0020).
-- Append-only: never edit this file once applied; add a new version instead.
--
-- V9's evidence (consumer_failed_records, consumer_retry_attempts, consumer_parked_notifications) is not changed,
-- not referenced by any new trigger on those tables, and stays immutable. Recovery is recorded beside it:
--
--   consumer_recovery_state   one MUTABLE row per parked notification under recovery: its status (SCHEDULED,
--                             LEASED, RECOVERED, MANUAL_REVIEW), the retry round and its business and
--                             infrastructure attempt counters, the next due time, the active lease (a unique
--                             database-generated token, its owner and a database-time expiry) and the last event.
--                             Every change is validated by a transition trigger (the state machine below), bumps
--                             `version` by exactly one, and cannot be deleted or truncated.
--
--   consumer_recovery_events  the append-only history: one row per state version, written by a trigger on
--                             consumer_recovery_state in the same statement, so a state change without its history
--                             row cannot commit. Immutable for everyone; an insert must equal the state row it
--                             describes.
--
-- State machine (event: from -> to):
--   ENROLLED            (new) -> SCHEDULED          a parked notification enters recovery, due now (or later)
--   CLAIMED             SCHEDULED (due) -> LEASED   or LEASED (lease EXPIRED) -> LEASED, with a new token
--   ATTEMPT_FAILED      LEASED -> SCHEDULED         exactly one counter +1: business (VERIFICATION_FAILED,
--                                                   WAKE_INCOMPLETE, PROCESSING_FAILED) or infrastructure
--   RELEASED            LEASED -> SCHEDULED         given back unattempted (shutdown); no counter changes
--   EXHAUSTED           LEASED -> MANUAL_REVIEW     the business budget is used up (business +1)
--   REJECTED            LEASED -> MANUAL_REVIEW     the stored notification no longer verifies (business +1)
--   RECOVERED           LEASED -> RECOVERED         terminal; ONLY if a processed-event marker for the parked
--                                                   notification's verified event id exists in its group
--   REDRIVE_REQUESTED   MANUAL_REVIEW -> SCHEDULED  by an operator: a new round, counters of the round at 0, due now
-- Nothing leaves RECOVERED. A lease that has not expired cannot be claimed again. Fencing of a stale lease holder
-- (its token no longer matches) is done by the worker's conditional updates; the database enforces which
-- transitions exist, not who makes them (as for the outbox, ADR-0014).

-- ---------------------------------------------------------------------------------------------
-- Migration guards
-- ---------------------------------------------------------------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ledgerflow_runtime') THEN
        RAISE EXCEPTION 'V10 refused: role ledgerflow_runtime does not exist (run the bootstrap script first)';
    END IF;
    IF to_regclass('public.consumer_parked_notifications') IS NULL
       OR to_regclass('public.consumer_processed_events') IS NULL THEN
        RAISE EXCEPTION 'V10 refused: the V7 and V9 consumer tables are missing';
    END IF;
END;
$$;

-- ---------------------------------------------------------------------------------------------
-- Recovery state
-- ---------------------------------------------------------------------------------------------
CREATE TABLE consumer_recovery_state (
    failed_record_id         uuid        NOT NULL REFERENCES consumer_parked_notifications (failed_record_id),
    -- The failed record's group (checked on insert): recovery writes markers in this group only.
    consumer_group           text        NOT NULL,
    status                   text        NOT NULL,
    budget_round             integer     NOT NULL,
    business_attempts        integer     NOT NULL,
    infrastructure_attempts  integer     NOT NULL,
    total_attempts           integer     NOT NULL,
    next_attempt_at          timestamptz NOT NULL,
    lease_token              uuid,
    lease_owner              text,
    lease_expires_at         timestamptz,
    completion               text,
    completed_at             timestamptz,
    last_event               text        NOT NULL,
    last_category            text,
    last_sql_state           text,
    -- Bounded, printable ASCII, fixed templates or an operator's reason; never payloads or driver text.
    last_detail              text        NOT NULL,
    last_actor               text        NOT NULL,
    version                  integer     NOT NULL,
    created_at               timestamptz NOT NULL DEFAULT now(),
    updated_at               timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT consumer_recovery_state_pkey PRIMARY KEY (failed_record_id),
    CONSTRAINT consumer_recovery_state_group_format CHECK (consumer_group ~ '^[a-z0-9][a-z0-9._-]{0,127}$'),
    CONSTRAINT consumer_recovery_state_status_valid CHECK (status IN ('SCHEDULED', 'LEASED', 'RECOVERED',
                                                                      'MANUAL_REVIEW')),
    CONSTRAINT consumer_recovery_state_counters_valid CHECK (
        budget_round BETWEEN 1 AND 1000 AND business_attempts BETWEEN 0 AND 1000
        AND infrastructure_attempts BETWEEN 0 AND 1000000 AND total_attempts BETWEEN 0 AND 10000000
        AND version BETWEEN 1 AND 100000000),
    CONSTRAINT consumer_recovery_state_lease_shape CHECK (
        (status = 'LEASED') = (lease_token IS NOT NULL)
        AND (lease_token IS NULL) = (lease_owner IS NULL)
        AND (lease_token IS NULL) = (lease_expires_at IS NULL)),
    CONSTRAINT consumer_recovery_state_completion_shape CHECK (
        (status = 'RECOVERED') = (completion IS NOT NULL)
        AND (completion IS NULL) = (completed_at IS NULL)
        AND (completion IS NULL OR completion IN ('PROCESSED', 'ALREADY_COMPLETE'))),
    CONSTRAINT consumer_recovery_state_event_valid CHECK (last_event IN ('ENROLLED', 'CLAIMED', 'ATTEMPT_FAILED',
        'RELEASED', 'EXHAUSTED', 'REJECTED', 'RECOVERED', 'REDRIVE_REQUESTED')),
    CONSTRAINT consumer_recovery_state_category_valid CHECK (last_category IS NULL OR last_category IN (
        'INFRASTRUCTURE', 'VERIFICATION_FAILED', 'WAKE_INCOMPLETE', 'PROCESSING_FAILED', 'REJECTED')),
    CONSTRAINT consumer_recovery_state_sql_state_format CHECK (last_sql_state IS NULL
                                                               OR last_sql_state ~ '^[0-9A-Z]{5}$'),
    CONSTRAINT consumer_recovery_state_detail_bounded CHECK (char_length(last_detail) BETWEEN 1 AND 500),
    CONSTRAINT consumer_recovery_state_detail_printable CHECK (last_detail ~ '^[ -~]+$'),
    CONSTRAINT consumer_recovery_state_actor_format CHECK (last_actor ~ '^[A-Za-z0-9][A-Za-z0-9:._@-]{0,127}$'),
    CONSTRAINT consumer_recovery_state_owner_format CHECK (lease_owner IS NULL
                                                           OR lease_owner ~ '^[A-Za-z0-9][A-Za-z0-9:._@-]{0,127}$')
);

COMMENT ON TABLE consumer_recovery_state IS
    'Recovery of parked notifications (ADR-0020): status, retry round, counters, due time and lease. Every change '
    'is a validated transition with its history row in consumer_recovery_events. V9 evidence is never changed.';

CREATE INDEX consumer_recovery_state_due_idx ON consumer_recovery_state (consumer_group, next_attempt_at, failed_record_id)
    WHERE status = 'SCHEDULED';
CREATE INDEX consumer_recovery_state_lease_idx ON consumer_recovery_state (consumer_group, lease_expires_at, failed_record_id)
    WHERE status = 'LEASED';
CREATE INDEX consumer_recovery_state_status_idx ON consumer_recovery_state (consumer_group, status, updated_at,
                                                                             failed_record_id);

-- ---------------------------------------------------------------------------------------------
-- Recovery history
-- ---------------------------------------------------------------------------------------------
CREATE TABLE consumer_recovery_events (
    failed_record_id         uuid        NOT NULL REFERENCES consumer_recovery_state (failed_record_id),
    -- The state version this row describes: 1, 2, 3, ... contiguous per record.
    seq                      integer     NOT NULL,
    event                    text        NOT NULL,
    from_status              text,
    to_status                text        NOT NULL,
    budget_round             integer     NOT NULL,
    business_attempts        integer     NOT NULL,
    infrastructure_attempts  integer     NOT NULL,
    total_attempts           integer     NOT NULL,
    category                 text,
    sql_state                text,
    detail                   text        NOT NULL,
    actor                    text        NOT NULL,
    lease_token              uuid,
    lease_expires_at         timestamptz,
    next_attempt_at          timestamptz NOT NULL,
    completion               text,
    recorded_at              timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT consumer_recovery_events_pkey PRIMARY KEY (failed_record_id, seq),
    CONSTRAINT consumer_recovery_events_seq_valid CHECK (seq >= 1),
    CONSTRAINT consumer_recovery_events_from_valid CHECK ((seq = 1) = (from_status IS NULL))
);

COMMENT ON TABLE consumer_recovery_events IS
    'Append-only history of consumer_recovery_state (ADR-0020): one row per state version, written by trigger.';

CREATE INDEX consumer_recovery_events_time_idx ON consumer_recovery_events (recorded_at, failed_record_id, seq);

-- ---------------------------------------------------------------------------------------------
-- Transition guard
-- ---------------------------------------------------------------------------------------------
CREATE FUNCTION ledger_recovery_state_guard() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    v_group     text;
    v_event     uuid;
    v_problem   text;
    v_business  boolean;
BEGIN
    IF TG_OP = 'INSERT' THEN
        SELECT f.consumer_group, p.verified_event_id INTO v_group, v_event
          FROM consumer_parked_notifications p JOIN consumer_failed_records f ON f.id = p.failed_record_id
         WHERE p.failed_record_id = NEW.failed_record_id;
        IF NOT FOUND THEN
            v_problem := 'no parked notification with this id';
        ELSIF NEW.consumer_group IS DISTINCT FROM v_group THEN
            v_problem := 'consumer_group is not the parked record''s group';
        ELSIF NEW.status <> 'SCHEDULED' OR NEW.last_event <> 'ENROLLED' THEN
            v_problem := 'a recovery starts SCHEDULED with event ENROLLED';
        ELSIF NEW.version <> 1 OR NEW.budget_round <> 1 OR NEW.business_attempts <> 0
              OR NEW.infrastructure_attempts <> 0 OR NEW.total_attempts <> 0 THEN
            v_problem := 'a recovery starts at version 1, round 1, with no attempt';
        ELSIF NEW.last_category IS NOT NULL OR NEW.last_sql_state IS NOT NULL THEN
            v_problem := 'a recovery starts without a failure';
        ELSIF NEW.created_at IS DISTINCT FROM now() OR NEW.updated_at IS DISTINCT FROM now()
              OR NEW.next_attempt_at < now() OR NEW.next_attempt_at > now() + interval '1 day' THEN
            v_problem := 'times are the database''s: created now, due between now and one day';
        END IF;
    ELSE
        v_business := NEW.last_category IN ('VERIFICATION_FAILED', 'WAKE_INCOMPLETE', 'PROCESSING_FAILED');
        IF NEW.failed_record_id IS DISTINCT FROM OLD.failed_record_id OR NEW.consumer_group IS DISTINCT FROM OLD.consumer_group
           OR NEW.created_at IS DISTINCT FROM OLD.created_at THEN
            v_problem := 'the identity of a recovery is immutable';
        ELSIF OLD.status = 'RECOVERED' THEN
            v_problem := 'a recovered notification is final';
        ELSIF NEW.version IS DISTINCT FROM OLD.version + 1 THEN
            v_problem := format('version must go from %s to %s', OLD.version, OLD.version + 1);
        ELSIF NEW.updated_at IS DISTINCT FROM now() THEN
            v_problem := 'updated_at is the database''s time';
        ELSIF NEW.last_event = 'CLAIMED' THEN
            IF NOT ((OLD.status = 'SCHEDULED' AND OLD.next_attempt_at <= now())
                    OR (OLD.status = 'LEASED' AND OLD.lease_expires_at <= now())) THEN
                v_problem := 'only a due SCHEDULED recovery or an EXPIRED lease can be claimed';
            ELSIF NEW.status <> 'LEASED' OR NEW.lease_token IS NOT DISTINCT FROM OLD.lease_token
                  OR NEW.lease_expires_at <= now() OR NEW.lease_expires_at > now() + interval '1 hour' THEN
                v_problem := 'a claim takes a new token and a lease of at most one hour in database time';
            ELSIF (NEW.budget_round, NEW.business_attempts, NEW.infrastructure_attempts, NEW.total_attempts,
                   NEW.next_attempt_at)
                  IS DISTINCT FROM (OLD.budget_round, OLD.business_attempts, OLD.infrastructure_attempts,
                                    OLD.total_attempts, OLD.next_attempt_at)
                  OR NEW.last_category IS NOT NULL OR NEW.last_sql_state IS NOT NULL THEN
                v_problem := 'a claim changes no counter';
            END IF;
        ELSIF OLD.status <> 'LEASED' AND NEW.last_event IN ('ATTEMPT_FAILED', 'RELEASED', 'EXHAUSTED', 'REJECTED',
                                                            'RECOVERED') THEN
            v_problem := format('%s requires a lease, the recovery is %s', NEW.last_event, OLD.status);
        ELSIF NEW.last_event IN ('ATTEMPT_FAILED', 'RELEASED', 'EXHAUSTED', 'REJECTED', 'RECOVERED')
              AND NEW.budget_round IS DISTINCT FROM OLD.budget_round THEN
            v_problem := 'only a redrive starts a new round';
        ELSIF NEW.last_event = 'ATTEMPT_FAILED' THEN
            IF NEW.status <> 'SCHEDULED' THEN
                v_problem := 'a failed attempt is SCHEDULED again';
            ELSIF NEW.next_attempt_at < now() OR NEW.next_attempt_at > now() + interval '1 day' THEN
                v_problem := 'a retry is due between now and one day (database time)';
            ELSIF NEW.total_attempts IS DISTINCT FROM OLD.total_attempts + 1 THEN
                v_problem := 'a failed attempt counts once';
            ELSIF NEW.last_category = 'INFRASTRUCTURE' THEN
                IF NEW.infrastructure_attempts IS DISTINCT FROM OLD.infrastructure_attempts + 1
                   OR NEW.business_attempts IS DISTINCT FROM OLD.business_attempts THEN
                    v_problem := 'an infrastructure failure counts as infrastructure only';
                END IF;
            ELSIF v_business THEN
                IF NEW.business_attempts IS DISTINCT FROM OLD.business_attempts + 1
                   OR NEW.infrastructure_attempts IS DISTINCT FROM OLD.infrastructure_attempts THEN
                    v_problem := 'a business failure counts as business only';
                END IF;
            ELSE
                v_problem := 'a failed attempt has a failure category';
            END IF;
        ELSIF NEW.last_event = 'RELEASED' THEN
            IF NEW.status <> 'SCHEDULED' OR NEW.next_attempt_at < now() OR NEW.next_attempt_at > now() + interval '1 day'
               OR (NEW.business_attempts, NEW.infrastructure_attempts, NEW.total_attempts)
                  IS DISTINCT FROM (OLD.business_attempts, OLD.infrastructure_attempts, OLD.total_attempts)
               OR NEW.last_category IS NOT NULL THEN
                v_problem := 'a release schedules again and counts nothing';
            END IF;
        ELSIF NEW.last_event IN ('EXHAUSTED', 'REJECTED') THEN
            IF NEW.status <> 'MANUAL_REVIEW' THEN
                v_problem := format('%s ends in MANUAL_REVIEW', NEW.last_event);
            ELSIF NEW.last_event = 'EXHAUSTED' AND NOT coalesce(v_business, false) THEN
                v_problem := 'only a business failure exhausts a budget';
            ELSIF NEW.last_event = 'REJECTED' AND NEW.last_category IS DISTINCT FROM 'REJECTED' THEN
                v_problem := 'a rejection has category REJECTED';
            ELSIF NEW.business_attempts IS DISTINCT FROM OLD.business_attempts + 1
                  OR NEW.infrastructure_attempts IS DISTINCT FROM OLD.infrastructure_attempts
                  OR NEW.total_attempts IS DISTINCT FROM OLD.total_attempts + 1 THEN
                v_problem := 'the last attempt counts as business';
            END IF;
        ELSIF NEW.last_event = 'RECOVERED' THEN
            SELECT p.verified_event_id INTO v_event
              FROM consumer_parked_notifications p WHERE p.failed_record_id = NEW.failed_record_id;
            IF NEW.status <> 'RECOVERED' OR NEW.completed_at IS DISTINCT FROM now() THEN
                v_problem := 'a recovery completes RECOVERED, at database time';
            ELSIF NEW.last_category IS NOT NULL OR NEW.last_sql_state IS NOT NULL THEN
                v_problem := 'a completion is not a failure';
            ELSIF (NEW.business_attempts, NEW.infrastructure_attempts, NEW.total_attempts)
                  IS DISTINCT FROM (OLD.business_attempts, OLD.infrastructure_attempts, OLD.total_attempts + 1) THEN
                v_problem := 'a completion counts one attempt';
            ELSIF NOT EXISTS (SELECT 1 FROM consumer_processed_events m
                               WHERE m.consumer_group = NEW.consumer_group AND m.event_id = v_event) THEN
                v_problem := 'no processed-event marker exists for the parked notification: it is not complete';
            END IF;
        ELSIF NEW.last_event = 'REDRIVE_REQUESTED' THEN
            IF OLD.status <> 'MANUAL_REVIEW' OR NEW.status <> 'SCHEDULED' THEN
                v_problem := 'only a recovery in MANUAL_REVIEW is redriven, to SCHEDULED';
            ELSIF NEW.budget_round IS DISTINCT FROM OLD.budget_round + 1 OR NEW.business_attempts <> 0
                  OR NEW.infrastructure_attempts <> 0 OR NEW.total_attempts IS DISTINCT FROM OLD.total_attempts THEN
                v_problem := 'a redrive starts the next round with its counters at 0, keeping the total';
            ELSIF NEW.next_attempt_at IS DISTINCT FROM now() THEN
                v_problem := 'a redrive is due now (database time)';
            ELSIF NEW.last_actor NOT LIKE 'operator:%' THEN
                v_problem := 'a redrive is requested by an operator';
            ELSIF NEW.last_category IS NOT NULL OR NEW.last_sql_state IS NOT NULL THEN
                v_problem := 'a redrive is not a failure';
            END IF;
        ELSE
            v_problem := format('%s is not a transition', NEW.last_event);
        END IF;
    END IF;

    IF v_problem IS NOT NULL THEN
        RAISE EXCEPTION 'recovery state % refused: %', NEW.failed_record_id, v_problem
            USING ERRCODE = 'check_violation', CONSTRAINT = 'consumer_recovery_state_transition';
    END IF;
    RETURN NEW;
END;
$$;

-- Every state version gets its history row in the same statement.
CREATE FUNCTION ledger_recovery_state_history() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO consumer_recovery_events (failed_record_id, seq, event, from_status, to_status, budget_round,
                                          business_attempts, infrastructure_attempts, total_attempts, category,
                                          sql_state, detail, actor, lease_token, lease_expires_at, next_attempt_at,
                                          completion)
    VALUES (NEW.failed_record_id, NEW.version, NEW.last_event, CASE WHEN TG_OP = 'UPDATE' THEN OLD.status END,
            NEW.status, NEW.budget_round, NEW.business_attempts, NEW.infrastructure_attempts, NEW.total_attempts,
            NEW.last_category, NEW.last_sql_state, NEW.last_detail, NEW.last_actor, NEW.lease_token,
            NEW.lease_expires_at, NEW.next_attempt_at, NEW.completion);
    RETURN NULL;
END;
$$;

-- A history row must describe the current state version exactly (only the trigger above can do that first).
CREATE FUNCTION ledger_recovery_event_before_insert() RETURNS trigger
    LANGUAGE plpgsql AS $$
DECLARE
    s consumer_recovery_state%ROWTYPE;
BEGIN
    SELECT * INTO s FROM consumer_recovery_state WHERE failed_record_id = NEW.failed_record_id;
    IF NOT FOUND OR NEW.recorded_at IS DISTINCT FROM now()
       OR (NEW.seq, NEW.event, NEW.to_status, NEW.budget_round, NEW.business_attempts, NEW.infrastructure_attempts,
           NEW.total_attempts, NEW.category, NEW.sql_state, NEW.detail, NEW.actor, NEW.lease_token,
           NEW.lease_expires_at, NEW.next_attempt_at, NEW.completion)
          IS DISTINCT FROM (s.version, s.last_event, s.status, s.budget_round, s.business_attempts,
                            s.infrastructure_attempts, s.total_attempts, s.last_category, s.last_sql_state,
                            s.last_detail, s.last_actor, s.lease_token, s.lease_expires_at, s.next_attempt_at,
                            s.completion) THEN
        RAISE EXCEPTION 'recovery event %/% refused: it is not the current state version', NEW.failed_record_id, NEW.seq
            USING ERRCODE = 'check_violation', CONSTRAINT = 'consumer_recovery_events_matches_state';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER consumer_recovery_state_transition
    BEFORE INSERT OR UPDATE ON consumer_recovery_state
    FOR EACH ROW EXECUTE FUNCTION ledger_recovery_state_guard();
CREATE TRIGGER consumer_recovery_state_history
    AFTER INSERT OR UPDATE ON consumer_recovery_state
    FOR EACH ROW EXECUTE FUNCTION ledger_recovery_state_history();
CREATE TRIGGER consumer_recovery_state_no_delete
    BEFORE DELETE ON consumer_recovery_state
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER consumer_recovery_state_no_truncate
    BEFORE TRUNCATE ON consumer_recovery_state
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER consumer_recovery_events_matches_state
    BEFORE INSERT ON consumer_recovery_events
    FOR EACH ROW EXECUTE FUNCTION ledger_recovery_event_before_insert();
CREATE TRIGGER consumer_recovery_events_immutable_row
    BEFORE UPDATE OR DELETE ON consumer_recovery_events
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
CREATE TRIGGER consumer_recovery_events_immutable_truncate
    BEFORE TRUNCATE ON consumer_recovery_events
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_mutation();

-- ---------------------------------------------------------------------------------------------
-- Runtime privileges: V9's complete list plus the two new tables. Recovery state: SELECT, INSERT and UPDATE of
-- the lifecycle columns only (never its identity, group or creation time; never DELETE or TRUNCATE). History:
-- SELECT and INSERT (the guard above admits only the row describing the current state version).
-- ---------------------------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION ledgerflow_apply_runtime_grants() RETURNS void
    LANGUAGE plpgsql AS $$
BEGIN
    REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC, ledgerflow_runtime;
    REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM PUBLIC, ledgerflow_runtime;

    GRANT SELECT, INSERT ON tenants, invoices, payments, payment_ingest, payment_ingest_conflicts, allocations,
                            journal_transactions, journal_lines, reconciliation_exceptions, outbox,
                            consumer_processed_events, consumer_quarantine,
                            consumer_failed_records, consumer_retry_attempts, consumer_parked_notifications,
                            consumer_recovery_state, consumer_recovery_events
        TO ledgerflow_runtime;

    GRANT UPDATE (allocated_minor, status, version) ON invoices TO ledgerflow_runtime;
    GRANT UPDATE (unapplied_minor, status, reconciliation_state, version) ON payments TO ledgerflow_runtime;
    GRANT UPDATE (status, payment_id, journal_id, result_code) ON payment_ingest TO ledgerflow_runtime;
    GRANT UPDATE (sealed_at) ON journal_transactions TO ledgerflow_runtime;
    GRANT UPDATE (status, attempts, next_attempt_at, lease_token, lease_expires_at, last_error, published_at,
                  published_partition, published_offset) ON outbox TO ledgerflow_runtime;
    GRANT UPDATE (status, budget_round, business_attempts, infrastructure_attempts, total_attempts, next_attempt_at,
                  lease_token, lease_owner, lease_expires_at, completion, completed_at, last_event, last_category,
                  last_sql_state, last_detail, last_actor, version, updated_at)
        ON consumer_recovery_state TO ledgerflow_runtime;
END;
$$;

REVOKE ALL ON FUNCTION ledgerflow_apply_runtime_grants() FROM PUBLIC;

SELECT ledgerflow_apply_runtime_grants();
