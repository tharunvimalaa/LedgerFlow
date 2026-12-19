-- LedgerFlow database bootstrap (ADR-0008). Run by the bootstrap administrator (the container's
-- POSTGRES_USER superuser) with psql, once per database, before any migration:
--
--   psql -v ON_ERROR_STOP=1 -v migrator_password=... -v runtime_password=... -d ledgerflow -f bootstrap.sql
--
-- Idempotent, repairing and non-destructive: it creates or updates the two roles and states
-- their attributes, removes every membership, parameter grant, role setting, database, schema,
-- default and table privilege either role may have picked up, grants exactly what ADR-0008
-- allows, and hands ownership of objects the administrator or the runtime role created to the
-- migration role. It never drops or rewrites data.
-- Passwords are psql variables: never write real credentials into this file.
--
-- Roles:
--   bootstrap administrator  superuser; runs this script and nothing else
--   ledgerflow_migrator      owns the schema objects; Flyway runs as this role
--   ledgerflow_runtime       the application; privileges come only from migration GRANTs
\set ON_ERROR_STOP on
-- A refusal is an SQL error, so psql exits non-zero (3) under ON_ERROR_STOP; \quit cannot set an exit code.

\if :{?migrator_password}
\else
DO $$ BEGIN RAISE EXCEPTION 'bootstrap refused: pass -v migrator_password=...'; END $$;
\endif
\if :{?runtime_password}
\else
DO $$ BEGIN RAISE EXCEPTION 'bootstrap refused: pass -v runtime_password=...'; END $$;
\endif

DO $$
BEGIN
    IF NOT (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) THEN
        RAISE EXCEPTION 'bootstrap refused: % is not a superuser (the bootstrap administrator)', current_user;
    END IF;
    IF current_user IN ('ledgerflow_migrator', 'ledgerflow_runtime') THEN
        RAISE EXCEPTION 'bootstrap refused: run as the bootstrap administrator, not %', current_user;
    END IF;
END;
$$;

-- ---- roles (cluster-wide) ---------------------------------------------------------------------
SELECT 'CREATE ROLE ledgerflow_migrator' WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ledgerflow_migrator') \gexec
SELECT 'CREATE ROLE ledgerflow_runtime'  WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'ledgerflow_runtime') \gexec

-- Attributes are restated on every run, so a hand-modified role is put back.
SELECT format('ALTER ROLE ledgerflow_migrator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS INHERIT PASSWORD %L',
              :'migrator_password') \gexec
SELECT format('ALTER ROLE ledgerflow_runtime LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT PASSWORD %L',
              :'runtime_password') \gexec

-- Role-level settings could carry a parameter into every session (ALTER ROLE ... SET): none survive.
ALTER ROLE ledgerflow_migrator RESET ALL;
ALTER ROLE ledgerflow_runtime RESET ALL;
SELECT format('ALTER ROLE ledgerflow_migrator IN DATABASE %I RESET ALL', current_database()) \gexec
SELECT format('ALTER ROLE ledgerflow_runtime IN DATABASE %I RESET ALL', current_database()) \gexec

-- Neither role may gain privileges through membership in any other role (predefined roles such
-- as pg_write_all_data included). Each grant is revoked as its own grantor, with CASCADE so a
-- membership one role granted on to the other cannot block or outlive the revoke.
SELECT format('REVOKE %I FROM %I GRANTED BY %I CASCADE', g.rolname, m.rolname, gr.rolname)
  FROM pg_auth_members a
  JOIN pg_roles g ON g.oid = a.roleid
  JOIN pg_roles m ON m.oid = a.member
  JOIN pg_roles gr ON gr.oid = a.grantor
 WHERE m.rolname IN ('ledgerflow_migrator', 'ledgerflow_runtime') \gexec

-- Nor may either role set a superuser-only parameter (GRANT SET ON PARAMETER, PostgreSQL 15+).
SELECT format('REVOKE ALL ON PARAMETER %s FROM ledgerflow_migrator, ledgerflow_runtime', parname)
  FROM pg_parameter_acl \gexec

-- ---- this database ----------------------------------------------------------------------------
-- A runtime role that owns the database would hold every database privilege: hand it back.
SELECT format('ALTER DATABASE %I OWNER TO %I', current_database(), current_user)
  FROM pg_database d JOIN pg_roles r ON r.oid = d.datdba
 WHERE d.datname = current_database() AND r.rolname IN ('ledgerflow_migrator', 'ledgerflow_runtime') \gexec

-- Revoke everything first, so no earlier grant (TEMPORARY, CREATE, ...) survives a re-run.
SELECT format('REVOKE ALL ON DATABASE %I FROM PUBLIC, ledgerflow_migrator, ledgerflow_runtime', current_database()) \gexec
SELECT format('GRANT CONNECT, TEMPORARY ON DATABASE %I TO ledgerflow_migrator', current_database()) \gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO ledgerflow_runtime', current_database()) \gexec

-- Schemas the roles own (other than public) move to the migration role.
SELECT format('ALTER SCHEMA %I OWNER TO ledgerflow_migrator', n.nspname)
  FROM pg_namespace n JOIN pg_roles r ON r.oid = n.nspowner
 WHERE r.rolname = 'ledgerflow_runtime' \gexec

REVOKE ALL ON SCHEMA public FROM PUBLIC, ledgerflow_migrator, ledgerflow_runtime;
GRANT USAGE, CREATE ON SCHEMA public TO ledgerflow_migrator;
GRANT USAGE ON SCHEMA public TO ledgerflow_runtime;

-- No default privileges may hand future objects to the runtime role.
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I REVOKE ALL ON %s FROM ledgerflow_runtime', r.rolname, t.kind)
  FROM pg_roles r
 CROSS JOIN (VALUES ('TABLES'), ('SEQUENCES'), ('FUNCTIONS'), ('TYPES'), ('SCHEMAS')) AS t(kind)
 WHERE r.rolname IN (current_user, 'ledgerflow_migrator', 'ledgerflow_runtime') \gexec
SELECT format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA public REVOKE ALL ON %s FROM ledgerflow_runtime', r.rolname, t.kind)
  FROM pg_roles r
 CROSS JOIN (VALUES ('TABLES'), ('SEQUENCES'), ('FUNCTIONS'), ('TYPES')) AS t(kind)
 WHERE r.rolname IN (current_user, 'ledgerflow_migrator', 'ledgerflow_runtime') \gexec

-- Objects in public owned by the administrator (an existing volume migrated before ADR-0008) or
-- by the runtime role (which must own nothing) move to the migration role. Ownership change
-- only: no data is touched.
SELECT format('ALTER TABLE %I.%I OWNER TO ledgerflow_migrator', n.nspname, c.relname)
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_roles r ON r.oid = c.relowner
 WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
   AND r.rolname IN (current_user, 'ledgerflow_runtime') \gexec
SELECT format('ALTER SEQUENCE %I.%I OWNER TO ledgerflow_migrator', n.nspname, c.relname)
  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_roles r ON r.oid = c.relowner
 WHERE n.nspname = 'public' AND c.relkind = 'S'
   AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.objid = c.oid AND d.deptype IN ('a', 'i'))
   AND r.rolname IN (current_user, 'ledgerflow_runtime') \gexec
SELECT format('ALTER ROUTINE %s OWNER TO ledgerflow_migrator', p.oid::regprocedure)
  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace JOIN pg_roles r ON r.oid = p.proowner
 WHERE n.nspname = 'public' AND r.rolname IN (current_user, 'ledgerflow_runtime') \gexec
SELECT format('ALTER TYPE %I.%I OWNER TO ledgerflow_migrator', n.nspname, t.typname)
  FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace JOIN pg_roles r ON r.oid = t.typowner
 WHERE n.nspname = 'public' AND t.typtype IN ('d', 'e', 'c') AND t.typrelid = 0
   AND r.rolname IN (current_user, 'ledgerflow_runtime') \gexec

-- Table privileges: once V5 is applied, put back exactly the migration's grant list (which
-- first revokes everything on every relation, flyway_schema_history included). Before V5
-- there is nothing to grant: just make sure nothing was granted by hand.
SELECT 'REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC, ledgerflow_runtime'
 WHERE to_regprocedure('public.ledgerflow_apply_runtime_grants()') IS NULL \gexec
SELECT 'REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM PUBLIC, ledgerflow_runtime'
 WHERE to_regprocedure('public.ledgerflow_apply_runtime_grants()') IS NULL \gexec
SELECT 'SELECT public.ledgerflow_apply_runtime_grants()'
 WHERE to_regprocedure('public.ledgerflow_apply_runtime_grants()') IS NOT NULL \gexec
