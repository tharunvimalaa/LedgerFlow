#!/usr/bin/env bash
# Runs the LedgerFlow bootstrap (ADR-0008) against the RUNNING ledgerflow-postgres container,
# for a volume created before 1E.0. Non-destructive: it creates or repairs the roles and
# privileges and hands table ownership to ledgerflow_migrator; it never drops or rewrites data.
# Review persistence/src/main/resources/db/bootstrap/bootstrap.sql before running it.
#
# Usage (from repo root):  infra/db/bootstrap-existing-volume.sh
# Passwords come from the same variables the API reads (see .env.example).
set -euo pipefail

repo_root="$(cd "$(dirname "$0")/../.." && pwd)"
admin_user="${LEDGERFLOW_DB_ADMIN_USER:-ledgerflow}"

docker exec -i ledgerflow-postgres psql -X -q -v ON_ERROR_STOP=1 \
    --username "$admin_user" --dbname ledgerflow \
    -v migrator_password="${LEDGERFLOW_MIGRATION_PASSWORD:-ledgerflow-migrator-local-only}" \
    -v runtime_password="${LEDGERFLOW_DB_PASSWORD:-ledgerflow-runtime-local-only}" \
    -f - < "$repo_root/persistence/src/main/resources/db/bootstrap/bootstrap.sql"

echo "bootstrap applied; start the API to migrate as ledgerflow_migrator"
