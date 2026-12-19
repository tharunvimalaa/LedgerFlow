#!/usr/bin/env bash
# LedgerFlow role bootstrap for a FRESH volume (ADR-0008). The postgres image runs this once,
# as POSTGRES_USER, only while initialising an empty data directory; it never runs against an
# existing ledgerflow-pgdata volume. For an existing volume see infra/db/README.md.
set -euo pipefail

psql -X -q -v ON_ERROR_STOP=1 \
    --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    -v migrator_password="$LEDGERFLOW_MIGRATOR_PASSWORD" \
    -v runtime_password="$LEDGERFLOW_RUNTIME_PASSWORD" \
    -f /ledgerflow/bootstrap.sql
