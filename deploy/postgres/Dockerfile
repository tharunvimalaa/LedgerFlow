# LedgerFlow PostgreSQL image (Stage 3A, ADR-0024): the pinned official image with the role bootstrap baked in,
# instead of bind-mounted, so a fresh volume initialises the same way on every host (no host-path sharing, file
# permission or SELinux-label differences). These are the same two files infra/compose.yaml mounts.
# Built from the repository root. Keep the tag equal to ledgerflow.postgres.image in pom.xml.
ARG POSTGRES_IMAGE=postgres:18.7-trixie
FROM ${POSTGRES_IMAGE}
# Create the directory first: COPY --chmod would otherwise give a new parent directory the file's mode (no x bit).
RUN install -d -m 0755 /ledgerflow
COPY --chmod=0755 infra/db/initdb/10-ledgerflow-bootstrap.sh /docker-entrypoint-initdb.d/
COPY --chmod=0644 persistence/src/main/resources/db/bootstrap/bootstrap.sql /ledgerflow/bootstrap.sql
