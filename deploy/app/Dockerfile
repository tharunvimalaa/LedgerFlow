# LedgerFlow application image (Stage 3A, ADR-0024): the API jar and the worker jar, one role per container.
# Built from the repository root:  docker build -f deploy/app/Dockerfile -t ledgerflow-app:local .
# Multi-architecture: both base images publish linux/amd64 and linux/arm64, and the build runs natively on
# whichever the Docker host is. Pinned to the JDK the host builds use (Temurin 25.0.5.1+2, ADR-0001).
ARG JDK_IMAGE=eclipse-temurin:25.0.5.1_2-jdk-noble
ARG JRE_IMAGE=eclipse-temurin:25.0.5.1_2-jre-noble

FROM ${JDK_IMAGE} AS build
# The Maven wrapper (only-script) needs unzip: without it, it silently fetches the .tar.gz distribution instead,
# which then fails the pinned .zip SHA-256 (distributionSha256Sum). Build stage only; not in the runtime image.
RUN apt-get update \
 && apt-get install -y --no-install-recommends unzip \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
COPY domain/ domain/
COPY events/ events/
COPY persistence/ persistence/
COPY worker/ worker/
COPY api/ api/
COPY deploy/app/HealthProbe.java deploy/app/
# Tests are compiled but not run here: `./mvnw verify` on the host (with Docker) is the test gate.
# The Maven repository is a BuildKit cache, so rebuilds do not download again; it is not part of the image.
RUN --mount=type=cache,target=/root/.m2,id=ledgerflow-m2 \
    chmod +x mvnw \
 && ./mvnw -B -q -pl api,worker -am package -DskipTests \
 && mkdir -p /out/tools \
 && cp api/target/ledgerflow-api-*-SNAPSHOT.jar /out/ledgerflow-api.jar \
 && cp worker/target/ledgerflow-worker-*-SNAPSHOT.jar /out/ledgerflow-worker.jar \
 && javac --release 25 -d /out/tools deploy/app/HealthProbe.java

FROM ${JRE_IMAGE}
# A fixed unprivileged user; nothing in the image runs as root.
RUN groupadd --system --gid 10001 ledgerflow \
 && useradd --system --uid 10001 --gid ledgerflow --no-create-home --home-dir /nonexistent \
            --shell /usr/sbin/nologin ledgerflow \
 && install -d -m 0755 /opt/ledgerflow /opt/ledgerflow/tools
COPY --from=build --chown=root:root --chmod=0644 /out/ledgerflow-api.jar /out/ledgerflow-worker.jar /opt/ledgerflow/
COPY --from=build --chown=root:root /out/tools/ /opt/ledgerflow/tools/
COPY --chown=root:root --chmod=0755 deploy/app/ledgerflow-entrypoint.sh /usr/local/bin/ledgerflow
USER 10001:10001
WORKDIR /tmp
ENTRYPOINT ["/usr/local/bin/ledgerflow"]
LABEL org.opencontainers.image.title="ledgerflow-app" \
      org.opencontainers.image.description="LedgerFlow API and workers. Synthetic data only; local prototype." \
      org.opencontainers.image.licenses="NOASSERTION"
