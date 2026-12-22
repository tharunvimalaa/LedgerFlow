#!/bin/sh
# LedgerFlow application image entry point (Stage 3A, ADR-0024). One image, one role per container:
#   api | migrate | provision-topics | outbox-relay | reconciliation-worker | recovery-sweeper | recovery-worker
#   | kafka-lag-monitor (read-only consumer-lag exporter, Stage 3D.0)
# `exec` makes the JVM PID 1, so `docker stop` (SIGTERM) reaches the JVM's shutdown hooks directly.
set -eu

role=${1:-}
[ $# -gt 0 ] && shift
jars=/opt/ledgerflow
launcher=org.springframework.boot.loader.launch.PropertiesLauncher
# Heap as a share of the container's memory limit; fail fast (and get restarted) rather than limp on OOM.
java_opts=${LEDGERFLOW_JAVA_OPTS:--XX:MaxRAMPercentage=60 -XX:+ExitOnOutOfMemoryError}
# Every container has PID 1, so the services' "<role>-<pid>" default names would collide across replicas.
# The container hostname (its short id) is unique per container and stable across its restarts.
host=$(hostname)

worker() {
  # shellcheck disable=SC2086
  exec java $java_opts -cp "$jars/ledgerflow-worker.jar" -Dloader.main="$1" "$launcher"
}

case "$role" in
  api)
    # shellcheck disable=SC2086
    exec java $java_opts -jar "$jars/ledgerflow-api.jar" "$@" ;;
  migrate)
    worker dev.ledgerflow.worker.ops.DatabaseMigrationMain ;;
  provision-topics)
    worker dev.ledgerflow.worker.ops.TopicProvisioningMain ;;
  outbox-relay)
    export LEDGERFLOW_RELAY_NAME="${LEDGERFLOW_RELAY_NAME:-relay-$host}"
    worker dev.ledgerflow.worker.outbox.OutboxRelayMain ;;
  reconciliation-worker)
    export LEDGERFLOW_WORKER_NAME="${LEDGERFLOW_WORKER_NAME:-reconciler-$host}"
    worker dev.ledgerflow.worker.reconciliation.ReconciliationWorkerMain ;;
  recovery-sweeper)
    export LEDGERFLOW_SWEEPER_NAME="${LEDGERFLOW_SWEEPER_NAME:-sweeper-$host}"
    worker dev.ledgerflow.worker.sweeper.RecoverySweeperMain ;;
  recovery-worker)
    export LEDGERFLOW_RECOVERY_NAME="${LEDGERFLOW_RECOVERY_NAME:-recovery-$host}"
    worker dev.ledgerflow.worker.recovery.RecoveryWorkerMain ;;
  kafka-lag-monitor)
    worker dev.ledgerflow.worker.ops.ConsumerLagMonitor ;;
  health)
    exec java -Xmx16m -XX:TieredStopAtLevel=1 -XX:-UsePerfData -cp "$jars/tools" HealthProbe "$@" ;;
  *)
    echo "usage: ledgerflow api|migrate|provision-topics|outbox-relay|reconciliation-worker|recovery-sweeper|recovery-worker|kafka-lag-monitor|health URL" >&2
    exit 64 ;;
esac
