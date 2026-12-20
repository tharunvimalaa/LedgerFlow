#!/bin/sh
# Starts the local Kafka broker (profile "distributed") and FAILS unless the topic-creation step exited 0.
# `docker compose up --wait` returns once kafka-init has started, not once it has succeeded, and `docker wait` exits 0
# whatever the container's exit code, so both are checked here explicitly. Touches only ledgerflow-kafka* containers.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
compose="docker compose -f $here/compose.yaml --profile distributed"
$compose up -d --wait kafka kafka-init
code=$(docker wait ledgerflow-kafka-init)
if [ "$code" != "0" ]; then
  echo "kafka-init exited with status $code; topics are NOT guaranteed. Logs:" >&2
  docker logs ledgerflow-kafka-init >&2 || true
  exit 1
fi
echo "kafka-init exited 0: ledger.invoice.v1 and ledger.payment.v1 exist (8 partitions, RF 1)."
