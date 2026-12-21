# LedgerBench

Reusable constant-arrival-rate benchmark harness for LedgerFlow (Stage 1H.0; distributed system and pairing 2H.0,
[ADR-0023](../docs/decisions/0023-paired-synchronous-distributed-benchmark.md)). Standard-library Python 3.14, no install.
Methodology, metrics, limitations and the 1H.0 results: [`docs/benchmarking.md`](../docs/benchmarking.md).

```sh
export JAVA_HOME=$(/usr/libexec/java_home -v 25)        # Docker must be running
python3 -m ledgerbench run --events 1k --rate 100 --warmup 2 --duration 8 --label smoke --kind infrastructure-verification
python3 -m ledgerbench run --events 10k --rate 400 --warmup 5 --duration 20 --label rehearsal
python3 -m ledgerbench run --system distributed --replicas 2 --events 1k --rate 50 --warmup 4 --duration 12 \
    --label smoke-dist --kind infrastructure-verification      # async API + relay + Kafka + 2 workers, all disposable
python3 -m ledgerbench pair out/<sync-run>/result.json out/<dist-run>/result.json   # a fair pair? side by side
python3 -m ledgerbench resources        # leftovers of this harness only (containers, volumes, trial JVMs)
python3 -m ledgerbench cleanup --yes
python3 -W error::ResourceWarning -m unittest discover -s benchmarks/tests     # 106 tests, about 1 min, no Docker
```

`--system distributed` options: `--replicas`, `--recon-concurrency`, `--processing-threads`, `--worker-xms/-xmx`,
`--kafka-cpus/-memory`, `--sweeper audit|concurrent`, `--recovery-worker`, `--lag-interval-ms`. Both systems take
`--progress-interval`, `--require-steady-state`, `--require-host-conditions`, `--pair-key` and, for harness
self-tests only, `--inject-fault extra-payment|stop-workers-before-drain|leak-volume`.

Repeatable multi-trial batches (clean-tree, leftover and AC-power checks; used for 1H.1):
`caffeinate -i -s benchmarks/protocols/1h1-run.sh <log> "<label> <events> <rate> <warmup> <duration> <kind> [args]" ...`.
The 1H.1 baseline report is [`docs/benchmark-report-1h1.md`](../docs/benchmark-report-1h1.md).
For 2H.1 (paired, interleaved, also checking leftover JVMs and sleep prevention):
`caffeinate -i -s -d benchmarks/protocols/2h1-run.sh <log> "<label> <system> <replicas> <events> <rate> <warmup> <duration> <kind> [args]" ...`,
following [`docs/benchmark-protocol-2h1.md`](../docs/benchmark-protocol-2h1.md).

Run from `benchmarks/` (or set `PYTHONPATH=benchmarks`). Output goes to `benchmarks/out/<run-id>/` (git-ignored: datasets,
logs, `result.json`). Use `publish` to copy a result with machine paths removed into `docs/benchmark-results/`.
A run uses its own containers `ledgerflow-bench-<run-id>` (and `-kafka`) and consumer group `ledgerflow.bench.<run-id>`;
it never touches `ledgerflow-postgres`, `ledgerflow-kafka`, their volumes or the live consumer group.
