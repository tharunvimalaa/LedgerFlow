# LedgerBench

Reusable constant-arrival-rate benchmark harness for LedgerFlow (Stage 1H.0). Standard-library Python 3.14, no install.
Methodology, metrics, limitations and the 1H.0 results: [`docs/benchmarking.md`](../docs/benchmarking.md).

```sh
export JAVA_HOME=$(/usr/libexec/java_home -v 25)        # Docker must be running
python3 -m ledgerbench run --events 1k --rate 100 --warmup 2 --duration 8 --label smoke --kind infrastructure-verification
python3 -m ledgerbench run --events 10k --rate 400 --warmup 5 --duration 20 --label rehearsal
python3 -m ledgerbench resources        # leftovers of this harness only
python3 -m ledgerbench cleanup --yes
python3 -W error::ResourceWarning -m unittest discover -s benchmarks/tests     # 47 tests, about 1 min, no Docker
```

Repeatable multi-trial batches (clean-tree, leftover and AC-power checks; used for 1H.1):
`caffeinate -i -s benchmarks/protocols/1h1-run.sh <log> "<label> <events> <rate> <warmup> <duration> <kind> [args]" ...`.
The 1H.1 baseline report is [`docs/benchmark-report-1h1.md`](../docs/benchmark-report-1h1.md).

Run from `benchmarks/` (or set `PYTHONPATH=benchmarks`). Output goes to `benchmarks/out/<run-id>/` (git-ignored: datasets,
logs, `result.json`). Use `publish` to copy a result with machine paths removed into `docs/benchmark-results/`.
A run uses its own container `ledgerflow-bench-<run-id>`; it never touches `ledgerflow-postgres`.
