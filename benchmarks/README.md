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

Run from `benchmarks/` (or set `PYTHONPATH=benchmarks`). Output goes to `benchmarks/out/<run-id>/` (git-ignored: datasets,
logs, `result.json`). Use `publish` to copy a result with machine paths removed into `docs/benchmark-results/`.
A run uses its own container `ledgerflow-bench-<run-id>`; it never touches `ledgerflow-postgres`.
