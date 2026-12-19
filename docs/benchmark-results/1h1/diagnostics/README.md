# 1H.1 diagnostics (read-only observer output)

Collected by a scratch observer that polled the disposable benchmark container (`docker exec ... psql`, read-only:
`pg_stat_user_tables`, `pg_stat_user_indexes`, `pg_stat_activity`, and `EXPLAIN` without `ANALYZE`). The observer
adds load, so the runs it watched (`diag-*`) are diagnostics, not calibration or headline results. Times are host
local time (UTC-7); `last_autoanalyze` in `tables.txt` is UTC.

- `tables.txt`: per table: relname | seq_scan | seq_tup_read | idx_scan | n_live_tup (| autoanalyze_count | last_autoanalyze | autovacuum_count in the 250/s run).
- `explain.txt`: plans of the allocation-total lookups the V2 commit-time triggers run (`WHERE invoice_id = $1`, `WHERE payment_id = $1`, no tenant), with a literal id.
- `active-statements-histogram.txt`: counts of active statement texts sampled every ~0.5 s.
- `diag-250-full-observed/pmset-sleep-excerpt.txt`, `api-log-excerpt.txt`: the host idle sleep that invalidated that run.
