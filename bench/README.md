# MallaJobs vs Oban Benchmarks

Reproducible benchmark suite comparing `MallaJobs` and `Oban` against a shared PostgreSQL database.

## Setup & Usage

Point `BENCH_DB_URL` at a **throwaway** PostgreSQL database (the runner drops and rebuilds `pending_jobs` and `oban_jobs` on every invocation):

```bash
cd bench
mix deps.get
mix compile
BENCH_DB_URL=ecto://postgres@127.0.0.1:54399/malla_jobs_bench \
  mix run run.exs --runs 3 --out results/latest.json
```

## Scenarios Covered

1. **Enqueue throughput (10,000 jobs)**: single-row inserts and batch-100 inserts with `MallaJobs` (ETF and JSON), `Oban` (`Oban.Notifiers.Postgres`), and `Oban` (`Oban.Notifiers.PG`).
2. **Wake-to-start latency (idle queue, 100 sequential single jobs)**: both end-to-end (`insert` start to handler entry) and dispatch (`insert` return to handler entry) `p50`/`p95`/`p99`.
3. **Fast-job drain (10,000 no-op jobs)** across concurrency `1, 4, 8, 16`: throughput, wall time, BEAM memory, remaining rows, and final table size before any pruning.
4. **I/O-bound workload (2,000 × 20 ms sleep jobs)**: equal concurrency (`8` vs `8`, pool `40`) and high-fanout (`concurrency: 32`, pool `10`) for both `MallaJobs` (`partitions: 1, concurrency: 32`) and `Oban`, while sampling `pg_stat_activity` for active and `idle in transaction` connections.
5. **Built-in guarantees**: strict single-partition FIFO verification (`2,000` jobs, zero inversions) and per-type token-bucket rate limiting (`50/s`) without head-of-line blocking unthrottled jobs.
