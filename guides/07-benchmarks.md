# Benchmarks & Comparison with Oban

`MallaJobs` is **not** designed to replace [Oban](https://hexdocs.pm/oban) or compete for every feature Oban provides. Instead, `MallaJobs` explores a **much simpler, smaller, and directly configurable architecture** tailored to `Malla.Service` nodes: **12 Elixir modules (~3,170 LOC)** and **1 PostgreSQL table (`pending_jobs`)**, compared to **70 modules (~14,164 LOC)** in Oban OSS 2.24.2.

Every design choice reflects that simplicity:

- Each partition (`0..(partitions - 1)`) elects one cluster master via `:global` and runs due jobs sequentially in strict `(fire_time, uid)` FIFO order while holding an individual row lock (`FOR UPDATE SKIP LOCKED`) inside a PostgreSQL transaction.
- Completed rows are **deleted on commit**, keeping `pending_jobs` compact with no background pruner, peer table, or periodic reindexer needed.
- Per-type token-bucket rate limiting, timeouts with orphan-process killing, transactional outbox inserts, `{:jobs, new}` atomic replacement, and `defcb` middleware hooks are built directly into those ~3,170 lines.

The benchmarks below quantify both where this lightweight model excels and **where Oban is fundamentally better**.

## Architectural Comparison

| Dimension | `MallaJobs` (`0.1.0`) | Oban OSS (`2.24.2`) |
|---|---|---|
| Codebase footprint (`lib/`) | **12 `.ex` files, 3,179 LOC** | **70 `.ex` files, 14,164 LOC** |
| Database schema | **1 table (`pending_jobs`)** | `oban_jobs` + `oban_peers` |
| Execution model | 1 sequential master per partition holding `FOR UPDATE SKIP LOCKED` during job run | Batched claim (`UPDATE ... RETURNING`), transaction closes, `N` concurrent tasks per queue |
| DB connections held during job | **1 per active partition** (in transaction) | **0** during handler execution (returned to pool immediately) |
| Cluster coordination | Built-in `:global` per partition + immediate `:DOWN` failover | `Oban.Peers.Database` / PG + `Oban.Stager` |
| Worker wakeup mechanism | Direct Erlang `:wake` to partition master PID + 1 s fallback poll | PostgreSQL `LISTEN/NOTIFY` or `:pg` PubSub + 5 ms default `dispatch_cooldown` |
| Strict FIFO ordering | **Built-in per partition** `(fire, uid)` | Not strict across concurrent workers by default (OSS) |
| Per-type rate limiting | **Built-in** token buckets per partition (with head-of-line skip) | Paid extension (Oban Pro `rate_limit`) |
| Completed job retention | **Deleted immediately on commit** (zero bloat) | Retained as `'completed'` until `Oban.Pruner` runs |
| Payload encoding | ETF (`safe_decode: true` by default) or custom `MallaJobs.Serializer` | JSON (`args` map) |
| Runtime reconfiguration | Live via `Malla.Service.reconfigure/2` + `defcb` plugin chain | Supervision tree / dynamic repo & queue controls |

## Method & Environment

All measurements ran on the same local machine against a dedicated PostgreSQL 14.2 instance using the reproducible harness in `bench/`:

- **Hardware**: Apple M2 Max (12 cores, 32 GB RAM), macOS
- **Runtime**: Elixir `1.20.4`, Erlang/OTP `29`, PostgreSQL `14.2` (`max_connections=200`)
- **Versions**: `malla_jobs 0.1.0`, `oban 2.24.2` (stock defaults: `Oban.Engines.Basic`, `Oban.Peers.Database`, `dispatch_cooldown: 5`, `insert_trigger: true`, `pruner: false`)
- **Payload**: `%{"id" => i, "kind" => "event", "amount" => 42, "tags" => ["a", "b"]}`
- **Protocol**: Before every iteration, both tables are reset with `TRUNCATE TABLE pending_jobs, oban_jobs RESTART IDENTITY CASCADE` followed by `VACUUM ANALYZE`. Each measurement runs 1 unmeasured warmup plus 3 measured runs; tables below report the **median**. Raw min/median/max JSON is saved in `bench/results/m2-max-pg14.json`.

To reproduce on a throwaway database:

```bash
cd bench
mix deps.get && mix compile
BENCH_DB_URL=ecto://postgres@127.0.0.1:54399/malla_jobs_bench \
  mix run run.exs --runs 3 --out results/latest.json
```

## Results

### 1. Enqueue Throughput (`10,000` jobs, workers paused/stopped)

| Mode | System | Throughput (jobs/s) | Wall time (ms) |
|---|---|---:|---:|
| Single insert (`10,000 × 1`) | `Oban` (`Oban.Notifiers.PG`) | **8,728.6** | 1,145.7 |
| Single insert (`10,000 × 1`) | `MallaJobs` (ETF) | 7,863.6 | 1,271.7 |
| Single insert (`10,000 × 1`) | `MallaJobs` (JSON) | 7,726.5 | 1,294.2 |
| Single insert (`10,000 × 1`) | `Oban` (`Oban.Notifiers.Postgres`, default) | 4,992.2 | 2,003.1 |
| Batch-100 (`100 × 100`) | `MallaJobs` (JSON) | **62,727.4** | 159.4 |
| Batch-100 (`100 × 100`) | `Oban` (`Oban.Notifiers.PG`) | 43,608.5 | 229.3 |
| Batch-100 (`100 × 100`) | `MallaJobs` (ETF) | 40,175.8 | 248.9 |
| Batch-100 (`100 × 100`) | `Oban` (`Oban.Notifiers.Postgres`, default) | 37,861.6 | 264.1 |

With default settings, Oban's `Postgres` notifier issues a `SELECT pg_notify(...)` query after inserts (when `insert_trigger: true`), which explains why single-row Oban inserts drop to 4,992 jobs/s unless switched to the `PG` notifier or `insert_trigger: false`. On batch inserts, both systems insert tens of thousands of jobs per second.

### 2. Wake-to-Start Latency (idle queue, `100` sequential single inserts)

Each job is inserted into an idle queue, followed by a 30 ms settle pause before the next insert:

| System | Dispatch p50 / p95 / p99 (ms) | End-to-End p50 / p95 / p99 (ms) |
|---|---|---|
| `MallaJobs` (direct `:wake`, 1 partition) | **1.80** / 18.19 / 22.40 | **3.51** / 22.80 / 36.30 |
| `Oban` (`PG` notifier, `dispatch_cooldown: 5`) | 9.12 / **12.72** / **20.39** | 11.50 / **15.40** / **30.98** |
| `Oban` (`Postgres` notifier, `dispatch_cooldown: 5`) | 9.84 / 24.77 / 31.55 | 12.77 / 32.30 / 45.97 |

Because `MallaJobs.Worker.insert/2` sends `:wake` directly to the partition master PID after commit with no cooldown delay, median wake-to-start latency is under **2 ms** dispatch (**3.5 ms** end-to-end). Oban intentionally applies a randomized `dispatch_cooldown` jitter (`0..10 ms`, 5 ms default, tunable down to `1 ms`) to coalesce database fetches under bursty traffic.

### 3. Fast-Job Drain (`10,000` jobs, 0 ms handler, pool `40`)

Workers/queues start paused while 10,000 ready jobs are pre-inserted, then resume; timing spans from the first handler invocation to the 10,000th post-commit telemetry completion event (`pruner: false` on Oban so table growth before pruning is visible):

| Parallelism (`partitions` / `limit`) | System | Throughput (jobs/s) | Wall (ms) | Remaining rows | Table size (KB) |
|---:|---|---:|---:|---:|---:|
| `1` | `MallaJobs` (JSON) | **5,953.9** | 1,679.6 | **0** | **3,216** |
| `1` | `MallaJobs` (ETF) | 5,625.7 | 1,777.6 | **0** | **3,464** |
| `1` | `Oban` (`PG`, `dispatch_cooldown: 5`) | 103.1 | 96,957.0 | 10,000 | 9,416 |
| `4` | `MallaJobs` (ETF) | **14,414.6** | 693.7 | **0** | **3,928** |
| `4` | `MallaJobs` (JSON) | 14,280.5 | 700.3 | **0** | **3,680** |
| `4` | `Oban` (`PG`, `dispatch_cooldown: 5`) | 399.9 | 25,004.3 | 10,000 | 12,104 |
| `8` | `MallaJobs` (ETF) | **19,746.2** | 506.4 | **0** | **3,968** |
| `8` | `MallaJobs` (JSON) | 19,358.1 | 516.6 | **0** | **3,720** |
| `8` | `Oban` (`PG`, `dispatch_cooldown: 5`) | 758.2 | 13,189.1 | 10,000 | 13,080 |
| `16` | `MallaJobs` (ETF) | **24,610.8** | 406.3 | **0** | **3,984** |
| `16` | `MallaJobs` (JSON) | 24,266.4 | 412.1 | **0** | **3,736** |
| `16` | `Oban` (`PG`, `dispatch_cooldown: 5`) | 1,387.7 | 7,206.2 | 10,000 | 15,016 |

Why the large gap on fast in-memory jobs?

1. **Oban's default `dispatch_cooldown: 5`**: As Oban documents, single-queue throughput scales linearly with `(1000 / dispatch_cooldown) * limit`. At `limit: 1` with a 5 ms cooldown, Oban waits for a cooldown interval before every single fetch; lowering `dispatch_cooldown` to `1` raises that ceiling ~5x.
2. **Batch prefetching & continuous drain**: `MallaJobs` selects up to 100 `(uid, type)` pairs once and processes all 100 sequentially with zero sleep between jobs, continuing across batches until the queue is empty.
3. **Delete-on-done**: `pending_jobs` ends every drain run with **0 rows** (`~3.7 MB`), whereas `oban_jobs` holds all 10,000 completed rows (`9.4–15.0 MB`) until `Oban.Pruner` deletes them.

### 4. I/O-Bound Workload (`2,000` jobs × 20 ms sleep) — Where Oban Excels

This scenario measures real PostgreSQL connections via `pg_stat_activity` sampling every 25 ms:

| Scenario | Throughput (jobs/s) | Wall (ms) | Peak `idle in transaction` | Peak active queries | Peak total conns | Remaining rows |
|---|---:|---:|---:|---:|---:|---:|
| `MallaJobs` (`partitions: 8`, `pool_size: 40`) | 343.6 | 5,820.1 | **8** | 7 | 41 | 0 |
| `Oban` (`PG`, `concurrency: 8`, `pool_size: 40`) | 246.1 | 8,127.4 | **1** | 7 | 41 | 2,000 |
| `Oban` (`PG`, `concurrency: 32`, `pool_size: 10`) | **947.7** | **2,110.4** | **1** | 10 | **11** | 2,000 |

Here is the core architectural tradeoff measured live in `pg_stat_activity`:

- **`MallaJobs` holds 1 DB transaction + connection per active partition** while `c:MallaJobs.jobs_process/1` runs (`peak_idle_in_tx: 8` for 8 partitions). Concurrency is bounded by `partitions`, and `pool_size` must exceed total active partitions across services on the node.
- **Oban decouples job execution from DB transactions**: `Oban` at `concurrency: 32` over a tiny **`pool_size: 10`** completes all 2,000 I/O-bound jobs **2.76x faster** than 8-partition `MallaJobs`, while holding at most **1** connection in transaction (`peak_idle_in_tx: 1`). For high-concurrency slow webhooks or external API fan-out on constrained DB pools, Oban is the clear winner.

### 5. Built-In Guarantees (`MallaJobs`, 1 partition)

| Workload | Measured result |
|---|---|
| Strict FIFO drain (`2,000` jobs, 1 partition) | **5,761.8 jobs/s** (`347.1 ms`), **0** ordering inversions |
| Mixed `"limited"` (`200` at `50/s`) + `"fast"` (`200` unthrottled) | All 200 `"fast"` finished in **86.0 ms**; total drain **3,002.8 ms** (zero head-of-line blocking) |

## Query Plan Verification

`EXPLAIN (ANALYZE, BUFFERS)` on PostgreSQL 14.2 with 10,000 queued rows (2,500 per partition) confirms that both hot-path queries in `MallaJobs.Worker` use index scans with zero sort nodes or sequential scans:

- **Batch scan (`due_batch`)**: `Index Scan using pending_jobs_service_partition_fire_uid_index on pending_jobs` (`0.032 ms`, 9 buffer hits, stops at `LIMIT 100`).
- **Rate-filtered batch scan (`due_batch` with exhausted types)**: inner `Index Scan` on `pending_jobs_service_partition_fire_uid_index` (`0.038 ms`, 9 buffer hits), preserving index order while skipping exhausted types.
- **Single-row lock (`locked_job`)**: `Index Scan using pending_jobs_pkey on pending_jobs` + `LockRows` (`0.014 ms`, 4 buffer hits).

## Choosing Between `MallaJobs` and Oban

Both libraries back durable background jobs with PostgreSQL, but they optimize for fundamentally different runtime models:

- **`MallaJobs`** embeds partitioned `Malla.Service` actors directly inside your service processes. Each active partition runs inside its own repository transaction while executing jobs, giving strict per-partition `(fire_time, uid)` FIFO order, `defcb` plugin composability, live reconfiguration, and built-in rate limiting with zero auxiliary tables or coordinator daemons.
- **Oban** decouples short database checkouts from execution inside a centralized queue/producer architecture, trading higher per-job DB overhead for massive concurrent I/O execution on small connection pools, persisted terminal job history, and an extensive plugin/Pro/Web ecosystem.

Choose **`MallaJobs`** when:

- You already build on `Malla.Service` and want a minimal, self-contained, single-table queue without extra tables, peer election, or commercial add-ons.
- Jobs are fast-to-moderate in duration (typically milliseconds to a few seconds), so holding one DB connection per active partition fits your PostgreSQL pool budget.
- You want strict per-partition `(fire_time, uid)` FIFO execution order and explicit partition routing (for example via `:erlang.phash2/2`).
- You need built-in per-type token-bucket rate limiting without adding external dependencies or upgrading to Oban Pro.
- You want `defcb` plugin composability (`c:MallaJobs.jobs_before_insert/2`, `c:MallaJobs.jobs_process/1`, `c:MallaJobs.jobs_on_done/2`, `c:MallaJobs.jobs_error_delay/2`, `c:MallaJobs.jobs_on_error/3`) and live `reconfigure` support across services.

Choose **Oban** when:

- You are running standard Phoenix/Ecto applications without `Malla` or want multi-framework ecosystem familiarity.
- You run high-concurrency, slow I/O-bound workloads (hundreds of concurrent webhooks, LLM streams, or long external HTTP calls) against small PostgreSQL connection pools where holding one connection per concurrent worker would exhaust `pool_size`.
- You want terminal job states (`completed`, `discarded`, `cancelled`) persisted in PostgreSQL for auditing, historical metrics, and replayable inspection rather than deleting finished jobs.
- You need declarative cron plugins, Web UI dashboards (Oban Web), or enterprise workflow orchestration (batches, workflows, cascades via Oban Pro).

### Rule of Thumb

- **Embedded `Malla` services, fast domain work, strict FIFO, minimal operational footprint** -> **`MallaJobs`**
- **Standalone Phoenix apps, massive slow-I/O fan-out, persisted audit history, Web UI / Pro workflows** -> **Oban**
