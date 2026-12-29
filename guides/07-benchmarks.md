# Benchmarks & Comparison with Oban

`MallaJobs` is **not** designed to replace [Oban](https://hexdocs.pm/oban) or compete for every feature Oban provides. Instead, `MallaJobs` explores a **smaller, simpler, and directly configurable architecture** tailored to `Malla.Service` nodes: **14 Elixir modules (4,900 LOC)** and **1 PostgreSQL table (`pending_jobs`)**, compared to **70 modules (14,164 LOC)** in Oban OSS 2.24.2.

Every design choice reflects that simplicity:

- Each partition (`0..(partitions - 1)`) elects one cluster master via `:global`, and its due jobs run in one of two modes:
  - **`concurrency: 1` (default)**: the master runs them in strict `(fire_time, uid)` order, holding an individual row lock (`FOR UPDATE SKIP LOCKED`) inside a PostgreSQL transaction across handler execution.
  - **`concurrency: N` (`N > 1`)**: all the nodes take them, with decoupled fenced lease claims (`locked_until`, `locked_by` via `MallaJobs.Migrations.PendingJobs01`) releasing DB connections immediately so high-fanout I/O-bound workloads run cleanly over small connection pools.
- Completed rows are **deleted on commit**, keeping `pending_jobs` compact with no background pruner, peer table, or periodic reindexer needed.
- Batch inserts (`>= 2` rows) use a single PostgreSQL `UNNEST` statement (`malla_jobs_insert_unnest`), eliminating statement-cache thrashing across batch sizes.
- Per-type token-bucket rate limiting, timeouts with orphan-process killing, transactional outbox inserts, `{:jobs, new}` atomic replacement, and `defcb` middleware hooks are built directly into those 4,900 lines.

## Architectural Comparison

| Dimension | `MallaJobs` (`0.2.0`) | Oban OSS (`2.24.2`) |
|---|---|---|
| Codebase footprint (`lib/`) | **14 `.ex` files, 4,900 LOC** | **70 `.ex` files, 14,164 LOC** |
| Database schema | **1 table (`pending_jobs`)** | `oban_jobs` + `oban_peers` |
| Execution model | `concurrency: 1`: in-tx `FOR UPDATE SKIP LOCKED` (strict FIFO); `concurrency: N`: single-CTE lease claim + `N` parallel workers | Batched claim (`UPDATE ... RETURNING`), transaction closes, `N` concurrent tasks per queue |
| DB connections held during job | `concurrency: 1`: **1 per active partition**; `concurrency: N > 1`: **0** | **0** during handler execution (returned to pool immediately) |
| Cluster coordination | Built-in `:global` per partition + immediate `:DOWN` failover; above `concurrency: 1`, all the nodes run jobs | `Oban.Peers.Database` / PG + `Oban.Stager` |
| Worker wakeup mechanism | Direct Erlang `:wake` to one worker of the partition + 1 s fallback poll | PostgreSQL `LISTEN/NOTIFY` or `:pg` PubSub + 5 ms default `dispatch_cooldown` |
| Strict FIFO ordering | **Built-in per partition** at `concurrency: 1` `(fire, uid)` | Not strict across concurrent workers by default (OSS) |
| Per-type rate limiting | **Built-in** token buckets per partition (with head-of-line skip) | Paid extension (Oban Pro `rate_limit`) |
| Completed job retention | **Deleted immediately on commit** (zero bloat) | Retained as `'completed'` until `Oban.Pruner` runs |
| Payload encoding | ETF (`safe_decode: true` by default) or custom `MallaJobs.Serializer` | JSON (`args` map) |
| Runtime reconfiguration | Live via `Malla.Service.reconfigure/2` + `defcb` plugin chain | Supervision tree / dynamic repo & queue controls |

## Method & Environment

All measurements ran on the same local machine against a dedicated throwaway PostgreSQL 14.2 instance using the reproducible harness in `bench/`:

- **Hardware**: Apple M2 Max (12 cores, 32 GB RAM), macOS
- **Runtime**: Elixir `1.20.4`, Erlang/OTP `29`, PostgreSQL `14.2` (`max_connections=200`, `fsync=off`, `synchronous_commit=off`, `full_page_writes=off`)
- **Versions**: `malla_jobs 0.2.0`, before its last changes (jobs shared by all the nodes, and a larger initial heap for each job, which only section 7 includes), `oban 2.24.2` (stock defaults: `Oban.Engines.Basic`, `Oban.Peers.Database`, `dispatch_cooldown: 5`, `insert_trigger: true`, `pruner: false`)
- **Payload**: `%{"id" => i, "kind" => "event", "amount" => 42, "tags" => ["a", "b"]}`
- **Protocol**: Before every iteration, both tables are reset with `TRUNCATE TABLE pending_jobs, oban_jobs RESTART IDENTITY CASCADE` followed by `VACUUM ANALYZE`. Each measurement runs 1 unmeasured warmup plus 3 measured runs; tables below report the **median**. Raw min/median/max JSON is saved in `bench/results/m2-max-pg14.json`.

> #### These settings are not durable {: .warning}
>
> Sections 1 to 5 run with `fsync=off`, which takes the cost of a commit out of the comparison. Section 6 measures both systems on a disk that confirms every commit, as in production: use those figures to choose. The `concurrency: 32` row of section 4 was measured before outcomes were written in batches.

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
| Single insert (`10,000 × 1`) | `MallaJobs` (ETF) | **12,376.4** | 808.0 |
| Single insert (`10,000 × 1`) | `MallaJobs` (JSON) | 11,814.3 | 846.4 |
| Single insert (`10,000 × 1`) | `Oban` (`Oban.Notifiers.PG`) | 9,156.0 | 1,092.2 |
| Single insert (`10,000 × 1`) | `Oban` (`Oban.Notifiers.Postgres`, default) | 2,880.1 | 3,472.2 |
| Batch-100 (`100 × 100`) | `MallaJobs` (ETF, `UNNEST`) | **117,789.8** | 84.9 |
| Batch-100 (`100 × 100`) | `MallaJobs` (JSON, `UNNEST`) | 116,829.3 | 85.6 |
| Batch-100 (`100 × 100`) | `Oban` (`Oban.Notifiers.PG`) | 42,409.4 | 235.8 |
| Batch-100 (`100 × 100`) | `Oban` (`Oban.Notifiers.Postgres`, default) | 39,138.9 | 255.5 |

With cached hook detection, direct `Job.make_jobs/2` validation, and separate prepared statements (`malla_jobs_insert_1` and `malla_jobs_insert_unnest`), `MallaJobs` inserts single rows **35% faster** than `Oban` (`PG` notifier) and batches **2.78× faster** than `Oban` (`PG` notifier) via PostgreSQL `UNNEST`.

### 2. Wake-to-Start Latency (idle queue, `100` sequential single inserts)

Each job is inserted into an idle queue, followed by a 30 ms settle pause before the next insert:

| System | Dispatch p50 / p95 / p99 (ms) | End-to-End p50 / p95 / p99 (ms) |
|---|---|---|
| `MallaJobs` (direct `:wake`, 1 partition) | **0.74** / **1.44** / **2.96** | **1.63** / **3.43** / **4.34** |
| `Oban` (`Postgres` notifier, `dispatch_cooldown: 5`) | 8.24 / 11.37 / 13.00 | 9.98 / 13.91 / 16.79 |
| `Oban` (`PG` notifier, `dispatch_cooldown: 5`) | 8.69 / 12.31 / 14.68 | 10.11 / 15.61 / 18.67 |

Because `MallaJobs.Worker.insert/2` sends `:wake` directly to the partition master PID after commit with no cooldown delay — and when unthrottled locks the next due row directly in 2 roundtrips before the handler — dispatch latency stays under **0.8 ms** at p50 and under **3 ms** at p99 (**5×–11.7× lower** than `Oban` with its default `dispatch_cooldown: 5`).

### 3. Fast-Job Drain (`10,000` jobs, 0 ms handler, pool `40`)

Workers/queues start paused while 10,000 ready jobs are pre-inserted, then resume; timing spans from the first handler invocation to the 10,000th post-commit telemetry completion event (`pruner: false` on Oban so table growth before pruning is visible):

| Parallelism (`partitions` / `limit`) | System | Throughput (jobs/s) | Wall (ms) | Remaining rows | Table size (KB) |
|---:|---|---:|---:|---:|---:|
| `1` | `MallaJobs` (ETF) | **4,089.1** | 2,445.6 | **0** | **3,464** |
| `1` | `MallaJobs` (JSON) | 3,995.5 | 2,502.8 | **0** | **3,216** |
| `1` | `Oban` (`PG`, `dispatch_cooldown: 5`) | 109.4 | 91,373.8 | 10,000 | 9,464 |
| `4` | `MallaJobs` (JSON) | **14,310.8** | 698.8 | **0** | **3,680** |
| `4` | `MallaJobs` (ETF) | 11,912.1 | 839.5 | **0** | **3,928** |
| `4` | `Oban` (`PG`, `dispatch_cooldown: 5`) | 442.5 | 22,598.4 | 10,000 | 12,488 |
| `8` | `MallaJobs` (JSON) | **20,833.4** | 480.0 | **0** | **3,720** |
| `8` | `MallaJobs` (ETF) | 18,685.6 | 535.2 | **0** | **3,968** |
| `8` | `Oban` (`PG`, `dispatch_cooldown: 5`) | 892.3 | 11,207.1 | 10,000 | 13,536 |
| `16` | `MallaJobs` (ETF) | **24,060.6** | 415.6 | **0** | **3,984** |
| `16` | `MallaJobs` (JSON) | 23,892.8 | 418.5 | **0** | **3,736** |
| `16` | `Oban` (`PG`, `dispatch_cooldown: 5`) | 1,814.0 | 5,512.6 | 10,000 | 13,808 |

Why the large gap on fast in-memory jobs?

1. **Oban's default `dispatch_cooldown: 5`**: As Oban documents, single-queue throughput scales linearly with `(1000 / dispatch_cooldown) * limit`. Lowering `dispatch_cooldown` to `1` raises that ceiling ~5×.
2. **Batch prefetching & continuous drain**: `MallaJobs` selects up to 100 `(uid, type)` pairs once and processes all 100 sequentially with zero sleep between jobs, continuing across batches until the queue is empty.
3. **Delete-on-done**: `pending_jobs` ends every drain run with **0 rows** (`~3.7 MB`), whereas `oban_jobs` holds all 10,000 completed rows (`9.5–13.8 MB`) until `Oban.Pruner` deletes them.

### 4. I/O-Bound Workload (`2,000` jobs × 20 ms sleep)

This scenario measures real PostgreSQL connections via `pg_stat_activity` sampling every 25 ms:

| Scenario | Throughput (jobs/s) | Wall (ms) | Peak `idle in transaction` | Peak active queries | Peak total conns | Remaining rows | Table size (KB) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `MallaJobs` (`p8`, `concurrency: 1`, `pool_size: 40`) | **362.7** | 5,514.6 | 8 | **3** | 41 | **0** | **856** |
| `Oban` (`PG`, `concurrency: 8`, `pool_size: 40`) | 257.7 | 7,762.2 | 1 | 4 | 41 | 2,000 | 3,648 |
| `MallaJobs` (`p1`, `concurrency: 32`, `pool_size: 10`) | **1,497.5** | **1,335.6** | **0** | **1** | **11** | **0** | **792** |
| `Oban` (`PG`, `concurrency: 32`, `pool_size: 10`) | 1,018.5 | 1,963.7 | 1 | 8 | 11 | 2,000 | 3,512 |

Comparing both `MallaJobs` modes live in `pg_stat_activity`:

- **`concurrency: 1` (default)** holds 1 DB transaction + connection per active partition while `c:MallaJobs.jobs_process/1` runs (`peak_idle_in_tx: 8` for 8 partitions), guaranteeing strict FIFO order and immediate TCP-drop unlocking.
- **`concurrency: 32` (decoupled lease mode)** claims up to 32 rows in one atomic CTE query and releases the connection immediately (`peak_idle_in_tx: 0`, `peak_active: 1`), reaching **1,497.5 jobs/s** (**93.6%** of the 1,600 jobs/s theoretical ceiling for `32 / 20 ms`) on the same `pool_size: 10`.

### 5. Built-In Guarantees (`MallaJobs`, 1 partition, `concurrency: 1`)

| Workload | Measured result |
|---|---|
| Strict FIFO drain (`2,000` jobs, 1 partition) | **3,398.5 jobs/s** (`588.5 ms`), **0** ordering inversions |
| Mixed `"limited"` (`200` at `50/s`) + `"fast"` (`200` unthrottled) | All 200 `"fast"` finished in **68.7 ms**; total drain **3,002.0 ms** (zero head-of-line blocking) |

### 6. Durable Storage (`fsync=on`)

A Linux container with 8 cores and 3 GB on an Intel i5-10500T with an NVMe disk (about 1 ms per `fdatasync`), PostgreSQL 17.12 with its default durability settings, Elixir 1.20.4, `oban` 2.24.2 with the `PG` notifier. Medians of 3 runs, in jobs/s. `Oban` is shown with its default `dispatch_cooldown: 5` and with `1`, the lowest it accepts. All the figures, with their ranges, are in `bench/results/i5-10500t-pg17.txt`.

| Jobs of 20 ms, `pool_size: 10` | `MallaJobs`, 1 partition | `Oban`, cooldown 5 | `Oban`, cooldown 1 |
|---|---:|---:|---:|
| 32 at a time | **1,261** | 953 | 1,147 |
| 100 at a time | **3,716** | 2,397 | 2,278 |
| 200 at a time | **6,907** | 3,125 | 3,044 |
| 32 at a time, 1 ms of network latency | **998** | 753 | 865 |
| 200 at a time, 1 ms of network latency | **5,581** | 1,965 | 1,917 |

| Jobs that do nothing, `pool_size: 40` | `MallaJobs` | `Oban`, cooldown 5 | `Oban`, cooldown 1 |
|---|---:|---:|---:|
| 1 at a time (`concurrency: 1`) | **636** | – | 178 |
| 16 at a time (16 partitions, `concurrency: 1`) | **8,342** | 1,374 | 2,296 |
| 16 at a time (1 partition, `concurrency: 16`) | 2,340 | 1,374 | 2,296 |
| 32 at a time (1 partition, `concurrency: 32`) | **4,806** | – | 4,261 |
| 100 at a time (1 partition, `concurrency: 100`) | **13,915** | 5,088 | 7,304 |

| Insert and latency | `MallaJobs` | `Oban`, cooldown 5 | `Oban`, cooldown 1 |
|---|---:|---:|---:|
| Single inserts (jobs/s) | **672** | 629 | – |
| Batches of 100 (jobs/s) | **33,538** | 16,459 | – |
| Insert to handler, p50 / p99 (ms) | **2.0** / **2.9** | 12.1 / 15.1 | 6.0 / 6.6 |

With `concurrency > 1`, the gap grows with the number of jobs at a time because one commit writes all the outcomes that are waiting. At 16 at a time in a single partition both systems are level with cooldown 1.

These tests do not cover other notifiers or databases under other load. `Oban` also keeps completed jobs, which `MallaJobs` deletes.

### 7. Three Nodes

The same machine and versions, with a container for PostgreSQL and three more with 3 cores and an Erlang node each. `Oban` runs with the same number of jobs at a time per node. As the four containers share 6 physical cores, the figures compare the systems but do not show how either grows with more machines. Medians of 3 runs, in jobs/s. Everything is in `bench/results/i5-10500t-3-nodes.txt`.

| Per node | `MallaJobs`, 3 partitions | `Oban`, cooldown 5 | `Oban`, cooldown 1 |
|---|---:|---:|---:|
| 32 jobs of 20 ms at a time | **3,694** | 2,883 | 3,385 |
| 100 jobs of 20 ms at a time | **10,850** | 7,615 | 7,691 |
| 32 jobs that do nothing at a time | **12,566** | – | 8,860 |
| 100 jobs that do nothing at a time | **37,283** | 12,350 | 12,557 |
| 32 jobs of about 10 ms of CPU at a time | **939** | – | 888 |
| 8 jobs of about 10 ms of CPU at a time | **889** | – | 849 |

From insert to handler, one job at a time inserted from the three nodes (p50 / p99): 3.9 / 9.4 ms with `concurrency: 32`, 2.5 / 8.2 ms with `concurrency: 1`, 9.5 / 16.7 ms for `Oban` with cooldown 5, and 6.4 / 11.6 ms with 1.

With jobs that use the CPU the difference is small, as nearly all the time goes to the jobs themselves. That test makes a lot of garbage, so part of the difference comes from the initial heap of the process of each job, larger in `MallaJobs`.

With 120 jobs of 200 ms per second and 2,882 in all, inserted on the other two nodes while one of them fails (`net_ticktime 8`; `Oban` with `Lifeline` set to 36 s). No system lost a job.

| Longest wait of a job inserted after the failure (jobs that ended twice) | `concurrency: 32` | `concurrency: 1`, 48 partitions | `Oban`, cooldown 5 |
|---|---:|---:|---:|
| Graceful stop | 0.02 s (0) | 1.0 s (0) | 0.02 s (0) |
| The Erlang VM dies | 0.02 s (0) | 0.9 s (0) | 0.02 s (0) |
| Network cut between nodes, not to the database | 0.2 s (0) | 2.9 s (0) | 0.02 s (0) |
| Node cut off from everything | 0.2 s (11) | 12.2 s (10) | 0.02 s (7) |

The jobs that were running on the node that dies run again after 0.6 s with `concurrency: 1`, and once their lease ends (36 s) with `concurrency: 32`. With the default `net_ticktime` of 60, the longest wait in the last row was 0.7 s with `concurrency: 32`. With `concurrency: 1` PostgreSQL had TCP keepalives of about 15 s in that row: with its default ones, 9 jobs were still locked by the lost node when the test ended, after 80 s. See [Unreachable Nodes](05-production-and-testing.md#unreachable-nodes).

## Query Plan Verification

`EXPLAIN (ANALYZE, BUFFERS)` on PostgreSQL 14.2 with 10,000 queued rows (2,500 per partition) confirms that the hot-path queries in `MallaJobs.Worker` use index scans with zero sort nodes or sequential scans:

- **Decoupled lease claim (`concurrency > 1`, `LIMIT 32`)**: `Index Scan using pending_jobs_service_partition_fire_uid_index` (4 buffer hits) + `LockRows` + `Nested Loop` `Index Scan using pending_jobs_pkey` + `Update` (**`0.380 ms`**, 460 buffer hits, 32 rows claimed).
- **Direct lock (`concurrency: 1` on `:wake`)**: `Index Scan using pending_jobs_service_partition_fire_uid_index` + `LockRows` (`LIMIT 1`).
- **Batch scan (`concurrency: 1` on tick/rate-limit)**: `Index Scan using pending_jobs_service_partition_fire_uid_index` (`LIMIT 100`).

## Choosing Between `MallaJobs` and Oban

Both libraries back durable background jobs with PostgreSQL, with distinct ecosystems and tradeoffs:

Choose **`MallaJobs`** when:

- You already build on `Malla.Service` and want a compact, single-table queue without extra peer tables, pruners, or commercial add-ons.
- You want to pick per service between strict per-partition `(fire_time, uid)` FIFO (`concurrency: 1`) and high-fanout I/O-bound concurrency over small DB pools (`concurrency: N`).
- You want sub-millisecond dispatch latency (direct `:wake` without cooldown), high-throughput `UNNEST` batch inserts, and built-in per-type token-bucket rate limiting.
- You want `defcb` plugin composability (`c:MallaJobs.jobs_before_insert/2`, `c:MallaJobs.jobs_process/1`, `c:MallaJobs.jobs_on_done/2`, `c:MallaJobs.jobs_error_delay/2`, `c:MallaJobs.jobs_on_error/3`) and live `reconfigure` support across services.

Choose **Oban** when:

- You are running standard Phoenix/Ecto applications without `Malla` or want multi-framework ecosystem familiarity.
- You want terminal job states (`completed`, `discarded`, `cancelled`) persisted in PostgreSQL for auditing, historical metrics, and replayable inspection rather than deleting finished jobs.
- You need declarative cron plugins, Web UI dashboards (Oban Web), or enterprise workflow orchestration (batches, workflows, cascades via Oban Pro).

### Rule of Thumb

- **Embedded `Malla` services, low latency, strict FIFO or high-concurrency leases, minimal operational footprint** -> **`MallaJobs`**
- **Standalone Phoenix apps, persisted audit history, Web UI / Pro workflows** -> **Oban**
