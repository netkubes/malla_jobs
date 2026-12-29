# MallaJobs

<img src="assets/logo.svg" alt="MallaJobs logo" width="128" height="128">

PostgreSQL-backed durable, at-least-once job queue plugin for [`Malla`](https://hex.pm/packages/malla) services with partitioned cluster-wide execution, per-type timeouts, token-bucket rate limiting, custom retry policies, and periodic task tracking.

## Features

- **Partitioned cluster masters**: `partitions: N` starts `N` `MallaJobs.Worker` processes (`0..(N - 1)`) per node. For each partition, one worker across the cluster elects itself master via `:global`, and the masters spread evenly over the nodes. With `concurrency: 1` only the master runs jobs; above it, all the nodes run jobs of every partition.
- **Durable at-least-once execution**: Jobs live in PostgreSQL table `pending_jobs` (`MallaJobs.Migrations.PendingJobs00`). At `concurrency: 1` (default), the partition master locks each row individually with `FOR UPDATE SKIP LOCKED`, runs `c:MallaJobs.jobs_process/1` in an isolated monitored process, and commits the outcome inside the row-locking transaction. With `concurrency: N` (`N > 1`, requiring `MallaJobs.Migrations.PendingJobs01`), the workers claim up to `N` rows per query with a fenced lease (`locked_until`, `locked_by`) and holds zero DB connections while handlers run.
- **Transactional outbox**: `MallaJobs.Worker.insert_direct!/2` inserts jobs using the caller's Ecto transaction so domain writes and jobs commit or roll back atomically.
- **Composable `defcb` plugin surface**: `jobs_insert/2`, `jobs_insert_direct!/2`, `jobs_before_insert/2`, `jobs_process/1`, `jobs_on_done/2`, `jobs_error_delay/2`, and `jobs_on_error/3` all chain through `Malla.local/3`, making it straightforward to stack middleware, dead-letter, or multi-tenant plugins on top (`plugin_deps: [MallaJobs]`).
- **Per-type timeouts & orphan prevention**: Each job runs under its configured timeout (`timeout:` or per-type `timeouts:`); on timeout or worker termination, the job process and all linked child processes are killed immediately.
- **Token-bucket rate limiting**: `:rates` enforces per-type limits within each partition, skips exhausted types across a 10,000-row scan window, supports sub-second refill wakes, and reports held backlogs via `[:malla_jobs, :held]`.
- **Pluggable payload serialization**: Uses Erlang Term Format by default, decoded without creating atoms (`safe_decode: true`), or any `MallaJobs.Serializer` (such as JSON).
- **Observability & periodic task registry**: Emits `:telemetry` events (`MallaJobs.Telemetry.metrics/1`), integrates with `Malla.Tracer` spans, and exposes `MallaJobs.Periodic` for node-local timer task tracking.

## Installation

Add `malla_jobs` to your dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:malla_jobs, "~> 0.2.0"}
  ]
end
```

## Quick Start

1. Run the `pending_jobs` migration against your `Ecto.Repo`:

```elixir
MallaJobs.migrate(MyApp.Repo)
```

Or call its migrations from one of your own (see the [Quick Start](guides/01-quick-start.md) guide). To upgrade from 0.1.0, see [Upgrading from 0.1](guides/05-production-and-testing.md#upgrading-from-0-1).

2. Mount `MallaJobs` on a `Malla.Service` and implement `c:MallaJobs.jobs_process/1`:

```elixir
defmodule MyApp.BillingService do
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: MyApp.Repo,
      partitions: 4,
      timeout: 30_000,
      timeouts: %{"invoice_export" => 120_000},
      rates: %{"email" => {10, :second}}
    ]

  def enqueue_invoice(invoice_id) do
    jobs_insert(%{service: __MODULE__, type: "invoice_export", payload: invoice_id})
  end

  defcb jobs_process(%MallaJobs.Job{type: "invoice_export", payload: id}) do
    :ok = export_invoice(id)
    :done
  end

  defcb jobs_error_delay(_job, _error), do: :default

  defcb jobs_on_error(job, error, next_delay) do
    Logger.error("Job #{job.uid} failed (#{inspect(next_delay)}): #{error}")
    :ok
  end
end
```

## Configuration (`:malla_jobs`)

| Option | Type | Default | Description |
|---|---|---|---|
| `:repo` | `module()` (required) | — | `Ecto.Repo` module holding the `pending_jobs` table |
| `:partitions` | `pos_integer()` | `1` | Number of partitions (`0..(partitions - 1)`) per service |
| `:concurrency` | `pos_integer()` | `1` | Max concurrent jobs per partition in the whole cluster (`1`: strict FIFO in-tx lock; `> 1`: decoupled lease mode, shared by all the nodes, requiring `PendingJobs01`) |
| `:timeout` | `pos_integer()` | `15_000` | Default execution timeout in ms before the job process is killed |
| `:timeouts` | `%{optional(String.t() \| nil) => pos_integer()}` | `%{}` | Per-job-type execution timeout overrides in ms |
| `:hook_timeout` | `pos_integer()` | `5_000` | Time in ms each hook (`jobs_error_delay/2`, `jobs_on_done/2`, `jobs_on_error/3`) may take before it is killed |
| `:rates` | `t:MallaJobs.RateLimiter.rates/0` | `%{}` | Per-partition token-bucket rate limits (`{count, :second \| :minute \| :hour \| ms}`) |
| `:safe_decode` | `boolean()` | `true` | Passes `[:safe]` to `:erlang.binary_to_term/2` when decoding ETF payloads, so they cannot create atoms |
| `:serializer` | `module() \| nil` | `nil` | Module implementing `MallaJobs.Serializer` (`encode/1`, `decode/1`) |
| `:rebalance` | `boolean() \| pos_integer()` | `true` | Spread partition masters evenly over the nodes, after 10 s (or the given ms) without nodes coming or going |
| `:shutdown` | `Supervisor.shutdown() \| nil` | `max_timeout + 2 * hook_timeout + 5_000` | Worker shutdown timeout in ms (or `:infinity` / `:brutal_kill`) |

## Outcomes & Callbacks

`c:MallaJobs.jobs_process/1` must return one of:

- `:done` — deletes the job.
- `{:snooze, secs}` — reschedules `fire_time` by `secs` seconds without incrementing `errors` or modifying `last_error`.
- `{:retry_secs, secs}` — increments `errors`, records `"retry"`, and reschedules after `secs` seconds.
- `{:retry_secs, secs, reason}` — increments `errors`, records `reason`, and reschedules after `secs` seconds.
- `{:jobs, jobs}` — deletes the current job, inserts replacement jobs atomically in the same transaction, and wakes the target partitions after commit.

Any other reply, exception, exit, throw, or timeout, and a job that no `c:MallaJobs.jobs_process/1` clause handles, increments `errors`, runs `c:MallaJobs.jobs_error_delay/2` (default exponential backoff: `15` s doubling up to `3_600` s, or `:discard`), and calls `c:MallaJobs.jobs_on_error/3` outside the transaction. Successful completions and reschedules invoke `c:MallaJobs.jobs_on_done/2` outside the transaction. Higher-level plugins can intercept all insertions (`insert/2`, `insert_direct!/2`, and `{:jobs, jobs}`) via `c:MallaJobs.jobs_before_insert/2`.

## Inspecting Jobs

`MallaJobs.Worker.get_job/2`, `MallaJobs.Worker.get_jobs/2`, and `MallaJobs.Worker.delete_job/2` only see the jobs of the calling service (or the one given in `service_id:`). Pass `all_services: true` to reach every service sharing the `pending_jobs` table. A handler cannot delete the job it is running (`{:error, :job_running}`): it returns `:done` instead.

A payload that cannot be decoded is returned as `{:error, :undecodable}`. Pass `decode: false` to get the stored binary.

## Key Modules

| Module | Purpose |
|---|---|
| `MallaJobs` | Plugin, migrations (`migrate/2`, `migrations/0`), callbacks, and inspection (`get_partitions/1`, `get_queues/1`, `get_memory/1`, `get_worker_pids/1`, `wait_repo/2`) |
| `MallaJobs.Job` | Job struct and batch validation (`make_jobs/2`, `parse!/1`) |
| `MallaJobs.Worker` | Partition worker and queue API (`insert/2`, `insert_direct!/2`, `get_job/2`, `get_jobs/2`, `delete_job/2`, `get_pending/1`, `get_pending_errors/1`, `get_pending_stats/1`, `get_master/2`) |
| `MallaJobs.RateLimiter` | Type of the `:rates` option (`t:MallaJobs.RateLimiter.rates/0`); its functions are internal |
| `MallaJobs.Periodic` | Node-local periodic task registry (`register/2`, `unregister/1`, `ran/3`, `update/2`, `list/0`, `run/3`) |
| `MallaJobs.Telemetry` | `:telemetry` event reference and optional `Telemetry.Metrics` definitions (`metrics/1`) |
| `MallaJobs.Serializer` | Behaviour for custom payload serializers (`encode/1`, `decode/1`) |
| `MallaJobs.Migrations.PendingJobs00` | Ecto migration creating `pending_jobs` and its indices |
| `MallaJobs.Migrations.PendingJobs01` | Ecto migration adding `locked_until` and `locked_by` for `concurrency > 1` |

## Telemetry Events

- `[:malla_jobs, :insert]` (`%{value: 1}`, metadata: `part`, `type`, `class`, `op` in `:insert | :direct | :reinsert`, `service`)
- `[:malla_jobs, :done]` (`%{value: 1}`, metadata: `op` in `:ok | :snooze | :retry | :reinsert | :error`, `part`, `type`, `class`, `service`)
- `[:malla_jobs, :run]` (`%{counter: 1, duration: ms}`, metadata: `type`, `outcome` in `:ok | :snooze | :retry | :reinsert | :error | :timeout`, `service`)
- `[:malla_jobs, :held]` (`%{value: count}`, metadata: `part`, `type`, `class`, `service`)

## Guides

- [Quick Start](guides/01-quick-start.md) — Installation, migrations, service setup, and transactional outbox insertion.
- [Architecture & Guarantees](guides/02-architecture.md) — Partitioned workers, `:global` master election, execution modes, balance between nodes, and ordering.
- [Retries & Rate Limiting](guides/03-retries-and-rate-limiting.md) — Return contract, snooze/retry, error hooks, timeouts, and per-type token buckets.
- [Telemetry & Periodic Tasks](guides/04-telemetry-and-periodic.md) — Telemetry events, `Telemetry.Metrics`, distributed tracing, queue stats, and `MallaJobs.Periodic`.
- [Production & Testing](guides/05-production-and-testing.md) — Payload serialization, `:safe_decode`, upgrades, graceful shutdown, unreachable nodes, connection pools, and testing.
- [Building Plugins](guides/06-building-plugins.md) — Stacking `defcb` plugins on top of `MallaJobs` (`jobs_before_insert/2`, `jobs_process/1`, `jobs_on_done/2`, `jobs_error_delay/2`, `jobs_on_error/3`).
- [Benchmarks & Comparison](guides/07-benchmarks.md) — Architecture comparison and reproducible PostgreSQL benchmarks against Oban.

## Running Tests

Unit tests run without a database:

```bash
mix test
```

To also run the PostgreSQL integration suite (`:db`) against a throwaway database:

```bash
MALLA_JOBS_TEST_DB_URL=ecto://postgres@127.0.0.1:5432/malla_jobs_test mix test
```

## License

Copyright 2026 Erlnets Technologies.

Licensed under the Apache License 2.0. See `LICENSE` and `NOTICE`.
