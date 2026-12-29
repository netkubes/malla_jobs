# MallaJobs — AI Coding Assistant Instructions

`MallaJobs` is a PostgreSQL-backed durable, at-least-once job queue `Malla.Plugin` (`pending_jobs` table created via `MallaJobs.migrate/2`). Do not confuse it with in-memory concurrency limiters.

## Mounting Pattern

```elixir
defmodule MyApp.Orders do
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: MyApp.Repo,
      partitions: 2,
      concurrency: 1,
      timeout: 30_000,
      timeouts: %{"export" => 120_000},
      rates: %{"email" => {10, :second}}
    ]

  defcb jobs_process(%MallaJobs.Job{type: "sync", payload: data}) do
    :ok = do_sync(data)
    :done
  end
end
```

Run `MallaJobs.migrate(MyApp.Repo)` before starting the service.

## Critical Rules

- **Execution modes (`concurrency:`)**: At `concurrency: 1` (default), `c:MallaJobs.jobs_process/1` runs in an isolated monitored process while the partition worker holds the row locked (`FOR UPDATE SKIP LOCKED`) inside the repo transaction (strict FIFO, size pool to at least `2 * partitions + 1`). At `concurrency: N` (`N > 1`, requires `MallaJobs.Migrations.PendingJobs01`), each worker claims rows up to its part of `N` via a fenced lease (`locked_until`, `locked_by`), holds 0 DB connections during handler execution, and relaxes intra-partition FIFO. In both modes, keep work bounded, set per-type `timeouts:`, and ensure handlers are idempotent because external writes are not rolled back on commit failure.
- **Return contract for `c:MallaJobs.jobs_process/1`**:
  - `:done` — deletes the job (triggers `c:MallaJobs.jobs_on_done/2` with `:ok`).
  - `{:snooze, secs}` — reschedules `fire_time` without incrementing `errors` or setting `last_error` (triggers `c:MallaJobs.jobs_on_done/2` with `:snooze`).
  - `{:retry_secs, secs}` or `{:retry_secs, secs, reason}` — increments `errors`, records `last_error`, and schedules a retry after `secs` seconds (triggers `c:MallaJobs.jobs_on_done/2` with `:retry`).
  - `{:jobs, jobs}` — atomically replaces the job with new jobs in the same transaction and wakes target partitions after commit (triggers `c:MallaJobs.jobs_on_done/2` with `:reinsert`).
  - Any other reply, raise, exit, throw, or timeout triggers error handling (`c:MallaJobs.jobs_error_delay/2` defaulting to exponential backoff `15` s -> `3_600` s, then `c:MallaJobs.jobs_on_error/3` outside the transaction).
- **Stacking plugins on `MallaJobs`**: Plugins declaring `use Malla.Plugin, plugin_deps: [MallaJobs]` can intercept all insertion paths (`MallaJobs.Worker.insert/2`, `MallaJobs.Worker.insert_direct!/2`, and `{:jobs, jobs}`) via `c:MallaJobs.jobs_before_insert/2`, wrap/route `c:MallaJobs.jobs_process/1` with `:cont` / `{:cont, [job]}`, override `c:MallaJobs.jobs_insert/2` and `c:MallaJobs.jobs_insert_direct!/2`, and observe outcomes via `c:MallaJobs.jobs_on_done/2` and `c:MallaJobs.jobs_on_error/3` (return `:cont` to pass down the chain).
- **Unhandled jobs are errors**: a job that no `c:MallaJobs.jobs_process/1` clause handles (none defined, or all return `:cont`) is kept and retried, never deleted.
- **No payload in errors**: values and messages of Elixir, Erlang, and Ecto errors are replaced or omitted in logs, `last_error`, and `c:MallaJobs.jobs_on_error/3`, but handler messages (`raise "..."`, the `reason` of `{:retry_secs, secs, reason}`) are stored verbatim, so never interpolate payload data in them.
- **Hooks are bounded**: `c:MallaJobs.jobs_error_delay/2`, `c:MallaJobs.jobs_on_done/2`, and `c:MallaJobs.jobs_on_error/3` run in their own process and are killed after `hook_timeout:` ms (default `5_000`), while the partition waits (at `concurrency: N`, only the slot of the job). Hand slow work to another process.
- **Payload atoms must exist on the node that runs the job**: decoding is safe by default (`safe_decode: true`). Prefer strings for data that comes from outside, and set `safe_decode: false` only for trusted tables whose payloads carry atoms of other nodes.
- **Do not swallow retryable errors as `:done`**: returning `:done` on `{:error, _}` permanently deletes the job without retrying.
- **Standardized `MallaJobs.Job` fields**: `job.service` is a `module()` atom (falling back to `String.t()` only if the module atom does not exist on the node) and `job.fire_time` is a UTC `%DateTime{}`.
- **Several nodes**: At `concurrency: N` all the nodes run jobs of every partition and share `concurrency` and `rates`, whose values are for the whole cluster. At `concurrency: 1` each partition runs on one node: partition masters spread evenly over the nodes (`rebalance: true` by default), so never assume that a partition stays on a node, nor keep state for it there.
- **Partitioned rate limits**: `rates:` token buckets apply **per partition**, so cluster throughput is `partitions * count` per period. Sub-second periods schedule coalesced `:wake` timers automatically.
- **Transactional outbox**: Call `jobs_insert_direct!/2` or `MallaJobs.Worker.insert_direct!/2` inside your own `Repo.transaction/1` so domain writes and job rows commit atomically; use `jobs_insert/2` or `MallaJobs.Worker.insert/2` when inserting standalone jobs that must run at once.
- **Service-scoped job access**: `MallaJobs.Worker.get_job/2`, `MallaJobs.Worker.get_jobs/2`, and `MallaJobs.Worker.delete_job/2` only see jobs of the calling service by default (pass `all_services: true` to reach every service). A handler never deletes its own job (`{:error, :job_running}`); it returns `:done`.
- **Service-scoped stats**: `MallaJobs.Worker.get_pending/1`, `MallaJobs.Worker.get_pending_errors/1`, and `MallaJobs.Worker.get_pending_stats/1` scope counts to the service by default (pass `all_services: true` to aggregate the whole table).
