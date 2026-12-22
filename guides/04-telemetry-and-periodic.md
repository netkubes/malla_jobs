# Telemetry, Tracing, Queue Inspection, and Periodic Tasks

## Telemetry Events

`MallaJobs` emits all metrics through `Malla.metric/4`, which enriches metadata with `:cluster`, `:node`, `:host`, and `:service`.

| Event | Measurements | Metadata | Emitted When |
|---|---|---|---|
| `[:malla_jobs, :insert]` | `%{value: 1}` | `:part`, `:type`, `:class`, `:op` (`:insert \| :direct \| :reinsert`), `:service` | Each inserted or replaced job |
| `[:malla_jobs, :done]` | `%{value: 1}` | `:op` (`:ok \| :snooze \| :retry \| :reinsert \| :error`), `:part`, `:type`, `:class`, `:service` | Each completed, rescheduled, or failed job |
| `[:malla_jobs, :run]` | `%{counter: 1, duration: ms}` | `:type`, `:outcome` (`:ok \| :snooze \| :retry \| :reinsert \| :error \| :timeout`), `:service` | Every execution attempt (including timeouts and failures) |
| `[:malla_jobs, :held]` | `%{value: count}` | `:part`, `:type`, `:class`, `:service` | Every second per rate-limited type on each worker |

## `Telemetry.Metrics` Reporter Definitions

When `:telemetry_metrics` is installed, `MallaJobs.Telemetry.metrics/1` returns ready-to-use metric definitions for reporters like `TelemetryMetricsPrometheus` or `Phoenix.LiveDashboard`:

```elixir
children = [
  {TelemetryMetricsPrometheus, metrics: MallaJobs.Telemetry.metrics()}
]
```

Pass `extra_tags:` to append tags to every metric, for example the `:cluster`, `:node`, and `:host` metadata added by `Malla.metric/4`:

```elixir
MallaJobs.Telemetry.metrics(extra_tags: [:cluster, :node])
```

Tag values are normalized by `MallaJobs.Telemetry`: `type: nil` becomes `"default"`, and atoms (`:op`, `:outcome`, module names) are converted to strings.

## Distributed Tracing (`Malla.Tracer`)

If the service mounts a tracing plugin implementing `malla_span/3` (such as `Malla.Plugins.Tracer`), the worker wraps each job attempt in a `[:malla_jobs, :run]` span with labels `[job_type: job.type, job_attempt: job.errors]`.

To link a background job span back to an originating trace, include `:trace_base` (or `"trace_base"`) in the job's `payload` map using `Malla.Tracer.get_base/0`:

```elixir
base = Malla.Tracer.get_base()

jobs_insert(%{
  service: MyApp.OrderJobs,
  type: "notify",
  payload: %{order_id: order.id, trace_base: base}
})
```

If an exception escapes `c:MallaJobs.jobs_process/1`, the worker records `{:job_exception, kind}` via `malla_span_error/2`.

## Queue Inspection & Stats

`MallaJobs.Worker` and `MallaJobs` provide direct inspection functions for dashboards and health checks:

- `MallaJobs.Worker.get_pending_stats/1` — single-query summary `%{due: n, scheduled: m, errors: e, oldest_due_age_seconds: age}` scoped to the service (pass `all_services: true` to count across all services in `pending_jobs`).
- `MallaJobs.Worker.get_pending/1` — counts non-failing pending rows (supports `type:` and `due_only: true`).
- `MallaJobs.Worker.get_pending_errors/1` — counts failing rows (`errors > 0`).
- `MallaJobs.Worker.get_job/2`, `MallaJobs.Worker.get_jobs/2`, `MallaJobs.Worker.delete_job/2` — inspect or remove individual rows of the service (pass `all_services: true` to reach the rows of every service, and `decode: false` to inspect payloads without decoding).
- `MallaJobs.Worker.get_master/2` — returns the `:global` master PID for a partition.
- `MallaJobs.get_partitions/1`, `MallaJobs.get_worker_pids/1`, `MallaJobs.get_queues/1`, `MallaJobs.get_memory/1` — inspect local worker processes.

## Node-Local Periodic Task Registry (`MallaJobs.Periodic`)

Many services also run timer-driven work inside GenServers (`Process.send_after/3`) for maintenance tasks such as purging expired tokens or warming caches. `MallaJobs.Periodic` tracks these tasks in a node-local ETS table (`:malla_jobs_periodic`) owned by a dedicated supervised process, while a separate supervised process serializes writes so entries survive server crashes and cluster ops views can list them alongside durable queues.

```elixir
defmodule MyApp.TokenPruner do
  use GenServer

  def init(opts) do
    MallaJobs.Periodic.register(:token_pruner,
      service: MyApp.Auth,
      title: "Prune expired auth tokens",
      every_ms: :timer.minutes(15),
      enabled: true
    )

    schedule_next()
    {:ok, opts}
  end

  def handle_info(:prune, state) do
    next = DateTime.utc_now() |> DateTime.add(15, :minute)

    MallaJobs.Periodic.run(
      :token_pruner,
      fn -> {:ok, MyApp.Auth.prune_expired()} end,
      next_run_at: next
    )

    schedule_next()
    {:noreply, state}
  end
end
```

Collect periodic tasks across all connected nodes with `:erpc.multicall/4`:

```elixir
[node() | Node.list()]
|> :erpc.multicall(MallaJobs.Periodic, :list, [], 4_000)
|> Enum.flat_map(fn
  {:ok, tasks} when is_list(tasks) -> tasks
  _ -> []
end)
```

Entries whose owning process exits are automatically pruned when `MallaJobs.Periodic.list/0` runs. `MallaJobs.Periodic.run/3` also records exceptions, exits, and throws as `{:error, message}` (`last_ok: false`) before re-raising them.
