# Building Plugins on Top of MallaJobs

Because `MallaJobs` is a `Malla.Plugin` built with `defcb`, higher-level plugins can depend on it and stack behavior on top of job insertion, processing, retry policies, and completion hooks without modifying `MallaJobs` or duplicating worker logic.

## Declaring a Dependent Plugin

Declare `MallaJobs` in `plugin_deps:` so Malla starts `MallaJobs` before your plugin and includes `MallaJobs` automatically when a service mounts your plugin:

```elixir
defmodule MyApp.JobsAuditPlugin do
  use Malla.Plugin, plugin_deps: [MallaJobs]
end
```

When a service mounts `[MyApp.JobsAuditPlugin]` (or stacks multiple plugins `[LowerPlugin, UpperPlugin]` where `UpperPlugin` declares `plugin_deps: [LowerPlugin]` and `LowerPlugin` declares `plugin_deps: [MallaJobs]`), Malla orders:

- **Configuration (`plugin_config/2`)**: Top-down (`Service` → `UpperPlugin` → `LowerPlugin` → `MallaJobs`), allowing plugins to inject or adjust `:malla_jobs` options (`rates:`, `timeouts:`, etc.) before `MallaJobs` validates them.
- **Startup (`plugin_start/2`)**: Bottom-up (`MallaJobs` starts its workers first, then dependent plugins start).
- **Callbacks (`defcb`)**: Top-down (`Service` → `UpperPlugin` → `LowerPlugin` → `MallaJobs`).
  - Return `:cont` to pass original arguments down the chain, `{:cont, [new_args...]}` to transform arguments before handing off, or any other term to short-circuit and handle the call.
  - Note that the `Service` module itself sits at the top of the `defcb` chain: if the service implements a catch-all clause (for instance on `jobs_process/1`, `jobs_on_done/2`, or `jobs_on_error/3`), it must return `:cont` for cases meant to fall through to plugins below it.

## Pre-Insert Enrichment and Validation (`c:MallaJobs.jobs_before_insert/2`)

Every insertion path — `jobs_insert/2`, `jobs_insert_direct!/2`, `MallaJobs.Worker.insert/2`, `MallaJobs.Worker.insert_direct!/2`, and `{:jobs, jobs}` replacements — invokes `c:MallaJobs.jobs_before_insert/2` with `(jobs, opts)` where `jobs` is always a list and `opts[:source]` is `:insert`, `:direct`, or `:reinsert`.

```elixir
defmodule MyApp.TenantLabelsPlugin do
  use Malla.Plugin, plugin_deps: [MallaJobs]

  defcb jobs_before_insert(jobs, opts) do
    tenant = opts[:tenant] || "default"
    merged_labels = Map.put(opts[:labels] || %{}, "tenant", tenant)
    {:cont, [jobs, Keyword.put(opts, :labels, merged_labels)]}
  end
end
```

To reject an insertion across all three paths, return `{:error, reason}`:

- `MallaJobs.Worker.insert/2` returns `{:error, reason}` without touching PostgreSQL.
- `MallaJobs.Worker.insert_direct!/2` and `{:jobs, jobs}` raise `ArgumentError`, rolling back any enclosing transaction.

You can also override `c:MallaJobs.jobs_insert/2` or `c:MallaJobs.jobs_insert_direct!/2` directly when you want to customize how the service's enqueue helpers behave (both arity-1 variants delegate through `Malla.local/3` to their arity-2 callback counterparts).

## Routing in `c:MallaJobs.jobs_process/1` and Middleware in `service_cb_in/3`

### Handling Plugin-Owned Job Types (`c:MallaJobs.jobs_process/1`)

A plugin can own specific job types (`"cron_tick"`, `"webhook_retry"`, etc.) and let a higher plugin transform them with `{:cont, [job]}` or fall through with `:cont`. In the host service, handle your domain job types and forward unhandled jobs with `:cont` so plugin-owned types reach the plugin. A job that no plugin handles either is recorded as an error and retried:

```elixir
defmodule MyApp.CronMiddlewarePlugin do
  use Malla.Plugin, plugin_deps: [MallaJobs]

  defcb jobs_process(%MallaJobs.Job{type: "cron_tick", payload: spec}) do
    run_cron(spec)
    :done
  end

  defcb jobs_process(_job), do: :cont
end

defmodule MyApp.OrdersService do
  use Malla.Service,
    plugins: [MyApp.CronMiddlewarePlugin],
    malla_jobs: [repo: MyApp.Repo]

  defcb jobs_process(%MallaJobs.Job{type: "order_sync", payload: id}) do
    sync_order(id)
    :done
  end

  # Forward plugin-owned job types down the chain
  defcb jobs_process(_job), do: :cont
end
```

### Wrapping Before the Service via `c:Malla.Plugins.Base.service_cb_in/3`

`MallaJobs.Worker` dispatches `jobs_process/1`, `jobs_before_insert/2`, `jobs_error_delay/2`, `jobs_on_done/2`, and `jobs_on_error/3` through `Malla.local/3`, which invokes `c:Malla.Plugins.Base.service_cb_in/3`. Because services normally leave `service_cb_in/3` to plugins, a middleware plugin can inspect, trace, or transform `%MallaJobs.Job{}` **before** the service's own `jobs_process/1` runs:

```elixir
defmodule MyApp.JobContextPlugin do
  use Malla.Plugin, plugin_deps: [MallaJobs]

  defcb service_cb_in(:jobs_process, [%MallaJobs.Job{} = job], opts) do
    enriched = %{job | labels: Map.put(job.labels, "processed_by_node", to_string(node()))}
    {:cont, [:jobs_process, [enriched], opts]}
  end

  defcb service_cb_in(_fun, _args, _opts), do: :cont
end
```

## Post-Commit Observers and Dead-Letter Hooks

`MallaJobs` invokes `c:MallaJobs.jobs_on_done/2` (for `:ok`, `:snooze`, `:retry`, and `:reinsert`) and `c:MallaJobs.jobs_on_error/3` (for failures and `:discard`) **after** the row-locking PostgreSQL transaction commits.

When stacking multiple plugins or letting downstream plugins observe events as well, return `:cont` from your observer callbacks:

```elixir
defmodule MyApp.DeadLetterPlugin do
  use Malla.Plugin, plugin_deps: [MallaJobs]

  defcb jobs_error_delay(%MallaJobs.Job{errors: errors}, _error) when errors >= 5 do
    :discard
  end

  defcb jobs_error_delay(_job, _error), do: :cont

  defcb jobs_on_error(job, error, :discard) do
    MyApp.DeadLetters.record(job, error)
    :cont
  end

  defcb jobs_on_error(_job, _error, _delay), do: :cont

  defcb jobs_on_done(_job, _outcome), do: :cont
end
```
