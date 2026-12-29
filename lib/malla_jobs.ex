defmodule MallaJobs do
  @moduledoc """
  PostgreSQL-backed durable, at-least-once job queue plugin for `Malla.Service`.

  `MallaJobs` stores pending and retrying jobs in a `pending_jobs` table and runs
  them through partitioned cluster-wide workers (`MallaJobs.Worker`). Each partition
  elects one master across the cluster via `:global`, which by default runs its due jobs
  one at a time, in `fire_time` order. With `:concurrency` above `1`, all the nodes run
  jobs of every partition in parallel.

  ## Quick Start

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

        defcb jobs_on_error(job, error, next_delay) do
          Logger.error("Job \#{job.uid} failed (\#{inspect(next_delay)}): \#{error}")
          :ok
        end
      end

  Run the database migration once before starting services that use `MallaJobs`:

      MallaJobs.migrate(MyApp.Repo)

  ## Configuration Options (`:malla_jobs`)

    * `:repo` (`t:module/0`, required) — `Ecto.Repo` module holding `pending_jobs`.
      When `:concurrency` is `1` (the default), its `:pool_size` must be greater
      than `:partitions`, as every running job holds a connection.
    * `:partitions` (`t:pos_integer/0`, default: `1`) — number of partitions
      (`0..(partitions - 1)`) started per service.
    * `:concurrency` (`t:pos_integer/0`, default: `1`) — maximum jobs executed
      concurrently per partition. At `1` (the default), the worker holds a
      `FOR UPDATE SKIP LOCKED` row lock inside a PostgreSQL transaction across
      handler execution, guaranteeing strict FIFO order and instant TCP-drop
      unlocking. Above `1`, the worker uses decoupled lease claims
      (`locked_until` / `locked_by`, added by `MallaJobs.Migrations.PendingJobs01`):
      jobs are claimed in one short statement, zero DB connections are held
      while handlers run, outcomes are written in batches and only by the holder
      of the lease, and strict intra-partition FIFO is relaxed. All the nodes take jobs
      from every partition, and share its `:concurrency` between them. Jobs of a node
      that is lost run again once their lease expires.
    * `:timeout` (`t:pos_integer/0`, default: `15_000`) — default execution timeout
      in milliseconds before the isolated job process (and its linked processes) is killed.
    * `:timeouts` (`%{optional(String.t() | nil) => pos_integer()}`, default: `%{}`) —
      per-type execution timeout overrides in milliseconds.
    * `:hook_timeout` (`t:pos_integer/0`, default: `5_000`) — milliseconds that
      `c:jobs_error_delay/2`, `c:jobs_on_done/2`, and `c:jobs_on_error/3` may each take
      before they are killed. The partition waits for them (with `:concurrency`
      above `1`, only the slot of their job does), so keep them short.
    * `:rates` (`t:MallaJobs.RateLimiter.rates/0`, default: `%{}`) — per-partition
      token-bucket rate limits by job type (`{count, :second | :minute | :hour | ms}`).
      Effective cluster throughput is `partitions * count` per period, whatever the number of nodes. While a type
      is exhausted, the worker scans up to 10,000 due rows of its partition so jobs
      of other types can still advance, and emits `[:malla_jobs, :held]` every second.
    * `:safe_decode` (`t:boolean/0`, default: `true`) — decodes payloads with the
      `[:safe]` option of `:erlang.binary_to_term/2`, so corrupted or untrusted ones cannot
      create atoms. A job whose payload has atoms unknown to the node that runs it fails and
      is retried. Set it to `false` only if the table is trusted and payloads carry atoms
      that come from other nodes.
    * `:serializer` (`t:module/0` | `nil`, default: `nil`) — optional module
      implementing `MallaJobs.Serializer` (`encode/1` and `decode/1`) to replace
      Erlang Term Format serialization (for example with JSON).
    * `:rebalance` (`t:boolean/0` | `t:pos_integer/0`, default: `true`) — spreads the
      partition masters evenly over the nodes running the service. Partitions move
      between two jobs, once the nodes have been the same for 10 seconds, or for the given
      milliseconds, and only those above the share of their node do. With `false`, a
      partition stays on its node until its master ends. It matters with
      `:concurrency` at `1`; above it, all the nodes run jobs of every partition anyway.
    * `:shutdown` (`t:Supervisor.shutdown/0` | `nil`, default: `nil`) — worker
      supervisor shutdown timeout. Defaults to
      `max(timeout, timeouts...) + 2 * hook_timeout + 5_000`
      so in-flight jobs can finish cleanly before a node shuts down.

  ## Execution Contract (`c:jobs_process/1`)

  `c:jobs_process/1` runs in an isolated monitored process while the worker holds
  the row locked inside a PostgreSQL transaction (or leased, with `:concurrency`
  above `1`):

    * `:done` — deletes the job.
    * `{:snooze, secs}` — reschedules the job `secs` seconds later without
      incrementing `errors` or setting `last_error`.
    * `{:retry_secs, secs}` — increments `errors`, records `"retry"`, and
      schedules a retry after `secs` seconds.
    * `{:retry_secs, secs, reason}` — increments `errors`, records `reason`, and
      schedules a retry after `secs` seconds.
    * `{:jobs, jobs}` — deletes the current job and atomically inserts replacement
      jobs in the same transaction, then wakes the target partitions after commit.
    * Any other return value, exception, exit, throw, or timeout, and a job that no
      `c:jobs_process/1` clause handles, increments `errors`,
      records `last_error`, applies `c:jobs_error_delay/2` (default exponential backoff
      from `15` s doubling up to `3_600` s), and invokes `c:jobs_on_error/3` outside
      the transaction.

  See the [Quick Start](guides/01-quick-start.md), [Architecture](guides/02-architecture.md),
  [Retries and Rate Limiting](guides/03-retries-and-rate-limiting.md), and
  [Building Plugins](guides/06-building-plugins.md) guides for details.
  """

  require Logger

  # If MallaEcto is included in this service, start it first
  use Malla.Plugin, plugin_deps: [{MallaEcto, optional: true}]

  @optional_callbacks [
    jobs_insert: 1,
    jobs_insert: 2,
    jobs_insert_direct!: 1,
    jobs_insert_direct!: 2,
    jobs_before_insert: 2,
    jobs_process: 1,
    jobs_on_done: 2,
    jobs_on_error: 3,
    jobs_error_delay: 2
  ]

  ## ===================================================================
  ## API
  ## ===================================================================

  @doc "Returns the ordered list of Ecto migration modules required by `MallaJobs`."
  @spec migrations() :: [module()]
  def migrations(), do: [MallaJobs.Migrations.PendingJobs00, MallaJobs.Migrations.PendingJobs01]

  @doc """
  Runs all `MallaJobs` migrations (`migrations/0`) on `repo` in order.

  Each migration is a no-op if already applied. Extra `opts` are passed to
  `Ecto.Migrator.up/4`. Returns `:ok` when at least one migration ran, or
  `:already_up` when all migrations were already applied.
  """
  @spec migrate(Ecto.Repo.t(), keyword()) :: :ok | :already_up
  def migrate(repo, opts \\ []) do
    results =
      for mod <- migrations(),
          do: Ecto.Migrator.up(repo, to_integer(mod.version()), mod, opts)

    if Enum.all?(results, &(&1 == :already_up)), do: :already_up, else: :ok
  end

  @doc "Returns the configured number of partitions for `srv_id`, or `0` if not started."
  @spec get_partitions(Malla.id()) :: non_neg_integer()
  def get_partitions(srv_id), do: cached_config(srv_id) |> elem(1)

  @doc "Returns the total message queue length across all local workers of `srv_id`."
  @spec get_queues(Malla.id()) :: non_neg_integer()
  def get_queues(srv_id) do
    get_worker_pids(srv_id)
    |> Enum.reduce(0, fn {_pos, pid}, acc ->
      case Process.info(pid, :message_queue_len) do
        {:message_queue_len, messages} -> acc + messages
        nil -> acc
      end
    end)
  end

  @doc "Returns the total BEAM memory in bytes used by all local workers of `srv_id`."
  @spec get_memory(Malla.id()) :: non_neg_integer()
  def get_memory(srv_id) do
    get_worker_pids(srv_id)
    |> Enum.reduce(0, fn {_pos, pid}, acc ->
      case Process.info(pid, :memory) do
        {:memory, memory} -> acc + memory
        nil -> acc
      end
    end)
  end

  @doc """
  Returns `{partition, pid}` tuples for all alive local worker processes of `srv_id`.

  Raises `RuntimeError` if `srv_id` or its `MallaJobs` plugin supervisor is not started.
  """
  @spec get_worker_pids(Malla.id()) :: [{non_neg_integer(), pid()}]
  def get_worker_pids(srv_id) do
    case Malla.Service.get_plugin_sup(srv_id, __MODULE__) do
      sup_pid when is_pid(sup_pid) ->
        for {pos, pid, _, _} <- Supervisor.which_children(sup_pid),
            is_pid(pid),
            do: {pos, pid}

      _ ->
        raise "Service is not started"
    end
  end

  @doc """
  Waits up to `tries` half-second intervals for `repo` to appear in `Ecto.Repo.all_running/0`.
  """
  @spec wait_repo(module(), non_neg_integer()) :: :ok | {:error, :repo_not_available}
  def wait_repo(repo, tries \\ 10)

  def wait_repo(repo, tries) when is_integer(tries) and tries > 0 do
    if Enum.member?(Ecto.Repo.all_running(), repo) do
      :ok
    else
      Logger.info("Waiting for repo #{inspect(repo)} to be available...")
      Process.sleep(500)
      wait_repo(repo, tries - 1)
    end
  end

  def wait_repo(_repo, _tries), do: {:error, :repo_not_available}

  @doc false
  def cached_config(srv_id), do: :persistent_term.get({__MODULE__, srv_id, :config}, {nil, 0})

  @doc false
  def cached_opts(srv_id), do: :persistent_term.get({__MODULE__, srv_id, :opts}, [])

  @doc false
  def cached_hooks(srv_id) do
    case :persistent_term.get({__MODULE__, srv_id, :hooks}, nil) do
      nil -> detect_hooks(srv_id)
      hooks -> hooks
    end
  end

  @doc false
  def detect_hooks(srv_id) do
    if Code.ensure_loaded?(srv_id) and function_exported?(srv_id, :service, 0) do
      cbs = Map.new(srv_id.service().callbacks)
      custom_cb_in? = custom_cb?(cbs, {:service_cb_in, 3}, Malla.Plugins.Base)

      %{
        cb_in: custom_cb_in?,
        before_insert: custom_cb_in? or custom_cb?(cbs, {:jobs_before_insert, 2}, __MODULE__),
        on_done: custom_cb_in? or custom_cb?(cbs, {:jobs_on_done, 2}, __MODULE__),
        on_error: custom_cb_in? or custom_cb?(cbs, {:jobs_on_error, 3}, __MODULE__),
        error_delay: custom_cb_in? or custom_cb?(cbs, {:jobs_error_delay, 2}, __MODULE__),
        span: function_exported?(srv_id, :malla_span, 3),
        span_error: function_exported?(srv_id, :malla_span_error, 2)
      }
    else
      loaded? = Code.ensure_loaded?(srv_id)

      %{
        cb_in: loaded? and function_exported?(srv_id, :service_cb_in, 3),
        before_insert: loaded? and function_exported?(srv_id, :jobs_before_insert, 2),
        on_done: loaded? and function_exported?(srv_id, :jobs_on_done, 2),
        on_error: loaded? and function_exported?(srv_id, :jobs_on_error, 3),
        error_delay: loaded? and function_exported?(srv_id, :jobs_error_delay, 2),
        span: loaded? and function_exported?(srv_id, :malla_span, 3),
        span_error: loaded? and function_exported?(srv_id, :malla_span_error, 2)
      }
    end
  end

  defp custom_cb?(cbs, key, default_mod) do
    case Map.get(cbs, key) do
      [{^default_mod, _}] -> false
      nil -> false
      _ -> true
    end
  end

  ## ===================================================================
  ## Plugin callbacks
  ## ===================================================================

  @impl true
  def plugin_config(_srv_id, config) do
    case Keyword.get_values(config, :malla_jobs) do
      [] ->
        :ok

      [plugin_config] ->
        schema = [
          partitions: [type: :pos_integer, default: 1],
          concurrency: [type: :pos_integer, default: 1],
          repo: [type: :atom, required: true],
          # ms a job may run before it is killed, and per job type
          timeout: [type: :pos_integer, default: 15_000],
          timeouts: [type: {:map, {:or, [:string, nil]}, :pos_integer}, default: %{}],
          # ms each of the hooks around a job may run before it is killed
          hook_timeout: [type: :pos_integer, default: 5_000],
          # %{type => {count, :second | :minute | :hour | ms}}, per partition
          rates: [type: {:custom, __MODULE__, :validate_rates, []}, default: %{}],
          safe_decode: [type: :boolean, default: true],
          serializer: [type: {:custom, __MODULE__, :validate_serializer, []}, default: nil],
          # `true` is after 10 s without changes in the cluster
          rebalance: [type: {:or, [:boolean, :pos_integer]}, default: true],
          shutdown: [
            type: {:or, [:pos_integer, {:in, [nil, :infinity, :brutal_kill]}]},
            default: nil
          ]
        ]

        case NimbleOptions.validate(plugin_config, schema) do
          {:ok, opts} ->
            {:ok, Keyword.put(config, :malla_jobs, opts)}

          {:error, error} ->
            {:error, error}
        end

      _ ->
        {:error, :multi_config_not_allowed}
    end
  end

  @impl true
  def plugin_start(srv_id, config) do
    case config[:malla_jobs] do
      nil ->
        :ok

      opts ->
        repo = opts[:repo]

        case wait_repo(repo, 10) do
          :ok ->
            partitions = Keyword.get(opts, :partitions, 1)
            concurrency = Keyword.get(opts, :concurrency, 1)
            timeout = Keyword.get(opts, :timeout, 15_000)
            timeouts = Keyword.get(opts, :timeouts, %{})
            hook_timeout = Keyword.get(opts, :hook_timeout, 5_000)

            shutdown =
              case Keyword.get(opts, :shutdown) do
                # a failed job calls two hooks: `jobs_error_delay/2` and `jobs_on_error/3`
                nil -> Enum.max([timeout | Map.values(timeouts)]) + 2 * hook_timeout + 5_000
                custom -> custom
              end

            worker_opts =
              Keyword.take(opts, [
                :concurrency,
                :timeout,
                :timeouts,
                :hook_timeout,
                :rates,
                :safe_decode,
                :serializer,
                :rebalance
              ])

            children =
              for pos <- 0..(partitions - 1)//1,
                  do: %{
                    id: pos,
                    start: {MallaJobs.Worker, :start_link, [{srv_id, repo, pos, worker_opts}]},
                    shutdown: shutdown
                  }

            warn_small_pool(srv_id, repo, partitions, concurrency)
            :persistent_term.put({__MODULE__, srv_id, :config}, {repo, partitions})

            :persistent_term.put(
              {__MODULE__, srv_id, :opts},
              Keyword.take(opts, [:safe_decode, :serializer])
            )

            :persistent_term.put({__MODULE__, srv_id, :hooks}, detect_hooks(srv_id))

            {:ok, children: children}

          {:error, error} ->
            {:error, error}
        end
    end
  end

  # In concurrency: 1 mode, each partition holds a connection while its job runs.
  # With no more connections than partitions, handlers that use the same repo wait for each other.
  defp warn_small_pool(srv_id, repo, partitions, 1) do
    case pool_size(repo) do
      size when is_integer(size) and size <= partitions ->
        Logger.warning(
          "MallaJobs: #{inspect(repo)} has #{size} connections for the #{partitions} partitions of " <>
            "#{inspect(srv_id)}, and each running job holds one. Handlers that use this repo may " <>
            "block: set :pool_size to at least #{2 * partitions + 1}"
        )

      _ ->
        :ok
    end
  end

  defp warn_small_pool(_srv_id, _repo, _partitions, _concurrency), do: :ok

  defp pool_size(repo) do
    %{opts: opts} = Ecto.Adapter.lookup_meta(repo)
    opts[:pool_size]
  rescue
    _ -> nil
  end

  @impl true
  def plugin_updated(_srv_id, old_config, new_config),
    do:
      if(
        normalize_config(old_config) == normalize_config(new_config),
        do: :ok,
        else: {:ok, restart: true}
      )

  defp normalize_config(config) do
    config
    |> Keyword.get_values(:malla_jobs)
    |> Enum.map(fn
      opts when is_list(opts) -> Enum.sort(opts)
      other -> other
    end)
  end

  @impl true
  def plugin_stop(srv_id, _config) do
    :persistent_term.erase({__MODULE__, srv_id, :config})
    :persistent_term.erase({__MODULE__, srv_id, :opts})
    :persistent_term.erase({__MODULE__, srv_id, :hooks})
    :ok
  end

  ## ===================================================================
  ## Offered callbacks
  ## ===================================================================

  @type job_req :: MallaJobs.Job.job_req()
  @type job :: MallaJobs.Job.t()

  @doc """
  Inserts one or more jobs into the database for processing.

  Delegates through the service callback chain to `c:jobs_insert/2`.
  """
  @callback jobs_insert(job_req() | job() | [job_req() | job()]) ::
              {:ok, [String.t()]} | {:error, term()} | Malla.cont()
  defcb jobs_insert(jobs), do: Malla.local(:jobs_insert, [jobs, []])

  @doc """
  Inserts a job or list of jobs with extra `MallaJobs.Worker.insert/2` options.

  Returns `{:ok, uids}` when the service is `:running`, or `{:error, :service_not_available}`
  otherwise. See `t:MallaJobs.Job.job_req/0` for accepted job fields and
  `MallaJobs.Worker.insert/2` for error values.
  """
  @callback jobs_insert(job_req() | job() | [job_req() | job()], keyword()) ::
              {:ok, [String.t()]} | {:error, term()} | Malla.cont()
  defcb jobs_insert(jobs, opts) do
    srv_id = Malla.get_service_id!()

    if srv_id.get_status() == :running do
      MallaJobs.Worker.insert(jobs, Keyword.put(opts, :service_id, srv_id))
    else
      {:error, :service_not_available}
    end
  end

  @doc """
  Inserts one or more jobs directly via the configured repo without waking workers.

  Delegates through the service callback chain to `c:jobs_insert_direct!/2`.
  """
  @callback jobs_insert_direct!(job_req() | job() | [job_req() | job()]) ::
              {:ok, [String.t()]} | Malla.cont()
  defcb jobs_insert_direct!(jobs), do: Malla.local(:jobs_insert_direct!, [jobs, []])

  @doc """
  Inserts one or more jobs directly via the configured repo (transactional outbox).

  Calls `MallaJobs.Worker.insert_direct!/2` for the current service.
  """
  @callback jobs_insert_direct!(job_req() | job() | [job_req() | job()], keyword()) ::
              {:ok, [String.t()]} | Malla.cont()
  defcb jobs_insert_direct!(jobs, opts) do
    srv_id = Malla.get_service_id!()
    MallaJobs.Worker.insert_direct!(jobs, Keyword.put(opts, :service_id, srv_id))
  end

  @doc """
  Hook invoked before persisting jobs on every insertion path (`MallaJobs.Worker.insert/2`,
  `MallaJobs.Worker.insert_direct!/2`, and `{:jobs, jobs}` replacements).

  `jobs` is always a list of job requests/structs and `opts[:source]` indicates the origin
  (`:insert`, `:direct`, or `:reinsert`). Plugins can enrich or validate jobs by returning
  `{:cont, [new_jobs, new_opts]}` or `:cont`, short-circuit with `{:ok, new_jobs, new_opts}`,
  or reject the insertion with `{:error, reason}`.
  """
  @callback jobs_before_insert([job_req() | job()], keyword()) ::
              {:ok, [job_req() | job()], keyword()} | {:error, term()} | Malla.cont()
  defcb jobs_before_insert(jobs, opts), do: {:ok, jobs, opts}

  @doc """
  Optional hook invoked outside the locking transaction after a job completes or
  is rescheduled (`:ok`, `:snooze`, `:retry`, or `:reinsert`).

  Runs in a process of its own, killed after `:hook_timeout` milliseconds, and the
  partition waits for it. Exceptions and exits raised here are caught and ignored. Plugins overriding this
  hook should return `:cont` so downstream plugins and the service also observe it.
  """
  @callback jobs_on_done(job(), :ok | :snooze | :retry | :reinsert) :: any() | Malla.cont()
  defcb jobs_on_done(_job, _outcome), do: :ok

  @doc """
  Optional hook invoked outside the locking transaction when a job fails or times out.

  Receives `(job, error, next_delay)`, where `next_delay` is either the retry delay
  in seconds (`non_neg_integer()`) or `:discard` when discarded by `c:jobs_error_delay/2`.
  `job.errors` is the number of failures before the current attempt (`0` on the first
  failure), and `job.last_error` and `job.fire_time` reflect the row before this update.
  Runs in a process of its own, killed after `:hook_timeout` milliseconds, and the
  partition waits for it. Exceptions and exits raised here are caught and ignored. Plugins overriding this
  hook should return `:cont` so downstream plugins and the service also observe it.
  """
  @callback jobs_on_error(job(), String.t(), non_neg_integer() | :discard) ::
              any() | Malla.cont()
  defcb jobs_on_error(_job, _error, _next_delay), do: :ok

  @doc """
  Optional hook controlling retry backoff when a job fails or times out.

  Return values:

    * `:default` — keeps the built-in exponential backoff (`15` s doubling up to `3_600` s).
    * `{:retry, secs}` — schedules the next attempt in `secs` seconds (`secs >= 0`).
    * `:discard` — deletes the job from `pending_jobs` instead of retrying.

  Runs in a process of its own while the job's row is still locked, so it must not update
  that row. `job.errors` is the number of failures before the current attempt (`0` on the
  first failure), and `job.last_error` and `job.fire_time` reflect the row before this update.
  If it fails or takes more than `:hook_timeout` milliseconds, `:default` applies.
  """
  @callback jobs_error_delay(job(), String.t()) ::
              :default | {:retry, non_neg_integer()} | :discard | Malla.cont()
  defcb jobs_error_delay(_job, _error), do: :default

  @doc """
  Processes a dequeued `%MallaJobs.Job{}`.

  Runs in an isolated monitored process while the partition worker holds the job's
  row locked inside a database transaction (`FOR UPDATE SKIP LOCKED`), which applies
  the return value:

    * `:done` — deletes the job from `pending_jobs`.
    * `{:snooze, secs}` — reschedules the job `secs` seconds later without
      incrementing `errors` or writing `last_error`.
    * `{:retry_secs, secs}` — increments `errors`, records `"retry"`, and
      schedules a retry after `secs` seconds.
    * `{:retry_secs, secs, reason}` — increments `errors`, records `reason` in
      `last_error`, and schedules a retry after `secs` seconds.
    * `{:jobs, jobs}` — deletes the current job and atomically inserts the
      replacement jobs in the same transaction.

  Any other return value, exception, exit, throw, or timeout marks the job as failed,
  increments `errors`, schedules a retry using `c:jobs_error_delay/2`, and invokes
  `c:jobs_on_error/3`.

  A job that nobody handles (the service has no `c:jobs_process/1`, or every clause that
  matched returned `:cont`) fails in the same way, so it is kept and retried instead of
  being lost. Return `:discard` from `c:jobs_error_delay/2` to drop such jobs.

  Delivery is at-least-once: external writes performed by the handler are not rolled
  back if the transaction subsequently fails, so handlers must be idempotent.
  """
  @callback jobs_process(job()) ::
              :done
              | {:snooze, non_neg_integer()}
              | {:retry_secs, non_neg_integer()}
              | {:retry_secs, non_neg_integer(), term()}
              | {:jobs, job_req() | job() | [job_req() | job()]}
              | Malla.cont()
  defcb jobs_process(_job), do: :unhandled

  ## ===================================================================
  ## Internal
  ## ===================================================================

  @doc false
  def validate_rates(rates) do
    case MallaJobs.RateLimiter.validate(rates) do
      :ok -> {:ok, rates}
      {:error, error} -> {:error, error}
    end
  end

  @doc false
  def validate_serializer(nil), do: {:ok, nil}

  def validate_serializer(mod) when is_atom(mod) do
    case Code.ensure_loaded(mod) do
      {:module, ^mod} ->
        if function_exported?(mod, :encode, 1) and function_exported?(mod, :decode, 1) do
          {:ok, mod}
        else
          {:error, "#{inspect(mod)} must export encode/1 and decode/1 (MallaJobs.Serializer)"}
        end

      {:error, reason} ->
        {:error, "cannot load serializer #{inspect(mod)}: #{inspect(reason)}"}
    end
  end

  def validate_serializer(other) do
    {:error, "serializer must be nil or a MallaJobs.Serializer module, got: #{inspect(other)}"}
  end

  defp to_integer(int) when is_integer(int), do: int
  defp to_integer(str) when is_binary(str), do: String.to_integer(str)
end
