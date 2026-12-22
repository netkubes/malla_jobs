defmodule MallaJobs.Periodic do
  @moduledoc """
  Node-local registry for timer-driven periodic tasks outside the durable job queue.

  Processes that run periodic work on a timer (for example via `Process.send_after/3`
  or `:timer.send_interval/2`) can register themselves here and record each run so
  cluster dashboards or ops tools can collect them across nodes via `:erpc.multicall/4`
  alongside `MallaJobs` queues:

      MallaJobs.Periodic.register(:readings_archiver,
        service: MyApp.Readings,
        title: "Archive old readings",
        every_ms: :timer.hours(1),
        enabled: enabled?()
      )

      MallaJobs.Periodic.run(:readings_archiver, fn ->
        do_archive()
      end)

  Entries live in a public ETS table (`:malla_jobs_periodic`) owned by
  the `:malla_jobs` OTP application. Nothing here schedules or executes tasks automatically.
  """

  @type id :: atom()
  @type task :: %{
          id: id(),
          service: module() | nil,
          title: String.t(),
          every_ms: pos_integer() | nil,
          enabled: boolean(),
          pid: pid(),
          node: node(),
          registered_at: DateTime.t(),
          last_run_at: DateTime.t() | nil,
          last_ms: non_neg_integer() | nil,
          last_result: String.t() | nil,
          last_ok: boolean() | nil,
          next_run_at: DateTime.t() | nil
        }

  alias MallaJobs.Periodic.Server

  @doc """
  Registers the task `id` on this node for the calling process.

  Options: `:service`, `:title`, `:every_ms`, `:enabled` (default `true`), `:next_run_at`.
  Re-registering an existing `id` replaces the previous entry.
  """
  @spec register(id(), keyword()) :: :ok
  def register(id, opts \\ []) when is_atom(id) do
    Server.ensure_started()
    GenServer.call(Server, {:register, id, self(), opts})
  end

  @doc "Removes task `id` from this node's registry."
  @spec unregister(id()) :: :ok
  def unregister(id) when is_atom(id) do
    Server.ensure_started()
    GenServer.call(Server, {:unregister, id})
  end

  @doc """
  Reports a completed run of `id`.

  `:ok` and `{:ok, _}` count as successful (`last_ok: true`); `:error` and `{:error, _}`
  count as failed (`last_ok: false`); any other value counts as successful. Options:
  `:ms` (duration in milliseconds) and `:next_run_at` (`DateTime.t()` or `nil` to clear).
  Unknown task ids are ignored.
  """
  @spec ran(id(), term(), keyword()) :: :ok
  def ran(id, result, opts \\ []) when is_atom(id) do
    Server.ensure_started()
    GenServer.call(Server, {:ran, id, result, opts})
  end

  @doc "Updates `:enabled` and/or `:next_run_at` on a registered task `id`."
  @spec update(id(), keyword()) :: :ok
  def update(id, opts) when is_atom(id) do
    Server.ensure_started()
    GenServer.call(Server, {:update, id, opts})
  end

  @doc """
  Returns all tasks registered on this node whose owning process is alive, sorted by `id`.

  Entries whose owning process has died are pruned lazily from ETS.
  """
  @spec list() :: [task()]
  def list() do
    table = Server.ensure_started()

    table
    |> :ets.tab2list()
    |> Enum.flat_map(fn {_id, %{pid: pid} = task} = entry ->
      if Process.alive?(pid) do
        [task]
      else
        :ets.delete_object(table, entry)
        []
      end
    end)
    |> Enum.sort_by(& &1.id)
  end

  @doc """
  Executes `fun`, measures its duration, records the result via `ran/3`, and returns it.

  Any raised exception, exit, or throw is recorded as `{:error, message}` and
  re-raised or re-thrown with its original stacktrace.
  """
  @spec run(id(), (-> result), keyword()) :: result when result: term()
  def run(id, fun, opts \\ []) when is_atom(id) and is_function(fun, 0) do
    started = System.monotonic_time(:millisecond)

    try do
      result = fun.()
      ms = System.monotonic_time(:millisecond) - started
      ran(id, result, Keyword.put(opts, :ms, ms))
      result
    catch
      kind, reason ->
        ms = System.monotonic_time(:millisecond) - started
        message = Exception.format_banner(kind, reason)
        ran(id, {:error, message}, Keyword.put(opts, :ms, ms))
        :erlang.raise(kind, reason, __STACKTRACE__)
    end
  end
end
