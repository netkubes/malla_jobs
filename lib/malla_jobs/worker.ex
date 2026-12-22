defmodule MallaJobs.Worker do
  @moduledoc """
  Partitioned durable job worker and queue operations.

  `MallaJobs` starts one `MallaJobs.Worker` `GenServer` per partition on every node
  running the service. Across the cluster, one worker per partition elects itself
  master via `:global` (`{MallaJobs.Worker, srv_id, partition}`).

  The partition master polls due jobs (`fire <= now`, oldest first, up to 100 per
  batch), locks each row individually inside a database transaction using
  `FOR UPDATE SKIP LOCKED`, executes `c:MallaJobs.jobs_process/1` in an isolated
  monitored process, and applies the outcome before releasing the lock.

  Delivery is at-least-once: external writes performed by a job handler are not
  part of the worker's row-locking transaction, so handlers must be idempotent.
  """

  require Logger
  use GenServer
  use Malla.Tracer
  import Ecto.Query

  alias MallaJobs.{ErrorText, Job, RateLimiter}

  @table "pending_jobs"
  # jobs taken from the database at a time; a full batch is followed by another
  @batch 100
  # rows of an insert statement: PostgreSQL takes 65,535 parameters, and a row has 9
  @insert_rows 5_000
  # default `:timeout` of the operations of a repo
  @ecto_timeout 15_000
  # batches in one go before letting the mailbox in
  @max_batches 10
  # due rows a query looks through while some type is held back by its rate
  @scan_window 10_000
  # in the dictionary of the process of a job, its uid
  @running_key :"$malla_jobs_running"
  @tick_ms 1_000
  @master_check_ms 5_000
  # wait for another node to tell the partitions of a service
  @remote_config_ms 1_000
  # time between two looks at the database for problems (see `check_database/1`)
  @check_ms 300_000
  @check_retry_ms 5_000
  @call_timeout 15_000
  # time `jobs_error_delay/2`, `jobs_on_done/2`, and `jobs_on_error/3` may take
  @hook_timeout 5_000
  # time a job's transaction may take on top of the job's own timeout
  @tx_margin_ms 15_000
  # wait after an error: base doubling with each error, capped
  @error_base_secs 15
  @error_max_secs 3_600
  @max_error_size 4_000

  ## ===================================================================
  ## API
  ## ===================================================================

  @type job_req :: MallaJobs.Job.job_req()
  @type insert_opt ::
          {:service_id, Malla.id()}
          | {:labels, map()}
          | {:partition, non_neg_integer()}
          | {atom(), term()}
  @type scope_opt :: {:service_id, Malla.id()} | {:all_services, boolean()}
  @type query_opt ::
          {:service_id, Malla.id()}
          | {:is_prefix, boolean()}
          | {:decode, boolean()}
          | {:all_services, boolean()}
  @type pending_opt ::
          {:service_id, Malla.id()}
          | {:type, String.t()}
          | {:due_only, boolean()}
          | {:all_services, boolean()}
  @type stats :: %{
          due: non_neg_integer(),
          scheduled: non_neg_integer(),
          errors: non_neg_integer(),
          oldest_due_age_seconds: non_neg_integer()
        }

  @doc """
  Inserts one or more jobs and wakes the partition master so due jobs run immediately.

  Jobs without an explicit `:partition` share a randomly chosen partition per target
  service for the entire batch. Executes in the caller process and returns `{:ok, uids}`,
  `{:error, :service_not_available}` when `MallaJobs` is not started on this node,
  `{:error, {:invalid_partition, p}}`, or `{:error, reason}` if the database rejects
  the insert.
  """
  @spec insert(job_req() | Job.t() | [job_req() | Job.t()], [insert_opt()]) ::
          {:ok, [String.t()]} | {:error, term()}
  def insert(jobs, opts \\ []) do
    srv_id = Malla.get_service_id!(opts)

    case MallaJobs.cached_config(srv_id) do
      {repo, partitions} when repo != nil and is_integer(partitions) and partitions > 0 ->
        ser_opts = ser_opts_for(srv_id)

        with {:ok, new_jobs, new_opts} <-
               run_before_insert(srv_id, jobs, Keyword.put_new(opts, :source, :insert)) do
          if new_jobs == [] do
            {:ok, []}
          else
            with {:ok, fields} <-
                   prepare_fields(new_jobs, new_opts, srv_id, {partitions, ser_opts}) do
              try do
                insert_rows!(repo, fields)
                metric_insert(fields, :insert, srv_id)
                wake(srv_id, fields)
                {:ok, Enum.map(fields, & &1.uid)}
              rescue
                e -> {:error, e}
              catch
                :exit, reason -> {:error, {:exit, reason}}
              end
            end
          end
        end

      _ ->
        {:error, :service_not_available}
    end
  end

  @doc """
  Inserts one or more jobs directly via the configured repo without waking workers.

  Intended for the transactional outbox pattern: when called inside the caller's
  `Repo.transaction/1`, the jobs are committed or rolled back atomically with the
  domain writes. Raises `ArgumentError` if `MallaJobs` is not started, a partition
  is invalid, or `c:MallaJobs.jobs_before_insert/2` rejects the batch.
  """
  @spec insert_direct!(job_req() | Job.t() | [job_req() | Job.t()], [insert_opt()]) ::
          {:ok, [String.t()]}
  def insert_direct!(jobs, opts \\ []) do
    srv_id = Malla.get_service_id!(opts)
    {repo, partitions} = require_config!(srv_id)
    ser_opts = ser_opts_for(srv_id)

    {new_jobs, new_opts} =
      case run_before_insert(srv_id, jobs, Keyword.put_new(opts, :source, :direct)) do
        {:ok, new_jobs, new_opts} ->
          {new_jobs, new_opts}

        {:error, reason} ->
          raise ArgumentError, "jobs_before_insert rejected jobs: #{ErrorText.shape(reason)}"
      end

    if new_jobs == [] do
      {:ok, []}
    else
      fields =
        case prepare_fields(new_jobs, new_opts, srv_id, {partitions, ser_opts}) do
          {:ok, fields} ->
            fields

          {:error, {:invalid_partition, p}} ->
            raise ArgumentError, "invalid partition #{inspect(p)}"
        end

      insert_rows!(repo, fields)
      metric_insert(fields, :direct, srv_id)
      uids = for %{uid: uid} <- fields, do: uid
      {:ok, uids}
    end
  end

  # all the rows or none, whatever the number of statements
  defp insert_rows!(repo, rows) do
    opts = [telemetry_options: [no_debug_query: true]]

    case Enum.chunk_every(rows, @insert_rows) do
      [chunk] ->
        {_, nil} = repo.insert_all(@table, chunk, opts)

      chunks ->
        # `:infinity` is greater than any number
        timeout = max(repo_timeout(repo), length(chunks) * @ecto_timeout)

        {:ok, _} =
          repo.transaction(
            fn ->
              for chunk <- chunks, do: {_, nil} = repo.insert_all(@table, chunk, opts)
            end,
            timeout: timeout
          )
    end

    :ok
  end

  # the one that the repo would use for a transaction
  defp repo_timeout(repo) do
    %{opts: opts} = Ecto.Adapter.lookup_meta(repo.get_dynamic_repo())
    repo.default_options(:transaction)[:timeout] || opts[:timeout] || @ecto_timeout
  end

  @doc """
  Fetches a pending job by `uid`.

  Scoped to the calling service by default (`all_services: true` disables service scoping).
  Returns `{:ok, %MallaJobs.Job{}}`, `{:error, :job_not_found}`, or
  `{:error, :service_not_available}` when `MallaJobs` is not started for the service.
  A payload that cannot be decoded comes back as `{:error, :undecodable}`.
  Pass `decode: false` in `opts` to return the raw stored payload binary.
  """
  @spec get_job(String.t(), [query_opt()]) ::
          {:ok, Job.t()} | {:error, :job_not_found | :service_not_available}
  def get_job(uid, opts \\ []) do
    srv_id = Malla.get_service_id!(opts)

    case MallaJobs.cached_config(srv_id) do
      {repo, partitions} when repo != nil and is_integer(partitions) and partitions > 0 ->
        case get_jobs(uid, [{:is_prefix, false} | opts]) do
          [] -> {:error, :job_not_found}
          [job | _] -> {:ok, job}
        end

      _ ->
        {:error, :service_not_available}
    end
  end

  @doc """
  Fetches pending jobs matching `uid` (exact match by default, or prefix match when
  `is_prefix: true`).

  Note that `is_prefix: true` issues a `LIKE 'prefix%'` query, which on non-`"C"` PostgreSQL
  collations may perform a sequential scan without a `varchar_pattern_ops` index on `uid`.

  Scoped to the calling service by default (`all_services: true` disables service scoping).
  A payload that cannot be decoded comes back as `{:error, :undecodable}`, and does not
  affect the other jobs.
  Pass `decode: false` in `opts` to skip payload decoding and return the raw binary.
  Raises `ArgumentError` if `MallaJobs` is not started for the service.
  """
  @spec get_jobs(String.t(), [query_opt()]) :: [Job.t()]
  def get_jobs(uid, opts \\ []) do
    srv_id = Malla.get_service_id!(opts)
    {repo, _partitions} = require_config!(srv_id)
    ser_opts = ser_opts_for(srv_id)
    decode? = Keyword.get(opts, :decode, true)
    q = get_jobs_query(uid, srv_id, opts)

    results = repo.all(q, telemetry_options: [no_debug_query: true])

    for [uid, service, type, labels, payload, partition, errors, last_error, fire] <- results do
      service_mod = service_module(service)

      %Job{
        uid: uid,
        service: service_mod,
        type: type,
        fire_time: to_utc_datetime(fire),
        partition: partition,
        labels: labels,
        payload:
          if(decode?,
            do: decode_or_error(payload, row_ser_opts(service_mod, srv_id, ser_opts)),
            else: payload
          ),
        errors: errors,
        last_error: last_error
      }
    end
  end

  @doc """
  Deletes a pending job by `uid`.

  Scoped to the calling service by default (`all_services: true` disables service scoping).
  Returns `:ok`, `{:error, :job_not_found}`, or `{:error, :service_not_available}`
  if `MallaJobs` is not started for the service.

  A running job is locked, so deleting it waits until it ends. A handler that deletes its
  own job would wait for itself: it gets `{:error, :job_running}` at once, also from a
  `Task` it started. Return `:done` from the handler instead.
  """
  @spec delete_job(String.t(), [scope_opt()]) ::
          :ok | {:error, :job_not_found | :job_running | :service_not_available}
  def delete_job(uid, opts \\ []) do
    srv_id = Malla.get_service_id!(opts)

    case MallaJobs.cached_config(srv_id) do
      {repo, partitions} when repo != nil and is_integer(partitions) and partitions > 0 ->
        if running_here?(uid) do
          {:error, :job_running}
        else
          case repo.delete_all(delete_job_query(uid, srv_id, opts)) do
            {n, nil} when n >= 1 -> :ok
            {0, nil} -> {:error, :job_not_found}
          end
        end

      _ ->
        {:error, :service_not_available}
    end
  end

  # whether this process, or the one that started this task, is running job `uid`
  defp running_here?(uid) do
    Process.get(@running_key) == uid or
      Enum.any?(Process.get(:"$callers", []), fn pid ->
        with true <- is_pid(pid) and node(pid) == node(),
             {:dictionary, dictionary} <- Process.info(pid, :dictionary) do
          List.keyfind(dictionary, @running_key, 0) == {@running_key, uid}
        else
          _ -> false
        end
      end)
  end

  @doc false
  def get_jobs_query(uid, srv_id, opts \\ []) do
    q =
      from(e in @table,
        select: [
          e.uid,
          e.service,
          e.type,
          e.labels,
          e.payload,
          e.partition,
          e.errors,
          e.last_error,
          e.fire
        ]
      )
      |> scope_service(srv_id, opts)

    if opts[:is_prefix] do
      where(q, [e], like(e.uid, ^(escape_like(uid) <> "%")))
    else
      where(q, [e], e.uid == ^uid)
    end
  end

  @doc false
  def delete_job_query(uid, srv_id, opts \\ []) do
    from(e in @table, where: e.uid == ^uid)
    |> scope_service(srv_id, opts)
  end

  @doc """
  Counts non-failing pending jobs (`errors == 0`) for the service.

  Options: `:service_id`, `:type`, `:due_only` (`true` to count only `fire <= now`),
  and `:all_services` (`true` to aggregate across all services sharing the table).
  """
  @spec get_pending([pending_opt()]) :: non_neg_integer()
  def get_pending(opts \\ []) do
    srv_id = Malla.get_service_id!(opts)
    {repo, _partitions} = require_config!(srv_id)

    q =
      from(e in @table, select: count(), where: e.errors == 0)
      |> scope_service(srv_id, opts)

    q =
      case opts[:type] do
        nil -> q
        type -> where(q, [e], e.type == ^type)
      end

    q =
      if opts[:due_only] == true do
        now = DateTime.utc_now()
        where(q, [e], e.fire <= ^now)
      else
        q
      end

    repo.all(q) |> hd()
  end

  @doc """
  Counts failing jobs (`errors > 0`) for the service.

  Pass `all_services: true` in `opts` to aggregate across all services sharing the table.
  """
  @spec get_pending_errors([scope_opt()]) :: non_neg_integer()
  def get_pending_errors(opts \\ []) do
    srv_id = Malla.get_service_id!(opts)
    {repo, _partitions} = require_config!(srv_id)

    q =
      from(e in @table, select: count(), where: e.errors > 0)
      |> scope_service(srv_id, opts)

    repo.all(q) |> hd()
  end

  @doc """
  Returns queue summary stats for the service in a single query:
  `%{due: n, scheduled: m, errors: e, oldest_due_age_seconds: age}`.

  Pass `all_services: true` in `opts` to aggregate across all services sharing the table.
  """
  @spec get_pending_stats([scope_opt()]) :: stats()
  def get_pending_stats(opts \\ []) do
    srv_id = Malla.get_service_id!(opts)
    {repo, _partitions} = require_config!(srv_id)
    now = DateTime.utc_now()

    q =
      from(e in @table,
        select: %{
          due: filter(count(e.uid), e.errors == 0 and e.fire <= ^now),
          scheduled: filter(count(e.uid), e.errors == 0 and e.fire > ^now),
          errors: filter(count(e.uid), e.errors > 0),
          oldest_due: filter(min(e.fire), e.errors == 0 and e.fire <= ^now)
        }
      )
      |> scope_service(srv_id, opts)

    case repo.one(q) do
      %{due: due, scheduled: scheduled, errors: errors, oldest_due: oldest_due} ->
        age =
          case oldest_due do
            %DateTime{} = dt ->
              max(0, DateTime.diff(now, dt, :second))

            %NaiveDateTime{} = ndt ->
              max(0, NaiveDateTime.diff(DateTime.to_naive(now), ndt, :second))

            _ ->
              0
          end

        %{
          due: due || 0,
          scheduled: scheduled || 0,
          errors: errors || 0,
          oldest_due_age_seconds: age
        }

      _ ->
        %{due: 0, scheduled: 0, errors: 0, oldest_due_age_seconds: 0}
    end
  end

  @doc "Returns the PID of the current cluster master for `{srv_id, partition}`, or `nil`."
  @spec get_master(Malla.id(), non_neg_integer()) :: pid() | nil
  def get_master(srv_id, partition) do
    name = {__MODULE__, srv_id, partition}

    case :global.whereis_name(name) do
      :undefined -> nil
      pid when is_pid(pid) -> pid
    end
  end

  # Calls `srv_id.jobs_process(job)` in an isolated monitored process with a timeout.
  #
  # Returns `{:ok, reply}`, or `{:exception, text}` when the handler raises, exits,
  # throws, dies, or exceeds `timeout` milliseconds. On timeout or if the calling
  # worker process terminates, the spawned job process (and any processes linked to it)
  # is killed immediately so it cannot keep running in the background while retried.
  #
  # Values that the runtime puts in an error (function arguments, unmatched terms, exit
  # reasons) are replaced in `text` by their shape, as they may come from the payload, and
  # the messages of Elixir, Erlang, and the database libraries are left out if they may quote
  # data. Messages written by the application (`raise "..."`) are kept.
  @doc false
  @spec safe_call(module(), Job.t(), pos_integer()) :: {:ok, term()} | {:exception, String.t()}
  def safe_call(srv_id, job, timeout \\ @call_timeout) do
    run = fn ->
      Malla.put_service_id(srv_id)
      Process.put(@running_key, job.uid)

      run_body = fn ->
        try do
          {:ok, invoke_cb(srv_id, :jobs_process, [job])}
        catch
          kind, reason ->
            if Code.ensure_loaded?(srv_id) and function_exported?(srv_id, :malla_span_error, 2),
              do: error({:job_exception, kind})

            text = ErrorText.format(kind, reason, __STACKTRACE__)
            {:exception, "Exception calling jobs_process: #{text}"}
        end
      end

      if Code.ensure_loaded?(srv_id) and function_exported?(srv_id, :malla_span, 3) do
        span [:malla_jobs, :run],
          service_id: srv_id,
          base: extract_job_base(job),
          labels: [job_type: job.type, job_attempt: job.errors] do
          run_body.()
        end
      else
        run_body.()
      end
    end

    case isolated(run, timeout) do
      {:reply, res} -> res
      {:down, reason} -> {:exception, "jobs_process died: #{ErrorText.exit_reason(reason)}"}
      :timeout -> {:exception, "Timeout after #{timeout} ms"}
    end
  end

  # Runs `fun` in a process of its own. That process, and those linked to it, are killed
  # after `timeout` ms or when the caller ends, so nothing is left running.
  defp isolated(fun, timeout) do
    caller = self()
    ref = make_ref()
    {pid, mref} = spawn_monitor(fn -> send(caller, {:safe_call, ref, fun.()}) end)
    watcher_ref = make_ref()

    watcher =
      spawn(fn ->
        caller_ref = Process.monitor(caller)
        job_ref = Process.monitor(pid)

        receive do
          {:DOWN, ^caller_ref, :process, ^caller, _reason} ->
            Process.exit(pid, :kill)

          {:DOWN, ^job_ref, :process, ^pid, _reason} ->
            :ok

          {:done, ^watcher_ref} ->
            :ok
        end
      end)

    result =
      receive do
        {:safe_call, ^ref, res} ->
          Process.demonitor(mref, [:flush])
          {:reply, res}

        # the result is sent before the process ends, so it never had one
        {:DOWN, ^mref, :process, ^pid, reason} ->
          {:down, reason}
      after
        timeout ->
          Process.exit(pid, :kill)

          receive do
            {:DOWN, ^mref, :process, ^pid, _} -> :ok
          end

          # it may have answered just before being killed
          receive do
            {:safe_call, ^ref, res} -> {:reply, res}
          after
            0 -> :timeout
          end
      end

    send(watcher, {:done, watcher_ref})
    result
  end

  defp extract_job_base(%{payload: %{"trace_base" => base}}) when is_tuple(base), do: base
  defp extract_job_base(%{payload: %{trace_base: base}}) when is_tuple(base), do: base
  defp extract_job_base(_), do: nil

  ## ===================================================================
  ## Worker
  ## ===================================================================

  defstruct [
    :repo,
    :service_id,
    :service,
    :partition,
    :is_master,
    :master_pid,
    :master_ref,
    :wake_ref,
    # when to look at the database again
    :next_check,
    # `idle_in_transaction_session_timeout` for the transactions of the jobs, in ms, when
    # the one of the database is too short for them
    :idle_timeout,
    # the supervisor, and the exit signal received from it (`{:stop, reason}`)
    :parent,
    stop: nil,
    timeout: @call_timeout,
    timeouts: %{},
    limiter: %RateLimiter{},
    safe_decode: true,
    serializer: nil,
    hook_timeout: @hook_timeout,
    tx_timeout: @call_timeout + @hook_timeout + @tx_margin_ms
  ]

  alias __MODULE__, as: State

  @doc false
  def start_link({srv_id, repo, pos}), do: start_link({srv_id, repo, pos, []})

  @doc false
  def start_link({srv_id, repo, pos, opts}),
    do: GenServer.start_link(__MODULE__, {srv_id, repo, pos, opts}, name: via(srv_id, pos))

  @impl true
  def init({srv_id, repo, partition, opts}) do
    Process.flag(:trap_exit, true)
    Malla.put_service_id(srv_id)
    # after a restart, give a chance to other nodes
    Process.send_after(self(), :set_master, 1_000)
    send(self(), :process_events)
    {:ok, %State{new_state(srv_id, repo, partition, opts) | parent: parent()}}
  end

  @doc false
  # the state of a worker, without starting it (tests); `opts` are the
  # plugin's `timeout`, `timeouts`, `hook_timeout`, `rates`, `safe_decode`, and `serializer`
  def new_state(srv_id, repo, partition, opts \\ []) do
    service = Malla.get_service_name(srv_id)
    timeout = Keyword.get(opts, :timeout, @call_timeout)
    timeouts = Keyword.get(opts, :timeouts, %{})
    hook_timeout = Keyword.get(opts, :hook_timeout, @hook_timeout)

    %State{
      repo: repo,
      service_id: srv_id,
      service: service,
      partition: partition,
      is_master: false,
      timeout: timeout,
      timeouts: timeouts,
      limiter: RateLimiter.new(Keyword.get(opts, :rates, %{})),
      safe_decode: Keyword.get(opts, :safe_decode, true),
      serializer: Keyword.get(opts, :serializer),
      hook_timeout: hook_timeout,
      # the job's transaction holds a connection while the job and `jobs_error_delay/2`
      # run: the pool must not take it back first
      tx_timeout: Enum.max([timeout | Map.values(timeouts)]) + hook_timeout + @tx_margin_ms
    }
  end

  @impl true
  def handle_info(:process_events, %State{} = state) do
    case run(state) do
      %State{stop: {:stop, reason}} = state ->
        {:stop, reason, state}

      state ->
        metric_held(state)
        Process.send_after(self(), :process_events, @tick_ms)
        {:noreply, state}
    end
  end

  # a job was inserted, a batch was full, or a sub-second rate bucket refilled
  def handle_info(:wake, %State{} = state) do
    if state.wake_ref, do: Process.cancel_timer(state.wake_ref)
    flush_wakes()

    case run(%State{state | wake_ref: nil}) do
      %State{stop: {:stop, reason}} = state -> {:stop, reason, state}
      state -> {:noreply, state}
    end
  end

  def handle_info(:set_master, %State{} = state) do
    state = set_master(state)
    Process.send_after(self(), :set_master, @master_check_ms)
    {:noreply, state}
  end

  def handle_info({:DOWN, ref, :process, _pid, _}, %State{master_ref: ref} = state) do
    state = %State{state | master_pid: nil, master_ref: nil} |> set_master()
    {:noreply, state}
  end

  def handle_info({:DOWN, _ref, :process, pid, _}, %State{master_pid: pid} = state) do
    state = demonitor_master(state) |> Map.put(:master_pid, nil) |> set_master()
    {:noreply, state}
  end

  def handle_info({:DOWN, _ref, :process, _pid, _}, state), do: {:noreply, state}

  # :global kept the other registration after a net split healed
  def handle_info({:global_name_conflict, _name}, %State{} = state) do
    state =
      case get_master(state.service_id, state.partition) do
        winner when is_pid(winner) and winner != self() ->
          watch_master(state, winner)

        _ ->
          state |> demonitor_master() |> Map.merge(%{is_master: false, master_pid: nil})
      end

    {:noreply, state}
  end

  def handle_info({:EXIT, _pid, _reason}, state), do: {:noreply, state}

  def handle_info(msg, state) do
    Logger.warning("MallaJobs.Worker: unexpected message #{inspect(msg)}")
    {:noreply, state}
  end

  ## ===================================================================
  ## Internal
  ## ===================================================================

  defp set_master(%State{} = state) do
    %State{service_id: srv_id, partition: partition, master_pid: master_pid} = state
    self = self()

    case get_master(srv_id, partition) do
      nil ->
        case :global.register_name(
               {__MODULE__, srv_id, partition},
               self,
               &:global.random_notify_name/3
             ) do
          :yes ->
            state |> demonitor_master() |> Map.merge(%{is_master: true, master_pid: nil})

          :no ->
            case get_master(srv_id, partition) do
              nil ->
                state |> demonitor_master() |> Map.merge(%{is_master: false, master_pid: nil})

              ^self ->
                state |> demonitor_master() |> Map.merge(%{is_master: true, master_pid: nil})

              winner ->
                watch_master(state, winner)
            end
        end

      ^self ->
        state |> demonitor_master() |> Map.merge(%{is_master: true, master_pid: nil})

      ^master_pid ->
        %State{state | is_master: false}

      new_master ->
        watch_master(state, new_master)
    end
  end

  defp watch_master(%State{master_pid: pid} = state, pid), do: %State{state | is_master: false}

  defp watch_master(%State{} = state, new_master) do
    state = demonitor_master(state)
    ref = Process.monitor(new_master)
    %State{state | is_master: false, master_pid: new_master, master_ref: ref}
  end

  defp demonitor_master(%State{master_ref: nil} = state), do: state

  defp demonitor_master(%State{master_ref: ref} = state) do
    Process.demonitor(ref, [:flush])
    %State{state | master_ref: nil}
  end

  # Now and then, the master looks for what would keep jobs from running
  defp check_database(%State{stop: {:stop, _}} = state), do: state

  defp check_database(%State{next_check: next} = state) do
    now = now_ms()

    if next == nil or now >= next do
      try do
        warn_unserved(state)
        %State{state | next_check: now + @check_ms, idle_timeout: idle_timeout(state)}
      catch
        kind, reason ->
          Logger.warning(
            "MallaJobs: cannot check the jobs of #{state.service}: #{ErrorText.banner(kind, reason, __STACKTRACE__)}"
          )

          %State{state | next_check: now + @check_retry_ms}
      end
    else
      state
    end
  end

  # The job's transaction is idle while the job runs. If PostgreSQL closes idle ones sooner
  # than that, the job would run, lose its result, and run again, endlessly.
  defp idle_timeout(%State{tx_timeout: tx_timeout} = state) do
    sql =
      "SELECT setting::bigint FROM pg_settings WHERE name = 'idle_in_transaction_session_timeout'"

    case repo(:query!, [sql, []], state) do
      %{rows: [[ms]]} when ms > 0 and ms < tx_timeout -> tx_timeout
      _ -> nil
    end
  end

  # for this transaction only
  defp extend_idle_timeout(%State{idle_timeout: nil}), do: :ok

  defp extend_idle_timeout(%State{idle_timeout: ms} = state) do
    repo(:query!, ["SET LOCAL idle_in_transaction_session_timeout = #{ms}", []], state)
    :ok
  end

  # jobs left in partitions that no worker serves, usually after lowering `:partitions`
  defp warn_unserved(%State{partition: 0, service: service} = state) do
    case MallaJobs.cached_config(state.service_id) do
      {_repo, partitions} when is_integer(partitions) and partitions > 0 ->
        now = DateTime.utc_now()

        q =
          from(e in @table,
            where:
              e.service == ^service and (e.partition < 0 or e.partition >= ^partitions) and
                e.fire <= ^now,
            select: e.uid,
            limit: @scan_window
          )

        case repo(:all, [from(u in subquery(q), select: count())], state) do
          [count] when count > 0 ->
            Logger.warning(
              "MallaJobs: #{count} due jobs of #{service} will not run: their partition is not one " <>
                "of the #{partitions} configured. Move them or raise :partitions"
            )

          _ ->
            :ok
        end

      _ ->
        :ok
    end
  end

  defp warn_unserved(_state), do: :ok

  defp parent() do
    case Process.get(:"$ancestors") do
      [pid | _] when is_pid(pid) -> pid
      [name | _] when is_atom(name) -> Process.whereis(name)
      _ -> nil
    end
  end

  # The supervisor's exit signal waits in the mailbox while a batch runs, so it is looked
  # for before each job: a worker that must stop finishes the job it has and takes no more.
  defp check_stop(%State{stop: nil, parent: parent} = state) when is_pid(parent) do
    receive do
      {:EXIT, ^parent, reason} ->
        %State{state | stop: {:stop, reason}}
    after
      0 -> state
    end
  end

  defp check_stop(state), do: state

  defp run(%State{is_master: true} = state),
    do: state |> check_stop() |> check_database() |> run_batches(@max_batches, false)

  defp run(state), do: state

  defp run_batches(%State{stop: {:stop, _}} = state, _left, _throttled?), do: state

  defp run_batches(state, 0, _throttled?) do
    send(self(), :wake)
    state
  end

  defp run_batches(state, left, throttled?) do
    case due_batch(state) do
      {:ok, jobs, had_exhausted?} ->
        {outcomes, state} = Enum.map_reduce(jobs, state, &run_due/2)
        throttled? = throttled? or had_exhausted? or Enum.any?(outcomes, &(&1 == :throttled))

        # another batch only if this one was full and moved: rows all locked
        # by another worker would be read again at once
        if length(jobs) == @batch and Enum.any?(outcomes, &match?({:ran, _}, &1)) do
          run_batches(state, left - 1, throttled?)
        else
          maybe_schedule_rate_wake(state, throttled?)
        end

      :error ->
        state
    end
  end

  defp maybe_schedule_rate_wake(state, false), do: state

  defp maybe_schedule_rate_wake(%State{limiter: limiter} = state, true) do
    case RateLimiter.next_available_in(limiter, now_ms()) do
      delay_ms when is_integer(delay_ms) and delay_ms < @tick_ms ->
        schedule_wake(state, delay_ms)

      _ ->
        state
    end
  end

  defp schedule_wake(%State{wake_ref: nil} = state, delay_ms) do
    ref = Process.send_after(self(), :wake, delay_ms)
    %State{state | wake_ref: ref}
  end

  defp schedule_wake(%State{} = state, _delay_ms), do: state

  # `{uid, type}` of the due jobs of this partition, oldest first, leaving out
  # the types that ran out of rate. Those are filtered within the first
  # `@scan_window` due rows only, so a large backlog of a held-back type is not
  # read through on every tick; jobs queued behind more than that wait for it
  # to drain
  defp due_batch(state) do
    exhausted = RateLimiter.exhausted(state.limiter, now_ms())

    q =
      case exhausted do
        [] ->
          from(e in due_query(state),
            select: {e.uid, e.type},
            order_by: [asc: e.fire, asc: e.uid],
            limit: @batch
          )

        exhausted ->
          window =
            from(e in due_query(state),
              select: %{uid: e.uid, type: e.type, fire: e.fire},
              order_by: [asc: e.fire, asc: e.uid],
              limit: @scan_window
            )

          {types, nil_type} = Enum.split_with(exhausted, &is_binary/1)
          q = from(w in subquery(window), select: {w.uid, w.type})
          q = if types == [], do: q, else: where(q, [w], is_nil(w.type) or w.type not in ^types)
          q = if nil_type == [], do: q, else: where(q, [w], not is_nil(w.type))
          from(w in q, order_by: [asc: w.fire, asc: w.uid], limit: @batch)
      end

    {:ok, repo(:all, [q], state), exhausted != []}
  rescue
    e ->
      Logger.warning(
        "MallaJobs: cannot read jobs of #{state.service}: #{ErrorText.banner(:error, e, __STACKTRACE__)}"
      )

      :error
  catch
    kind, reason ->
      Logger.warning(
        "MallaJobs: cannot read jobs of #{state.service}: #{ErrorText.banner(kind, reason, __STACKTRACE__)}"
      )

      :error
  end

  defp due_query(%{service: service, partition: partition}) do
    now = DateTime.utc_now()

    from(e in @table,
      where: e.service == ^service and e.partition == ^partition and e.fire <= ^now
    )
  end

  # gauge `[:malla_jobs, :held]` for each limited type: its due jobs held back
  # by the rate (counted up to `@scan_window`), 0 while it has room
  defp metric_held(%State{is_master: true, limiter: limiter} = state) do
    exhausted = RateLimiter.exhausted(limiter, now_ms())

    for type <- RateLimiter.types(limiter) do
      held = if type in exhausted, do: count_held(type, state), else: 0

      Malla.metric(
        [:malla_jobs, :held],
        held,
        %{
          part: state.partition,
          type: type,
          class: state.service
        },
        service_id: state.service_id
      )
    end

    :ok
  rescue
    e ->
      Logger.warning(
        "MallaJobs: cannot count held jobs of #{state.service}: #{ErrorText.banner(:error, e, __STACKTRACE__)}"
      )

      :ok
  catch
    kind, reason ->
      Logger.warning(
        "MallaJobs: cannot count held jobs of #{state.service}: #{ErrorText.banner(kind, reason, __STACKTRACE__)}"
      )

      :ok
  end

  # not the master (any more): 0, so a value left from before does not linger
  defp metric_held(%State{limiter: limiter} = state) do
    for type <- RateLimiter.types(limiter) do
      Malla.metric(
        [:malla_jobs, :held],
        0,
        %{
          part: state.partition,
          type: type,
          class: state.service
        },
        service_id: state.service_id
      )
    end

    :ok
  end

  defp count_held(type, state) do
    q = due_query(state)
    q = if type, do: where(q, [e], e.type == ^type), else: where(q, [e], is_nil(e.type))
    q = from(e in q, select: e.uid, limit: @scan_window)
    repo(:all, [from(h in subquery(q), select: count())], state) |> hd()
  end

  # runs a job of the batch if its type has room; a token is spent only if it
  # really ran
  defp run_due(job, state) do
    case check_stop(state) do
      %State{stop: {:stop, _}} = state -> {:skipped, state}
      state -> take_and_run(job, state)
    end
  end

  defp take_and_run({uid, type}, state) do
    case RateLimiter.take(state.limiter, type, now_ms()) do
      :wait ->
        {:throttled, state}

      {:ok, limiter} ->
        case run_job(uid, state) do
          {:skipped, state} -> {:skipped, state}
          {outcome, state} -> {outcome, %{state | limiter: limiter}}
        end
    end
  end

  defp now_ms(), do: System.monotonic_time(:millisecond)

  @doc false
  # runs one job if it is still due and nobody else holds it; never raises.
  # `{:skipped | {:ran, :ok | :snooze | :retry | :reinsert | :error}, state}`
  def run_job(uid, state) do
    t0 = System.monotonic_time(:millisecond)
    fun = fn -> locked_job(uid, state) end

    try do
      case repo(:transaction, [fun], state, timeout: state.tx_timeout) do
        {:ok, :skipped} ->
          {:skipped, state}

        {:ok, {:ran, job, op, outcome, dur, post_commit}} ->
          metric_done(job, op, state.service_id)
          metric_run(job, outcome, dur, state.service_id)
          run_post_commit(post_commit, state)
          {{:ran, op}, state}

        other ->
          dur = System.monotonic_time(:millisecond) - t0
          {failed(uid, "Transaction failed: #{ErrorText.shape(other)}", dur, state), state}
      end
    catch
      kind, reason ->
        dur = System.monotonic_time(:millisecond) - t0
        {failed(uid, ErrorText.format(kind, reason, __STACKTRACE__), dur, state), state}
    end
  end

  defp locked_job(uid, state) do
    %{service_id: srv_id, service: service, partition: partition} = state
    now = DateTime.utc_now()

    # still due: another worker may have run it, or pushed it back, since the batch was read
    q =
      from(e in @table,
        select: [e.type, e.fire, e.labels, e.payload, e.errors, e.last_error],
        where:
          e.uid == ^uid and e.service == ^service and e.partition == ^partition and
            e.fire <= ^now,
        lock: "FOR UPDATE SKIP LOCKED"
      )

    case repo(:all, [q], state) do
      [] ->
        :skipped

      [[type, fire, labels, payload, errors, last_error]] ->
        {decode_error, payload} = decode_for_run(payload, state)

        job = %Job{
          uid: uid,
          service: service_module(service),
          type: type,
          fire_time: to_utc_datetime(fire),
          partition: partition,
          labels: labels,
          payload: payload,
          errors: errors,
          last_error: last_error
        }

        extend_idle_timeout(state)
        timeout = Map.get(state.timeouts, type, state.timeout)
        t0 = System.monotonic_time(:millisecond)
        res = if decode_error, do: decode_error, else: safe_call(srv_id, job, timeout)
        dur = System.monotonic_time(:millisecond) - t0
        {op, outcome, post_commit} = apply_result(res, job, state)
        {:ran, job, op, outcome, dur, post_commit}
    end
  end

  # `{nil, payload}`, or `{error, nil}`; the message of the exception may quote the payload
  defp decode_for_run(bin, state) do
    {nil, decode_payload(bin, ser_opts(state))}
  catch
    kind, reason ->
      name =
        if kind == :error,
          do: inspect(Exception.normalize(:error, reason, __STACKTRACE__).__struct__),
          else: inspect(kind)

      hint =
        if state.serializer == nil and state.safe_decode,
          do: ". It is corrupt, or has atoms this node does not know (see :safe_decode)",
          else: ""

      {{:exception, "Cannot decode the payload: #{name}#{hint}"}, nil}
  end

  defp apply_result(result, job, state) do
    case result do
      {:ok, :done} ->
        delete!(job.uid, state)
        {:ok, :ok, {:notify_done, job, :ok}}

      {:ok, {:snooze, secs}} when is_integer(secs) and secs >= 0 ->
        snooze(job.uid, secs, state)
        {:snooze, :snooze, {:notify_done, job, :snooze}}

      {:ok, {:retry_secs, secs}} when is_integer(secs) and secs >= 0 ->
        retry(job.uid, "retry", secs, state)
        {:retry, :retry, {:notify_done, job, :retry}}

      {:ok, {:retry_secs, secs, reason}} when is_integer(secs) and secs >= 0 ->
        reason_str =
          if is_binary(reason),
            do: reason,
            else: inspect(reason, limit: 50, printable_limit: @max_error_size)

        retry(job.uid, reason_str, secs, state)
        {:retry, :retry, {:notify_done, job, :retry}}

      {:ok, {:jobs, jobs}} ->
        {new_jobs, new_opts} =
          case run_before_insert(state.service_id, jobs, source: :reinsert) do
            {:ok, new_jobs, new_opts} ->
              {new_jobs, new_opts}

            {:error, reason} ->
              raise ArgumentError,
                    "jobs_before_insert rejected jobs: #{ErrorText.shape(reason)}"
          end

        {_repo, partitions} = MallaJobs.cached_config(state.service_id)

        records =
          case prepare_fields(
                 new_jobs,
                 new_opts,
                 state.service_id,
                 {partitions, ser_opts(state)},
                 fallback_partition: state.partition
               ) do
            {:ok, records} ->
              records

            {:error, {:invalid_partition, p}} ->
              raise ArgumentError, "invalid partition #{inspect(p)}"
          end

        delete!(job.uid, state)

        for chunk <- Enum.chunk_every(records, @insert_rows),
            do: {_, nil} = repo(:insert_all, [@table, chunk], state)

        {:reinsert, :reinsert, {:wake_and_done, records, job}}

      # `:unhandled` is what the callback of `MallaJobs` itself answers
      {:ok, unhandled} when unhandled in [:unhandled, :cont] ->
        error = "No jobs_process/1 handles this job (type #{inspect(job.type)})"
        Logger.warning("MallaJobs job #{job.uid}: #{error}")
        post_commit = handle_error_tx(job, error, state)
        {:error, :error, post_commit}

      {:ok, other} ->
        error = "Invalid response from jobs_process: #{ErrorText.shape(other)}"
        Logger.warning("MallaJobs job #{job.uid}: #{error}")
        post_commit = handle_error_tx(job, error, state)
        {:error, :error, post_commit}

      {:exception, error} ->
        Logger.warning("MallaJobs job #{job.uid}: #{error}")
        outcome = if String.starts_with?(error, "Timeout after "), do: :timeout, else: :error
        post_commit = handle_error_tx(job, error, state)
        {:error, outcome, post_commit}
    end
  end

  defp handle_error_tx(job, error, state) do
    case resolve_error_delay(job, error, state) do
      :discard ->
        delete_if_exists(job.uid, state)
        {:notify_error, job, error, :discard}

      delay ->
        retry(job.uid, error, delay, state)
        {:notify_error, job, error, delay}
    end
  end

  defp run_post_commit({:notify_done, job, outcome}, state),
    do: notify_done(job, outcome, state)

  defp run_post_commit({:wake_and_done, records, job}, state) do
    metric_insert(records, :reinsert, state.service_id)
    wake(state.service_id, records)
    notify_done(job, :reinsert, state)
  end

  defp run_post_commit({:notify_error, job, error, delay}, state),
    do: notify_error(job, error, delay, state)

  defp resolve_error_delay(job, error, state) do
    case call_hook(:jobs_error_delay, [job, error], state) do
      :discard -> :discard
      {:retry, secs} when is_integer(secs) and secs >= 0 -> secs
      _ -> error_delay(job.errors)
    end
  end

  defp notify_done(job, outcome, state), do: call_hook(:jobs_on_done, [job, outcome], state)

  defp notify_error(job, error, delay, state),
    do: call_hook(:jobs_on_error, [job, error, delay], state)

  # Calls a hook in a process of its own: a slow one holds the partition for `hook_timeout`
  # at most, and a failing one is ignored. `nil` when it gave no answer.
  defp call_hook(fun, args, %{service_id: srv_id, hook_timeout: timeout}) do
    if Code.ensure_loaded?(srv_id) and function_exported?(srv_id, fun, length(args)) do
      run = fn ->
        Malla.put_service_id(srv_id)

        if fun == :jobs_error_delay do
          [%Job{uid: uid} | _] = args
          Process.put(@running_key, uid)
        end

        try do
          invoke_cb(srv_id, fun, args)
        catch
          _, _ -> nil
        end
      end

      case isolated(run, timeout) do
        {:reply, reply} ->
          reply

        {:down, _reason} ->
          nil

        :timeout ->
          [%Job{uid: uid} | _] = args
          Logger.warning("MallaJobs job #{uid}: #{fun} killed after #{timeout} ms")
          nil
      end
    end
  end

  defp run_before_insert(srv_id, jobs, opts) do
    jobs = if is_list(jobs), do: jobs, else: [jobs]

    if Code.ensure_loaded?(srv_id) and function_exported?(srv_id, :jobs_before_insert, 2) do
      case invoke_cb(srv_id, :jobs_before_insert, [jobs, opts]) do
        {:ok, new_jobs, new_opts} when is_list(new_jobs) and is_list(new_opts) ->
          {:ok, new_jobs, new_opts}

        {:error, reason} ->
          {:error, reason}

        other ->
          {:error, {:invalid_before_insert_reply, other}}
      end
    else
      {:ok, jobs, opts}
    end
  end

  defp invoke_cb(srv_id, fun, args) do
    if Code.ensure_loaded?(srv_id) and function_exported?(srv_id, :service_cb_in, 3) do
      Malla.local(srv_id, fun, args)
    else
      apply(srv_id, fun, args)
    end
  end

  # something failed outside the job's own answer (the answer's new jobs, the
  # database): the transaction was rolled back, lock & record safely
  @doc false
  def failed_lock_query(uid, state, now) do
    from(e in @table,
      select: {e.type, e.fire, e.labels, e.payload, e.errors, e.last_error},
      where:
        e.uid == ^uid and e.service == ^state.service and e.partition == ^state.partition and
          e.fire <= ^now,
      lock: "FOR UPDATE SKIP LOCKED"
    )
  end

  defp failed(uid, error, dur, state) do
    Logger.warning("MallaJobs job #{uid}: #{error}")

    fun = fn ->
      q = failed_lock_query(uid, state, DateTime.utc_now())

      case repo(:all, [q], state) do
        [{type, fire, labels, payload_bin, errors, prev_last_error}] ->
          decoded_payload =
            try do
              decode_payload(payload_bin, ser_opts(state))
            rescue
              _ -> nil
            catch
              _, _ -> nil
            end

          job = %Job{
            uid: uid,
            service: state.service_id,
            type: type,
            fire_time: to_utc_datetime(fire),
            partition: state.partition,
            labels: labels,
            payload: decoded_payload,
            errors: errors || 0,
            last_error: prev_last_error
          }

          extend_idle_timeout(state)
          post_commit = handle_error_tx(job, error, state)
          {:handled, job, post_commit}

        [] ->
          :skipped
      end
    end

    try do
      case repo(:transaction, [fun], state, timeout: state.tx_timeout) do
        {:ok, {:handled, job, post_commit}} ->
          metric_done(job, :error, state.service_id)
          metric_run(job, :error, dur, state.service_id)
          run_post_commit(post_commit, state)
          {:ran, :error}

        {:ok, :skipped} ->
          :skipped

        other ->
          Logger.warning("MallaJobs job #{uid}: failed tx returned #{ErrorText.shape(other)}")
          {:ran, :error}
      end
    rescue
      e ->
        Logger.warning(
          "MallaJobs job #{uid}: cannot record the error: #{ErrorText.banner(:error, e, __STACKTRACE__)}"
        )

        {:ran, :error}
    catch
      kind, reason ->
        Logger.warning(
          "MallaJobs job #{uid}: cannot record the error: #{ErrorText.banner(kind, reason, __STACKTRACE__)}"
        )

        {:ran, :error}
    end
  end

  defp delete!(uid, state) do
    {1, nil} = repo(:delete_all, [from(@table, where: [uid: ^uid])], state)
    :ok
  end

  defp delete_if_exists(uid, state) do
    repo(:delete_all, [from(@table, where: [uid: ^uid])], state)
    :ok
  end

  defp snooze(uid, delay, state) do
    fire = DateTime.utc_now() |> DateTime.add(delay, :second) |> DateTime.truncate(:second)
    q = from(e in @table, where: e.uid == ^uid, update: [set: [fire: ^fire]])
    repo(:update_all, [q, []], state)
  end

  defp retry(uid, last_error, delay, state) do
    fire = DateTime.utc_now() |> DateTime.add(delay, :second) |> DateTime.truncate(:second)
    last_error = String.slice(last_error, 0, @max_error_size)

    q =
      from(e in @table,
        where: e.uid == ^uid,
        update: [
          set: [
            errors: fragment("COALESCE(?, 0) + 1", e.errors),
            last_error: ^last_error,
            fire: ^fire
          ]
        ]
      )

    repo(:update_all, [q, []], state)
  end

  @doc false
  def error_delay(errors) do
    n = min(max(errors || 0, 0), 12)
    min(@error_base_secs * Integer.pow(2, n), @error_max_secs)
  end

  defp require_config!(srv_id) do
    case MallaJobs.cached_config(srv_id) do
      {repo, partitions} when repo != nil and is_integer(partitions) and partitions > 0 ->
        {repo, partitions}

      _ ->
        raise ArgumentError, "MallaJobs is not started for #{inspect(srv_id)}"
    end
  end

  defp scope_service(q, srv_id, opts) do
    if opts[:all_services] == true do
      q
    else
      service = Malla.get_service_name(srv_id)
      where(q, [e], e.service == ^service)
    end
  end

  defp row_ser_opts(srv_id, srv_id, fallback_ser_opts), do: fallback_ser_opts

  defp row_ser_opts(service_mod, _srv_id, fallback_ser_opts) when is_atom(service_mod) do
    case MallaJobs.cached_config(service_mod) do
      {repo, partitions} when repo != nil and is_integer(partitions) and partitions > 0 ->
        ser_opts_for(service_mod)

      _ ->
        fallback_ser_opts
    end
  end

  defp row_ser_opts(_service, _srv_id, fallback_ser_opts), do: fallback_ser_opts

  # wakes the masters of the partitions the jobs went to, wherever they are
  @doc false
  def wake_targets(fallback_srv_id, fields) do
    fields
    |> Enum.map(fn %{service: service, partition: partition} ->
      target_srv =
        case service_module(service) do
          mod when is_atom(mod) -> mod
          _ -> fallback_srv_id
        end

      {target_srv, partition}
    end)
    |> Enum.uniq()
  end

  defp wake(fallback_srv_id, fields) do
    for {target_srv, p} <- wake_targets(fallback_srv_id, fields),
        pid = get_master(target_srv, p),
        do: send(pid, :wake)

    :ok
  end

  defp flush_wakes() do
    receive do
      :wake -> flush_wakes()
    after
      0 -> :ok
    end
  end

  defp service_module(service) do
    String.to_existing_atom("Elixir." <> service)
  rescue
    ArgumentError -> service
  end

  defp to_utc_datetime(nil), do: nil
  defp to_utc_datetime(%DateTime{} = dt), do: dt
  defp to_utc_datetime(%NaiveDateTime{} = ndt), do: DateTime.from_naive!(ndt, "Etc/UTC")

  defp escape_like(text), do: String.replace(text, ["\\", "%", "_"], &("\\" <> &1))

  @doc false
  def via(srv_id, pos) do
    Malla.Registry.via({__MODULE__, srv_id, pos})
  end

  defp repo(fun, args, state, opts \\ []) do
    # Suppress verbose query debug telemetry on internal queue polling
    args = args ++ [[{:telemetry_options, [no_debug_query: true]} | opts]]
    apply(state.repo, fun, args)
  end

  defp metric_insert(jobs, op, srv_id) do
    for %{service: service, type: type, partition: partition} <- jobs do
      Malla.metric(
        [:malla_jobs, :insert],
        1,
        %{part: partition, type: type, class: service, op: op},
        service_id: srv_id
      )
    end
  end

  defp metric_done(%{partition: partition, type: type, service: service}, op, srv_id) do
    Malla.metric(
      [:malla_jobs, :done],
      1,
      %{
        op: op,
        part: partition,
        type: type,
        class: Malla.get_service_name(service)
      },
      service_id: srv_id
    )
  end

  defp metric_run(%{type: type}, outcome, dur, srv_id) do
    Malla.metric(
      [:malla_jobs, :run],
      %{counter: 1, duration: dur},
      %{type: type, outcome: outcome},
      service_id: srv_id
    )
  end

  defp ser_opts(%State{safe_decode: safe_decode, serializer: serializer}),
    do: [safe_decode: safe_decode, serializer: serializer]

  defp ser_opts_for(srv_id), do: MallaJobs.cached_opts(srv_id)

  defp encode_payload(payload, ser_opts) do
    case ser_opts[:serializer] do
      nil -> :erlang.term_to_binary(payload)
      mod -> mod.encode(payload)
    end
  end

  defp decode_payload(bin, ser_opts) do
    case ser_opts[:serializer] do
      nil ->
        if ser_opts[:safe_decode] == false,
          do: :erlang.binary_to_term(bin),
          else: :erlang.binary_to_term(bin, [:safe])

      mod ->
        mod.decode(bin)
    end
  end

  defp decode_or_error(bin, ser_opts) do
    decode_payload(bin, ser_opts)
  catch
    _, _ -> {:error, :undecodable}
  end

  # rows for `pending_jobs` (`opts` of `Job.make_jobs/2`); each target service chooses a
  # default partition and encodes with its own serializer/partition config when available.
  # `fire` is stored to the second and Postgres would round it, making a job inserted now
  # due only up to half a second later: truncate it (the uid keeps the order within a set).
  @doc false
  def prepare_fields(
        jobs,
        opts,
        fallback_srv_id,
        {fallback_partitions, fallback_ser_opts},
        extra \\ []
      ) do
    fallback_service = Malla.get_service_name(fallback_srv_id)
    fallback_partition = Keyword.get(extra, :fallback_partition)
    config_fn = Keyword.get(extra, :config_fn, &target_service_config/1)
    built_jobs = Job.make_jobs(jobs, Keyword.take(opts, [:labels, :partition]))

    # once per service, as it may need a call to another node
    configs =
      for service <- built_jobs |> Enum.map(& &1.service) |> Enum.uniq(), into: %{} do
        target_srv = service_module(service)
        cfg = if is_atom(target_srv), do: config_fn.(target_srv), else: nil
        {partitions, ser_opts} = cfg || {fallback_partitions, nil}
        {service, {partitions, ser_opts || fallback_ser_opts}}
      end

    result =
      Enum.reduce_while(built_jobs, {[], %{}}, fn job, {fields_acc, defaults} ->
        {target_partitions, target_ser_opts} = Map.fetch!(configs, job.service)

        {part, defaults} =
          cond do
            job.partition != nil ->
              {job.partition, defaults}

            fallback_partition != nil and job.service == fallback_service ->
              {fallback_partition, defaults}

            true ->
              case Map.fetch(defaults, job.service) do
                {:ok, p} ->
                  {p, defaults}

                :error ->
                  p = :rand.uniform(target_partitions) - 1
                  {p, Map.put(defaults, job.service, p)}
              end
          end

        if is_integer(part) and part >= 0 and part < target_partitions do
          row =
            job
            |> Map.take([:uid, :service, :type, :labels, :errors, :last_error])
            |> Map.put(:partition, part)
            |> Map.put(:fire, DateTime.truncate(job.fire_time, :second))
            |> Map.put(:payload, encode_payload(job.payload, target_ser_opts))

          {:cont, {[row | fields_acc], defaults}}
        else
          {:halt, {:error, {:invalid_partition, part}}}
        end
      end)

    case result do
      {:error, _} = err -> err
      {fields_rev, _defaults} -> {:ok, Enum.reverse(fields_rev)}
    end
  end

  defp target_service_config(target_srv) do
    case MallaJobs.cached_config(target_srv) do
      {repo, partitions} when repo != nil and is_integer(partitions) and partitions > 0 ->
        {partitions, ser_opts_for(target_srv)}

      _ ->
        remote_service_config(target_srv)
    end
  end

  # The service does not run here: asks the node of its first partition's master how many
  # partitions it has, so no job goes to one that nobody serves. `nil` if it runs nowhere
  # or does not answer. Its serializer may not exist on this node, so it is not used.
  defp remote_service_config(target_srv) do
    with pid when is_pid(pid) and node(pid) != node() <- get_master(target_srv, 0),
         {repo, partitions} when repo != nil and is_integer(partitions) and partitions > 0 <-
           :erpc.call(node(pid), MallaJobs, :cached_config, [target_srv], @remote_config_ms) do
      {partitions, nil}
    else
      _ -> nil
    end
  catch
    _, _ -> nil
  end
end
