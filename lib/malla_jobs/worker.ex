defmodule MallaJobs.Worker do
  @moduledoc """
  Partitioned durable job worker and queue operations.

  `MallaJobs` starts one `MallaJobs.Worker` `GenServer` per partition on every node
  running the service. Across the cluster, one worker per partition elects itself
  master via `:global` (`{MallaJobs.Worker, srv_id, partition}`).

  With `concurrency: 1`, the partition master polls due jobs (`fire <= now`, oldest first, up to 100 per
  batch), locks each row individually inside a database transaction using
  `FOR UPDATE SKIP LOCKED`, executes `c:MallaJobs.jobs_process/1` in an isolated
  monitored process, and applies the outcome before releasing the lock.

  With `concurrency` above `1`, the workers of a partition on all the nodes take jobs from
  it under leases, each of them up to its part of `concurrency`.

  Delivery is at-least-once: external writes performed by a job handler are not
  part of the worker's row-locking transaction, so handlers must be idempotent.
  """

  require Logger
  use GenServer
  use Malla.Tracer
  import Ecto.Query

  alias MallaJobs.{Balance, ErrorText, Job, RateLimiter}

  @table "pending_jobs"
  # jobs taken from the database at a time; a full batch is followed by another
  @batch 100
  # rows of an insert statement: kept bounded for memory and multi-chunk transactions
  @insert_rows 5_000
  @insert_unnest_sql """
  INSERT INTO pending_jobs_table (uid, service, type, partition, labels, fire, errors, last_error, payload)
  SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::int4[], $5::jsonb[], $6::timestamp[], $7::int4[], $8::text[], $9::bytea[])
  """
  # default `:timeout` of the operations of a repo
  @ecto_timeout 15_000
  # batches in one go before letting the mailbox in
  @max_batches 10
  # due rows a query looks through while some type is held back by its rate
  @scan_window 10_000
  # in the dictionary of the process of a job, its uid
  @running_key :"$malla_jobs_running"
  # in the dictionary of the worker during a direct lock-and-run transaction
  @tx_uid_key :"$malla_jobs_tx_uid"
  @claim_sql """
  WITH claimed AS (
    SELECT uid FROM pending_jobs_table
    WHERE service = $1 AND partition = $2 AND fire <= $3
      AND (locked_until IS NULL OR locked_until <= $3)
    ORDER BY fire, uid
    LIMIT $4
    FOR UPDATE SKIP LOCKED
  )
  UPDATE pending_jobs_table p
  SET locked_until = $5, locked_by = $6
  FROM claimed
  WHERE p.uid = claimed.uid
  RETURNING p.uid, p.type, p.fire, p.labels, p.payload, p.errors, p.last_error
  """
  # The outcomes of the concurrent jobs, many in a statement. Only the owner of the lease
  # that the job ran under may write them. Both return the uids they wrote.
  @finish_delete_sql """
  DELETE FROM pending_jobs_table p
  USING unnest($1::text[], $2::timestamp[]) AS o(uid, lease)
  WHERE p.uid = o.uid AND p.locked_until = o.lease AND p.locked_by = $3
  RETURNING p.uid
  """
  @finish_update_sql """
  UPDATE pending_jobs_table p
  SET fire = o.fire,
      errors = CASE WHEN o.failed THEN COALESCE(p.errors, 0) + 1 ELSE p.errors END,
      last_error = CASE WHEN o.failed THEN o.last_error ELSE p.last_error END,
      locked_until = o.hold,
      locked_by = NULL
  FROM unnest($1::text[], $2::timestamp[], $4::timestamp[], $5::bool[], $6::text[], $7::timestamp[])
    AS o(uid, lease, fire, failed, last_error, hold)
  WHERE p.uid = o.uid AND p.locked_until = o.lease AND p.locked_by = $3
  RETURNING p.uid
  """
  @release_leases_sql """
  UPDATE pending_jobs_table
  SET locked_until = NULL, locked_by = NULL
  WHERE uid = ANY($1::text[]) AND locked_until = $2
  """
  # initial heap of the process of a job, about 12 KB
  @job_heap_words 1_598
  @tick_ms 1_000
  # wait before writing again the outcomes that the database did not take
  @write_retry_ms 500
  @master_check_ms 5_000
  # `:pg` scope where the workers of a partition find each other
  @pg_scope MallaJobs.Workers
  # time without nodes coming or going before partitions move (`rebalance: true`)
  @rebalance_ms 10_000
  # how often a table without `PendingJobs01` is looked at again
  @lease_check_ms 5_000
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
  Inserts one or more jobs and wakes a worker of each partition so due jobs run immediately.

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
  defp insert_rows!(repo, [row]) do
    {1, nil} =
      repo.insert_all(@table, [row],
        cache_statement: "malla_jobs_insert_1",
        telemetry_options: [no_debug_query: true]
      )

    :ok
  end

  defp insert_rows!(repo, rows) do
    case Enum.chunk_every(rows, @insert_rows) do
      [chunk] ->
        insert_chunk!(repo, chunk, telemetry_options: [no_debug_query: true])

      chunks ->
        # `:infinity` is greater than any number
        timeout = max(repo_timeout(repo), length(chunks) * @ecto_timeout)

        {:ok, _} =
          repo.transaction(
            fn ->
              for chunk <- chunks,
                  do: insert_chunk!(repo, chunk, telemetry_options: [no_debug_query: true])
            end,
            timeout: timeout
          )
    end

    :ok
  end

  defp insert_chunk!(repo, [row], opts) do
    {1, nil} = repo.insert_all(@table, [row], [{:cache_statement, "malla_jobs_insert_1"} | opts])
    :ok
  end

  defp insert_chunk!(repo, chunk, opts) do
    params = unzip_rows(chunk)

    {sql, name} = raw_sql(repo, :insert_all, @insert_unnest_sql, "malla_jobs_insert_unnest")
    repo.query!(sql, params, [{:cache_statement, name} | opts])
    :ok
  end

  # Raw statements name the table themselves, so they need the `:prefix` that the repo
  # may set in `default_options/1`. The name of the prepared statement carries it too.
  defp raw_sql(repo, op, sql, name) do
    case repo.default_options(op)[:prefix] do
      nil ->
        {String.replace(sql, "pending_jobs_table", @table), name}

      prefix ->
        prefix = to_string(prefix)
        quoted = "\"" <> String.replace(prefix, "\"", "\"\"") <> "\"." <> @table

        {String.replace(sql, "pending_jobs_table", quoted), "#{name}_#{:erlang.phash2(prefix)}"}
    end
  end

  defp unzip_rows(rows) do
    {uids, services, types, partitions, labels, fires, errors, last_errors, payloads} =
      Enum.reduce(rows, {[], [], [], [], [], [], [], [], []}, fn row,
                                                                 {us, ss, ts, ps, ls, fs, es, les,
                                                                  pls} ->
        {
          [row.uid | us],
          [row.service | ss],
          [row.type | ts],
          [row.partition | ps],
          [row.labels | ls],
          [row.fire | fs],
          [row.errors | es],
          [row.last_error | les],
          [row.payload | pls]
        }
      end)

    [
      Enum.reverse(uids),
      Enum.reverse(services),
      Enum.reverse(types),
      Enum.reverse(partitions),
      Enum.reverse(labels),
      Enum.reverse(fires),
      Enum.reverse(errors),
      Enum.reverse(last_errors),
      Enum.reverse(payloads)
    ]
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
    safe_call(srv_id, job, timeout, MallaJobs.cached_hooks(srv_id), nil)
  end

  defp safe_call(srv_id, job, timeout, hooks, watcher) do
    run = fn -> execute_handler(srv_id, job, hooks) end

    case isolated(run, timeout, watcher) do
      {:reply, res} -> res
      {:down, reason} -> {:exception, "jobs_process died: #{ErrorText.exit_reason(reason)}"}
      :timeout -> {:exception, "Timeout after #{timeout} ms"}
    end
  end

  # With the default heap (233 words), a handler that makes garbage spends its time collecting
  # it: the same code takes 5% longer. This one costs nothing to a job that does little.
  defp spawn_job(fun), do: :erlang.spawn_opt(fun, [:monitor, min_heap_size: @job_heap_words])

  # Runs `fun` in a process of its own. That process, and those linked to it, are killed
  # after `timeout` ms or when the caller ends, so nothing is left running.
  # When a persistent `watcher` is supplied (normal worker loop), reuse it instead of
  # spawning a watcher process per job.
  defp isolated(fun, timeout, watcher) when is_pid(watcher) do
    caller = self()
    ref = make_ref()
    {pid, mref} = spawn_job(fn -> send(caller, {:safe_call, ref, fun.()}) end)
    send(watcher, {:watch, caller, pid})

    result = receive_isolated(ref, pid, mref, timeout)
    send(watcher, {:unwatch, caller, pid})
    result
  end

  defp isolated(fun, timeout, nil) do
    caller = self()
    ref = make_ref()
    {pid, mref} = spawn_job(fn -> send(caller, {:safe_call, ref, fun.()}) end)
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

    result = receive_isolated(ref, pid, mref, timeout)
    send(watcher, {:done, watcher_ref})
    result
  end

  defp receive_isolated(ref, pid, mref, timeout) do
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
  end

  defp spawn_watcher(worker) do
    spawn(fn ->
      worker_ref = Process.monitor(worker)
      watcher_loop(worker, worker_ref, %{})
    end)
  end

  defp watcher_loop(worker, worker_ref, pids) do
    receive do
      {:watch, ^worker, pid} ->
        watcher_loop(worker, worker_ref, Map.put(pids, pid, true))

      {:unwatch, ^worker, pid} ->
        watcher_loop(worker, worker_ref, Map.delete(pids, pid))

      {:DOWN, ^worker_ref, :process, ^worker, _reason} ->
        for pid <- Map.keys(pids), do: Process.exit(pid, :kill)
        :ok
    end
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
    # who holds our leases, see `lease_owner/1`. Fixed when the worker starts, as a node may
    # get its name later
    :owner,
    :is_master,
    :master_pid,
    :master_ref,
    :wake_ref,
    # when to look at the database again
    :next_check,
    :next_lease_check,
    # `idle_in_transaction_session_timeout` for the transactions of the jobs, in ms, when
    # the one of the database is too short for them
    :idle_timeout,
    # the supervisor, and the exit signal received from it (`{:stop, reason}`)
    :parent,
    # cached hook flags from `MallaJobs.detect_hooks/1`
    :hooks,
    # persistent watcher process that kills running jobs if this worker dies
    :watcher,
    concurrency: 1,
    # whether the table has the columns of `PendingJobs01`
    leases?: false,
    # the concurrent jobs, by a ref of their own (see "Concurrent execution")
    running: %{},
    # monitor of the process working for a concurrent job => its ref, or `:writer`
    mrefs: %{},
    # refs of the jobs whose outcome waits to be written, last one first
    writes: [],
    # the process writing outcomes now, `{pid, mref, batch}`
    writer: nil,
    # a `:flush_writes` is on its way
    flush?: false,
    queue_empty?: false,
    # ms without changes in the cluster before moving partitions, `nil` to never do it
    rebalance: nil,
    next_balance: nil,
    # the workers of the service, as `{hash, since}`, and the hash that needed no moves
    members: nil,
    settled: nil,
    # with `concurrency > 1`, whether it may take jobs already, the workers of this partition
    # on every node (`%{pid => monitor}`), and what is ours of `concurrency` and `rates`
    ready?: false,
    peers: %{},
    slots: 0,
    rates: %{},
    lease_secs: 36,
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
    state = new_state(srv_id, repo, partition, opts)
    if state.rebalance, do: :ok = :pg.join(@pg_scope, {srv_id, partition}, self())
    if state.concurrency > 1, do: :ok = :pg.join(@pg_scope, shared(srv_id, partition), self())

    {:ok, %State{state | parent: parent(), watcher: spawn_watcher(self())}}
  end

  @doc false
  # the state of a worker, without starting it (tests); `opts` are the
  # plugin's `timeout`, `timeouts`, `hook_timeout`, `rates`, `safe_decode`, `serializer`,
  # and `rebalance`
  def new_state(srv_id, repo, partition, opts \\ []) do
    service = Malla.get_service_name(srv_id)
    timeout = Keyword.get(opts, :timeout, @call_timeout)
    timeouts = Keyword.get(opts, :timeouts, %{})
    hook_timeout = Keyword.get(opts, :hook_timeout, @hook_timeout)
    concurrency = Keyword.get(opts, :concurrency, 1)
    max_timeout = Enum.max([timeout | Map.values(timeouts)])
    lease_secs = div(max_timeout + hook_timeout + @tx_margin_ms, 1_000) + 1

    limiter = RateLimiter.new(Keyword.get(opts, :rates, %{}))

    %State{
      repo: repo,
      service_id: srv_id,
      service: service,
      partition: partition,
      owner: lease_owner(self()),
      is_master: false,
      concurrency: concurrency,
      leases?: concurrency > 1,
      timeout: timeout,
      timeouts: timeouts,
      slots: concurrency,
      rates: limiter.rates,
      limiter: limiter,
      safe_decode: Keyword.get(opts, :safe_decode, true),
      serializer: Keyword.get(opts, :serializer),
      hook_timeout: hook_timeout,
      rebalance: rebalance_ms(Keyword.get(opts, :rebalance, true)),
      hooks: MallaJobs.detect_hooks(srv_id),
      lease_secs: lease_secs,
      # the job's transaction holds a connection while the job and `jobs_error_delay/2`
      # run: the pool must not take it back first
      tx_timeout: max_timeout + hook_timeout + @tx_margin_ms
    }
  end

  defp rebalance_ms(true), do: @rebalance_ms
  defp rebalance_ms(false), do: nil
  defp rebalance_ms(ms) when is_integer(ms), do: ms

  @impl true
  def handle_info(:process_events, %State{} = state) do
    case run(state, :tick) do
      %State{stop: {:stop, reason}} = state ->
        {:stop, reason, state}

      state ->
        metric_held(state)
        Process.send_after(self(), :process_events, @tick_ms)
        {:noreply, state}
    end
  end

  # sent to us while the partition was moving to its new master
  def handle_info(:wake, %State{is_master: false, master_pid: master, concurrency: 1} = state)
      when is_pid(master) do
    send(master, :local_wake)
    {:noreply, %State{state | wake_ref: nil}}
  end

  # A job was inserted (`:wake`), or there is more to do here: a batch was full, a rate bucket
  # refilled, or another worker has more jobs than it can take (`:local_wake`)
  def handle_info(wake, %State{} = state) when wake in [:wake, :local_wake] do
    if state.wake_ref, do: Process.cancel_timer(state.wake_ref)
    wake = flush_wakes(wake)

    case run(%State{state | wake_ref: nil}, wake) do
      %State{stop: {:stop, reason}} = state -> {:stop, reason, state}
      state -> {:noreply, state}
    end
  end

  def handle_info(:set_master, %State{} = state) do
    state = state |> set_master() |> get_ready()
    Process.send_after(self(), :set_master, @master_check_ms)
    {:noreply, state}
  end

  # another node had more partitions than its share, and gives us this one
  def handle_info({:take_master, buckets}, %State{} = state) do
    case set_master(state) do
      %State{is_master: true, concurrency: 1} = state ->
        send(self(), :local_wake)
        {:noreply, %State{state | limiter: RateLimiter.restore(state.limiter, buckets, now_ms())}}

      state ->
        {:noreply, state}
    end
  end

  def handle_info({tag, _, _} = msg, %State{} = state)
      when tag in [:job_result, :job_timeout, :job_step, :written],
      do: handle_concurrent(msg, state)

  def handle_info(:flush_writes, %State{} = state), do: handle_concurrent(:flush_writes, state)

  def handle_info({:DOWN, mref, :process, _, _} = msg, %State{mrefs: mrefs} = state)
      when is_map_key(mrefs, mref),
      do: handle_concurrent(msg, state)

  # one node less to share the partition with
  def handle_info({:DOWN, ref, :process, pid, reason}, %State{peers: peers} = state)
      when is_map_key(peers, pid) and :erlang.map_get(pid, peers) == ref do
    release_dead_leases(state, pid, reason)
    state = share(%State{state | peers: Map.delete(peers, pid)})

    case run(state, :local_wake) do
      %State{stop: {:stop, reason}} = state -> {:stop, reason, state}
      state -> {:noreply, state}
    end
  end

  def handle_info({:DOWN, ref, :process, dead_master, reason}, %State{master_ref: ref} = state) do
    state = set_master(%State{state | master_pid: nil, master_ref: nil})
    release_dead_leases(state, dead_master, reason)
    {:noreply, state}
  end

  def handle_info({:DOWN, _ref, :process, pid, reason}, %State{master_pid: pid} = state) do
    state = demonitor_master(state) |> Map.put(:master_pid, nil) |> set_master()
    release_dead_leases(state, pid, reason)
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

  @impl true
  def terminate(_reason, %State{} = state) do
    # neither the partition nor our part of its jobs should come here while the running end
    if state.rebalance,
      do: :pg.leave(@pg_scope, {state.service_id, state.partition}, self())

    if state.concurrency > 1,
      do: :pg.leave(@pg_scope, shared(state.service_id, state.partition), self())

    drain_running(state)
    :ok
  end

  ## ===================================================================
  ## Internal
  ## ===================================================================

  defp set_master(%State{is_master: was_master} = state) do
    %State{service_id: srv_id, partition: partition, master_pid: master_pid} = state
    self = self()

    %State{} =
      next =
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

    if next.is_master and not was_master, do: %State{next | queue_empty?: false}, else: next
  end

  ## Sharing a partition (`concurrency > 1`)
  #
  # Without a strict order to keep, the workers of a partition on all the nodes take jobs from
  # it, and leases keep them apart. `concurrency` and `rates` are for the whole cluster, so
  # each worker gets a part of them, that changes as nodes come and go.
  #
  # An insert wakes one of the workers, any of them. If it has not enough room for all the
  # jobs, it wakes the others (see `run/2`).

  defp shared(srv_id, partition), do: {:shared, srv_id, partition}

  # The first second passed, and the others know that we are here
  defp get_ready(%State{concurrency: conc, ready?: false} = state) when conc > 1 do
    # what an earlier worker of this node was running died with it
    release_leases(:node, lease_base(), state)
    find_peers(%State{state | ready?: true, queue_empty?: false})
  end

  defp get_ready(state), do: state

  defp find_peers(%State{concurrency: 1} = state), do: state

  defp find_peers(%State{peers: peers} = state) do
    pids = :pg.get_members(@pg_scope, shared(state.service_id, state.partition))
    pids = for pid <- pids, pid != self(), do: pid

    if length(pids) == map_size(peers) and Enum.all?(pids, &is_map_key(peers, &1)) do
      state
    else
      {same, gone} = Map.split(peers, pids)
      for {_pid, ref} <- gone, do: Process.demonitor(ref, [:flush])

      new =
        for pid <- pids, not is_map_key(same, pid), into: same, do: {pid, Process.monitor(pid)}

      share(%State{state | peers: new})
    end
  end

  # our part of `concurrency` and of each rate: all the parts add up to the whole
  defp share(%State{peers: peers, partition: partition} = state) do
    nodes = [node() | for({pid, _ref} <- peers, do: node(pid))]
    part = fn count, key -> Balance.share({state.service, partition, key}, nodes, count) end
    counts = Map.new(state.rates, fn {type, {count, _per}} -> {type, part.(count, type)} end)

    %State{
      state
      | slots: part.(state.concurrency, :concurrency),
        limiter: RateLimiter.resize(state.limiter, counts, now_ms()),
        queue_empty?: false
    }
  end

  # The master releases what a worker of another node left. Without a connection to that
  # node there is no telling a dead node from an unreachable one, whose jobs would still be
  # running: those leases must expire.
  defp release_dead_leases(%State{is_master: true, concurrency: conc} = state, pid, reason)
       when conc > 1 and reason != :noconnection and node(pid) != node(),
       do: release_leases(:worker, lease_owner(pid), state)

  defp release_dead_leases(_state, _pid, _reason), do: :ok

  ## Balance between nodes
  #
  # The first node to start registers every partition, and a failover leaves them wherever
  # they land. Each master compares the partitions of its node with its share (see
  # `MallaJobs.Balance`) and, if its own is one of those left over, gives it to the worker of
  # another node. Nothing moves until the nodes have been the same for a while, nor while
  # they disagree on the partitions (a deploy that changes `:partitions`).

  defp rebalance(%State{is_master: true, stop: nil, rebalance: wait} = state)
       when is_integer(wait) do
    now = now_ms()

    with true <- state.next_balance == nil or now >= state.next_balance,
         {_repo, partitions} when is_integer(partitions) <-
           MallaJobs.cached_config(state.service_id) do
      # every master looks at all the partitions: less often when there are many
      state = %State{state | next_balance: now + max(min(wait, @tick_ms), partitions * 20)}
      workers = for p <- 0..partitions, do: members(state.service_id, p)
      hash = :erlang.phash2(workers)

      case state.members do
        _ when hash == state.settled -> state
        {^hash, since} when now - since >= wait -> rebalance(state, partitions, workers, hash)
        {^hash, _since} -> state
        _ -> %State{state | members: {hash, now}, settled: nil}
      end
    else
      _ -> state
    end
  end

  defp rebalance(state), do: state

  # `workers` has one more partition than there are, where nobody should be
  defp rebalance(state, partitions, workers, hash) do
    %State{partition: partition} = state
    {served, [beyond]} = Enum.split(workers, partitions)
    nodes = served |> Enum.map(fn pids -> Enum.map(pids, &node/1) end) |> Enum.uniq()

    masters =
      for p <- 0..(partitions - 1), into: %{} do
        pid = get_master(state.service_id, p)
        {p, pid && node(pid)}
      end

    with [nodes] <- nodes,
         [] <- beyond,
         false <- Enum.any?(masters, fn {_p, node} -> node == nil end) do
      case Balance.moves(state.service, nodes, masters) do
        moves when map_size(moves) == 0 ->
          %State{state | settled: hash}

        %{^partition => target} when target != node() ->
          served
          |> Enum.at(partition)
          |> Enum.find(&(node(&1) == target))
          |> then(&hand_over(state, &1))

        _ ->
          state
      end
    else
      _ -> state
    end
  end

  defp members(srv_id, partition),
    do: @pg_scope |> :pg.get_members({srv_id, partition}) |> Enum.sort_by(&{node(&1), &1})

  defp hand_over(%State{service_id: srv_id, partition: partition} = state, pid) do
    if get_master(srv_id, partition) == self() and pid in members(srv_id, partition) do
      # the name goes from one to the other: the partition is never without a master
      :yes =
        :global.re_register_name(
          {__MODULE__, srv_id, partition},
          pid,
          &:global.random_notify_name/3
        )

      send(pid, {:take_master, RateLimiter.dump(state.limiter, now_ms())})
      Logger.info("MallaJobs: partition #{partition} of #{state.service} moves to #{node(pid)}")
      watch_master(state, pid)
    else
      # it left meanwhile
      state
    end
  end

  @doc false
  # Who holds the leases of a worker. It starts with its node, so that the next worker there
  # can release what this one leaves behind, and ends with the worker, so that the one of
  # another node only releases the leases of the worker that it saw ending.
  def lease_owner(pid) do
    base = if node(pid) == node(), do: lease_base(), else: Atom.to_string(node(pid))
    id = pid |> :erlang.term_to_binary() |> :erlang.md5() |> Base.encode16(case: :lower)
    base <> "#" <> binary_part(id, 0, 12)
  end

  @doc false
  # Nodes that are not distributed all have the same name: there it is this run of the VM,
  # and what it leaves behind has to expire.
  def lease_base() do
    if Node.alive?() do
      Atom.to_string(node())
    else
      {:ok, host} = :inet.gethostname()
      "#{host}/#{System.pid()}/#{:erlang.system_info(:start_time)}"
    end
  end

  defp release_leases(what, name, state) do
    q =
      from(e in @table,
        where:
          e.service == ^state.service and e.partition == ^state.partition and
            not is_nil(e.locked_until),
        update: [set: [locked_until: nil, locked_by: nil]]
      )

    q =
      case what do
        :worker -> where(q, [e], e.locked_by == ^name)
        :node -> where(q, [e], fragment("split_part(?, '#', 1)", e.locked_by) == ^name)
      end

    repo(:update_all, [q, []], state)
    :ok
  catch
    kind, reason ->
      Logger.warning(
        "MallaJobs: cannot release leases of #{state.service} on #{name}: " <>
          ErrorText.banner(kind, reason, __STACKTRACE__)
      )

      :ok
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
        if state.is_master, do: warn_unserved(state)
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

  # `PendingJobs01` is optional with `concurrency: 1`, but where it is applied another node
  # may be leasing jobs (a rolling deploy that changes `:concurrency`). It may also be
  # applied later, so a table without it is looked at again.
  defp check_leases(%State{leases?: true} = state), do: state

  defp check_leases(%State{next_lease_check: next} = state) do
    now = now_ms()

    if next == nil or now >= next do
      sql =
        "SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass($1) " <>
          "AND attname = 'locked_until' AND NOT attisdropped"

      {table, _} = raw_sql(state.repo, :all, "pending_jobs_table", "")
      state = %State{state | next_lease_check: now + @lease_check_ms}

      try do
        %{rows: rows} = repo(:query!, [sql, [table]], state)
        %State{state | leases?: rows != []}
      catch
        kind, reason ->
          Logger.warning(
            "MallaJobs: cannot check the table of #{state.service}: #{ErrorText.banner(kind, reason, __STACKTRACE__)}"
          )

          state
      end
    else
      state
    end
  end

  defp not_leased(q, %{leases?: true}, now),
    do: where(q, [e], is_nil(e.locked_until) or e.locked_until <= ^now)

  defp not_leased(q, _state, _now), do: q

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

  defp run(%State{concurrency: conc} = state, trigger) when conc > 1 do
    %State{} = state = state |> check_stop() |> check_database() |> rebalance()
    state = if trigger == :tick, do: find_peers(state), else: state

    # `queue_empty?` stays false when there may be more jobs than the ones taken
    state = fill_slots(%State{state | queue_empty?: false})

    if trigger != :local_wake and map_size(state.peers) > 0 and
         (not state.queue_empty? or RateLimiter.exhausted(state.limiter, now_ms()) != []),
       do: for({pid, _ref} <- state.peers, do: send(pid, :local_wake))

    state
  end

  defp run(%State{is_master: true} = state, trigger) do
    state = state |> check_stop() |> check_database() |> check_leases() |> rebalance()

    if trigger != :tick and map_size(state.limiter.rates) == 0 do
      run_direct(state, @batch * @max_batches)
    else
      run_batches(state, @max_batches, false)
    end
  end

  defp run(state, _trigger), do: state

  ## Concurrent execution (`concurrency > 1`)
  #
  # The worker only hands out work; whatever takes time runs in another process. Each job
  # keeps an entry in `running`, and its slot, through these phases:
  #
  #   * `:handler`: `jobs_process/1`, for `timeout` at most.
  #   * `:prepare`: only for errors with `jobs_error_delay/2` and for `{:jobs, jobs}`,
  #     which writes its own outcome.
  #   * `:write`: the outcome waits for the writer. There is one writer at a time, and it
  #     takes all that are waiting, so a commit serves many jobs.
  #   * `:hook`: `jobs_on_done/2` or `jobs_on_error/3`, once the outcome is written.

  defp fill_slots(%State{stop: {:stop, _}} = state), do: state

  defp fill_slots(%State{ready?: true, slots: slots, running: running} = state) do
    demand = slots - map_size(running)

    if demand <= 0 do
      state
    else
      now = DateTime.utc_now()
      lease_until = now |> DateTime.add(state.lease_secs, :second) |> DateTime.truncate(:second)
      exhausted = RateLimiter.exhausted(state.limiter, now_ms())

      case claim_jobs(state, now, demand, lease_until, exhausted) do
        {:ok, rows} ->
          state = %State{state | queue_empty?: length(rows) < demand}
          {rows, state} = keep_running(rows, lease_until, state)
          {to_run, to_release, limiter} = apply_claim_rates(rows, state.limiter)
          state = %State{state | limiter: limiter}

          if to_release != [], do: release_claimed_uids(to_release, lease_until, state)

          state =
            Enum.reduce(to_run, state, fn row, acc ->
              start_concurrent_job(row, lease_until, acc)
            end)

          throttled? = exhausted != [] or to_release != []
          maybe_schedule_rate_wake(state, throttled?)

        :error ->
          state
      end
    end
  end

  defp fill_slots(state), do: state

  # A lease that expired with its job still here (a stalled database, a clock that jumped)
  # is ours again: the job goes on with the new one, it does not run twice.
  defp keep_running(rows, _lease_until, %State{running: running} = state)
       when map_size(running) == 0,
       do: {rows, state}

  defp keep_running(rows, lease_until, %State{running: running} = state) do
    refs = for {ref, %{phase: phase, job: job}} <- running, phase != :hook, do: {job.uid, ref}
    refs = Map.new(refs)

    {ours, rows} = Enum.split_with(rows, fn [uid | _] -> is_map_key(refs, uid) end)

    running =
      Enum.reduce(ours, running, fn [uid | _], running ->
        Map.update!(running, Map.fetch!(refs, uid), &%{&1 | lease_until: lease_until})
      end)

    {rows, %State{state | running: running}}
  end

  defp claim_jobs(state, now, demand, lease_until, []) do
    params = [state.service, state.partition, now, demand, lease_until, state.owner]

    {sql, name} = raw_sql(state.repo, :update_all, @claim_sql, "malla_jobs_claim")
    %{rows: rows} = repo(:query!, [sql, params], state, cache_statement: name)

    {:ok, rows}
  catch
    kind, reason ->
      Logger.warning(
        "MallaJobs: cannot claim jobs of #{state.service}: #{ErrorText.banner(kind, reason, __STACKTRACE__)}"
      )

      :error
  end

  defp claim_jobs(state, now, demand, lease_until, exhausted) do
    {types, nil_type} = Enum.split_with(exhausted, &is_binary/1)

    {filter_sql, extra_params, cache_name} =
      case {types != [], nil_type != []} do
        {true, true} ->
          {"WHERE type IS NOT NULL AND NOT (type = ANY($7::text[]))", [types],
           "malla_jobs_claim_excl_both"}

        {true, false} ->
          {"WHERE type IS NULL OR NOT (type = ANY($7::text[]))", [types],
           "malla_jobs_claim_excl_types"}

        {false, true} ->
          {"WHERE type IS NOT NULL", [], "malla_jobs_claim_excl_nil"}
      end

    sql = """
    WITH win AS (
      SELECT uid, type, fire FROM pending_jobs_table
      WHERE service = $1 AND partition = $2 AND fire <= $3
        AND (locked_until IS NULL OR locked_until <= $3)
      ORDER BY fire, uid
      LIMIT #{@scan_window}
    ),
    claimed AS (
      SELECT p.uid FROM pending_jobs_table p
      JOIN (
        SELECT uid, fire FROM win
        #{filter_sql}
        ORDER BY fire, uid
        LIMIT $4
      ) w ON p.uid = w.uid
      ORDER BY w.fire, w.uid
      FOR UPDATE OF p SKIP LOCKED
    )
    UPDATE pending_jobs_table p
    SET locked_until = $5, locked_by = $6
    FROM claimed
    WHERE p.uid = claimed.uid
    RETURNING p.uid, p.type, p.fire, p.labels, p.payload, p.errors, p.last_error
    """

    params =
      [state.service, state.partition, now, demand, lease_until, state.owner] ++
        extra_params

    {sql, name} = raw_sql(state.repo, :update_all, sql, cache_name)
    %{rows: rows} = repo(:query!, [sql, params], state, cache_statement: name)
    {:ok, rows}
  catch
    kind, reason ->
      Logger.warning(
        "MallaJobs: cannot claim jobs of #{state.service}: #{ErrorText.banner(kind, reason, __STACKTRACE__)}"
      )

      :error
  end

  defp apply_claim_rates(rows, %RateLimiter{rates: rates} = limiter) when map_size(rates) == 0,
    do: {rows, [], limiter}

  defp apply_claim_rates(rows, limiter) do
    now = now_ms()

    {to_run, to_release, limiter} =
      Enum.reduce(rows, {[], [], limiter}, fn [uid, type | _] = row, {run_acc, rel_acc, lim} ->
        case RateLimiter.take(lim, type, now) do
          {:ok, next_lim} -> {[row | run_acc], rel_acc, next_lim}
          :wait -> {run_acc, [uid | rel_acc], lim}
        end
      end)

    {Enum.reverse(to_run), to_release, limiter}
  end

  defp release_claimed_uids(uids, lease_until, state) do
    {sql, name} =
      raw_sql(state.repo, :update_all, @release_leases_sql, "malla_jobs_release_leases")

    repo(:query!, [sql, [uids, lease_until]], state, cache_statement: name)

    :ok
  catch
    kind, reason ->
      Logger.warning(
        "MallaJobs: cannot release rate-limited leases of #{state.service}: " <>
          ErrorText.banner(kind, reason, __STACKTRACE__)
      )

      :ok
  end

  defp start_concurrent_job(
         [uid, type, fire, labels, payload_bin, errors, last_error],
         lease_until,
         %State{} = state
       ) do
    {decode_error, payload} = decode_for_run(payload_bin, state)

    job = %Job{
      uid: uid,
      service: service_module(state.service),
      type: type,
      fire_time: to_utc_datetime(fire),
      partition: state.partition,
      labels: labels,
      payload: payload,
      errors: errors,
      last_error: last_error
    }

    ref = make_ref()

    entry = %{
      phase: :handler,
      job: job,
      lease_until: lease_until,
      started_at: now_ms(),
      dur: 0,
      timeout: Map.get(state.timeouts, type, state.timeout),
      pid: nil,
      mref: nil,
      tref: nil,
      # what to write, and what to report once it is written
      write: nil,
      report: nil
    }

    state = put_entry(state, ref, entry)

    if decode_error do
      handler_done(ref, entry, decode_error, state)
    else
      srv_id = state.service_id
      hooks = state.hooks
      worker = self()

      start_process(ref, :handler, entry.timeout, state, fn ->
        res = execute_handler(srv_id, job, hooks)
        send(worker, {:job_result, ref, res})
      end)
    end
  end

  defp put_entry(%State{running: running} = state, ref, entry),
    do: %State{state | running: Map.put(running, ref, entry)}

  defp drop_entry(%State{running: running} = state, ref),
    do: %State{state | running: Map.delete(running, ref)}

  # the process that works for the job from now on, killed after `timeout` or with the worker
  defp start_process(ref, phase, timeout, %State{} = state, fun) do
    {pid, mref} = spawn_job(fun)
    send(state.watcher, {:watch, self(), pid})
    tref = Process.send_after(self(), {:job_timeout, ref, mref}, timeout)
    entry = %{Map.fetch!(state.running, ref) | phase: phase, pid: pid, mref: mref, tref: tref}
    put_entry(%State{state | mrefs: Map.put(state.mrefs, mref, ref)}, ref, entry)
  end

  defp end_process(ref, %State{} = state) do
    %{pid: pid, mref: mref, tref: tref} = entry = Map.fetch!(state.running, ref)
    Process.demonitor(mref, [:flush])
    Process.cancel_timer(tref, async: true, info: false)
    send(state.watcher, {:unwatch, self(), pid})
    entry = %{entry | pid: nil, mref: nil, tref: nil}
    state = %State{state | mrefs: Map.delete(state.mrefs, mref)}
    {entry, put_entry(state, ref, entry)}
  end

  # what a process of a job may need of the state, without copying the other jobs to it.
  # Its hooks get a watcher each, as the one of the worker only listens to the worker.
  defp slim(%State{} = state),
    do: %State{state | running: %{}, mrefs: %{}, writes: [], writer: nil, watcher: nil}

  defp handle_concurrent(msg, %State{running: running} = state) do
    case concurrent_event(msg, state) do
      %State{stop: {:stop, reason}, running: left} = state when map_size(left) == 0 ->
        {:stop, reason, state}

      %State{stop: nil, queue_empty?: false, running: left} = state
      when map_size(left) < map_size(running) ->
        {:noreply, fill_slots(state)}

      state ->
        {:noreply, state}
    end
  end

  # no more jobs: ends the ones already here
  defp drain_running(%State{running: running} = state) when map_size(running) == 0, do: state

  defp drain_running(%State{mrefs: mrefs} = state) do
    receive do
      {tag, _, _} = msg when tag in [:job_result, :job_timeout, :job_step, :written] ->
        drain_running(concurrent_event(msg, state))

      :flush_writes ->
        drain_running(concurrent_event(:flush_writes, state))

      {:DOWN, mref, :process, _, _} = msg when is_map_key(mrefs, mref) ->
        drain_running(concurrent_event(msg, state))
    end
  end

  defp concurrent_event({:job_result, ref, res}, state) do
    case state.running do
      %{^ref => %{phase: :handler}} ->
        {entry, state} = end_process(ref, state)
        handler_done(ref, entry, res, state)

      _ ->
        state
    end
  end

  defp concurrent_event({:job_step, ref, step}, state) do
    case state.running do
      %{^ref => %{phase: phase}} when phase in [:prepare, :hook] ->
        {entry, state} = end_process(ref, state)
        step_done(step, ref, entry, state)

      _ ->
        state
    end
  end

  # the monitor tells a timer of an earlier phase, sent just before it was cancelled
  defp concurrent_event({:job_timeout, ref, mref}, state) do
    case state.running do
      %{^ref => %{mref: ^mref, pid: pid, timeout: timeout}} ->
        Process.exit(pid, :kill)

        receive do
          {:DOWN, ^mref, :process, ^pid, _} -> :ok
        end

        process_ended(ref, "Timeout after #{timeout} ms", state)

      _ ->
        state
    end
  end

  defp concurrent_event({:DOWN, mref, :process, _pid, reason}, state) do
    case Map.fetch!(state.mrefs, mref) do
      :writer ->
        {_pid, _mref, batch} = state.writer
        error = {:error, "the writer died: #{ErrorText.exit_reason(reason)}"}
        written(for({ref, _op} <- batch, do: {ref, error}), state)

      ref ->
        process_ended(ref, "jobs_process died: #{ErrorText.exit_reason(reason)}", state)
    end
  end

  defp concurrent_event({:written, pid, results}, state) do
    case state.writer do
      {^pid, _mref, _batch} -> written(results, state)
      _ -> state
    end
  end

  defp concurrent_event(:flush_writes, %State{} = state),
    do: start_writer(%State{state | flush?: false})

  # it may have answered just before it ended
  defp process_ended(ref, error, state) do
    receive do
      {tag, ^ref, _} = msg when tag in [:job_result, :job_step] -> concurrent_event(msg, state)
    after
      0 ->
        {entry, state} = end_process(ref, state)

        case entry.phase do
          :handler -> handler_done(ref, entry, {:exception, error}, state)
          :prepare -> write_error(ref, entry, prepare_error(error), :error, state)
          :hook -> drop_entry(state, ref)
        end
    end
  end

  defp prepare_error("jobs_process " <> rest), do: "The process of the outcome " <> rest
  defp prepare_error(error), do: "#{error} while applying the outcome"

  defp handler_done(ref, entry, res, state) do
    entry = %{entry | dur: now_ms() - entry.started_at}
    state = put_entry(state, ref, entry)

    case res do
      {:ok, :done} ->
        write(ref, entry, :delete, {:done, :ok}, state)

      {:ok, {:snooze, secs}} when is_integer(secs) and secs >= 0 ->
        write(ref, entry, {:update, secs, nil}, {:done, :snooze}, state)

      {:ok, {:retry_secs, secs}} when is_integer(secs) and secs >= 0 ->
        write(ref, entry, {:update, secs, "retry"}, {:done, :retry}, state)

      {:ok, {:retry_secs, secs, reason}} when is_integer(secs) and secs >= 0 ->
        write(ref, entry, {:update, secs, retry_reason(reason)}, {:done, :retry}, state)

      {:ok, {:jobs, jobs}} ->
        slim = slim(state)
        prepare(ref, entry, fn -> replace_job(entry, jobs, slim) end, state)

      {:ok, unhandled} when unhandled in [:unhandled, :cont] ->
        error = "No jobs_process/1 handles this job (type #{inspect(entry.job.type)})"
        job_error(ref, entry, error, :error, state)

      {:ok, other} ->
        error = "Invalid response from jobs_process: #{ErrorText.shape(other)}"
        job_error(ref, entry, error, :error, state)

      {:exception, error} ->
        outcome = if String.starts_with?(error, "Timeout after "), do: :timeout, else: :error
        job_error(ref, entry, error, outcome, state)
    end
  end

  defp retry_reason(reason) when is_binary(reason), do: reason
  defp retry_reason(reason), do: inspect(reason, limit: 50, printable_limit: @max_error_size)

  defp job_error(ref, entry, error, outcome, state) do
    Logger.warning("MallaJobs job #{entry.job.uid}: #{error}")

    if hook_active?(state.hooks, :jobs_error_delay) do
      slim = slim(state)

      prepare(
        ref,
        entry,
        fn -> {:error, error, outcome, resolve_error_delay(entry.job, error, slim)} end,
        state
      )
    else
      write_error(ref, entry, error, outcome, state)
    end
  end

  # `fun` answers a step of `step_done/4`
  defp prepare(ref, entry, fun, state) do
    worker = self()
    srv_id = state.service_id
    # the time that the lease leaves for this, once the handler is done
    timeout = state.hook_timeout + div(@tx_margin_ms, 2)
    state = put_entry(state, ref, %{entry | timeout: timeout})

    start_process(ref, :prepare, timeout, state, fn ->
      Malla.put_service_id(srv_id)
      send(worker, {:job_step, ref, fun.()})
    end)
  end

  # `{:jobs, jobs}`: deletes the job and inserts the new ones in a transaction
  defp replace_job(%{job: job} = entry, jobs, state) do
    records = replacement_records(jobs, state)

    tx_fun = fn ->
      op = {job.uid, entry.lease_until, :delete}

      if write_deletes([{:job, op}], state) == [{:job, :ok}] do
        for chunk <- Enum.chunk_every(records, @insert_rows),
            do: insert_chunk!(state.repo, chunk, telemetry_options: [no_debug_query: true])

        :ok
      else
        state.repo.rollback(:lease_lost)
      end
    end

    case repo(:transaction, [tx_fun], state, timeout: state.tx_timeout) do
      {:ok, :ok} ->
        metric_insert(records, :reinsert, state.service_id)
        wake(state.service_id, records)
        :replaced

      {:error, :lease_lost} ->
        :lost

      other ->
        replace_error(job, "Transaction failed: #{ErrorText.shape(other)}", state)
    end
  catch
    kind, reason -> replace_error(job, ErrorText.format(kind, reason, __STACKTRACE__), state)
  end

  defp replace_error(job, error, state) do
    Logger.warning("MallaJobs job #{job.uid}: #{error}")
    {:error, error, :error, resolve_error_delay(job, error, state)}
  end

  defp step_done({:error, error, outcome, delay}, ref, entry, state),
    do: write_error(ref, entry, error, outcome, delay, state)

  defp step_done(:replaced, ref, entry, state),
    do: report(ref, %{entry | report: {:done, :reinsert}}, state)

  defp step_done(:lost, ref, entry, state) do
    warn_lease_lost(entry.job.uid)
    drop_entry(state, ref)
  end

  defp step_done(:hook_done, ref, _entry, state), do: drop_entry(state, ref)

  defp write_error(ref, entry, error, outcome, state),
    do: write_error(ref, entry, error, outcome, error_delay(entry.job.errors), state)

  defp write_error(ref, entry, error, outcome, :discard, state),
    do: write(ref, entry, :delete, {:error, error, outcome, :discard}, state)

  defp write_error(ref, entry, error, outcome, delay, state),
    do: write(ref, entry, {:update, delay, error}, {:error, error, outcome, delay}, state)

  # Leaves the outcome for the writer. The message goes behind the results that are already
  # in the mailbox, so all of them are written together.
  defp write(ref, entry, write, report, %State{} = state) do
    entry = %{entry | phase: :write, write: write, report: report}

    %State{state | writes: [ref | state.writes]}
    |> put_entry(ref, entry)
    |> flush_writes()
  end

  defp flush_writes(%State{writer: nil, flush?: false, writes: [_ | _]} = state) do
    send(self(), :flush_writes)
    %State{state | flush?: true}
  end

  defp flush_writes(state), do: state

  defp start_writer(%State{writer: nil, writes: [_ | _] = refs} = state) do
    batch =
      for ref <- Enum.reverse(refs) do
        %{job: job, lease_until: lease_until, write: write} = Map.fetch!(state.running, ref)
        {ref, {job.uid, lease_until, write}}
      end

    worker = self()
    slim = slim(state)

    {pid, mref} =
      spawn_monitor(fn -> send(worker, {:written, self(), write_all(batch, slim)}) end)

    mrefs = Map.put(state.mrefs, mref, :writer)
    %State{state | writes: [], writer: {pid, mref, batch}, mrefs: mrefs}
  end

  defp start_writer(state), do: state

  defp write_all(batch, state) do
    {deletes, updates} = Enum.split_with(batch, &match?({_ref, {_uid, _lease, :delete}}, &1))

    try_write(deletes, &write_deletes(&1, state)) ++ try_write(updates, &write_updates(&1, state))
  end

  defp try_write([], _fun), do: []

  defp try_write(batch, fun) do
    fun.(batch)
  catch
    # PostgreSQL rejected the statement: it may be for one of them only
    :error, %Postgrex.Error{} when length(batch) > 1 ->
      Enum.flat_map(batch, &try_write([&1], fun))

    kind, reason ->
      error = {:error, ErrorText.banner(kind, reason, __STACKTRACE__)}
      for {ref, _op} <- batch, do: {ref, error}
  end

  defp write_deletes(batch, state) do
    {uids, leases} = Enum.unzip(for {_ref, {uid, lease, _}} <- batch, do: {uid, lease})
    params = [uids, leases, state.owner]

    write_outcomes(
      batch,
      :delete_all,
      @finish_delete_sql,
      "malla_jobs_finish_delete",
      params,
      state
    )
  end

  defp write_updates(batch, state) do
    now = DateTime.utc_now() |> DateTime.truncate(:second)

    rows =
      for {_ref, {uid, lease, {:update, secs, error}}} <- batch do
        # A job due again at once waits for the next tick, not to run in a tight loop
        hold = if secs == 0, do: DateTime.add(now, 1, :second)
        fire = DateTime.add(now, secs, :second)
        [uid, lease, fire, error != nil, error && String.slice(error, 0, @max_error_size), hold]
      end

    [uids, leases | rest] = Enum.zip_with(rows, & &1)
    params = [uids, leases, state.owner | rest]

    write_outcomes(
      batch,
      :update_all,
      @finish_update_sql,
      "malla_jobs_finish_update",
      params,
      state
    )
  end

  defp write_outcomes(batch, op, sql, name, params, state) do
    {sql, name} = raw_sql(state.repo, op, sql, name)
    %{rows: rows} = repo(:query!, [sql, params], state, cache_statement: name)
    done = MapSet.new(rows, fn [uid] -> uid end)

    for {ref, {uid, _lease, _write}} <- batch,
        do: {ref, if(uid in done, do: :ok, else: :lost)}
  end

  defp written(results, %State{writer: {_pid, mref, batch}} = state) do
    Process.demonitor(mref, [:flush])
    leases = Map.new(batch, fn {ref, {_uid, lease, _write}} -> {ref, lease} end)
    state = %State{state | writer: nil, mrefs: Map.delete(state.mrefs, mref)}

    {%State{} = state, failed?} =
      Enum.reduce(results, {state, false}, fn {ref, result}, {%State{} = state, failed?} ->
        entry = Map.fetch!(state.running, ref)
        renewed? = entry.lease_until != Map.fetch!(leases, ref)

        case result do
          :ok ->
            # claimed again after it was written, before this answer arrived
            if renewed?, do: release_claimed_uids([entry.job.uid], entry.lease_until, state)
            {report(ref, entry, state), failed?}

          :lost when renewed? ->
            {%State{state | writes: [ref | state.writes]}, failed?}

          :lost ->
            warn_lease_lost(entry.job.uid)
            {drop_entry(state, ref), failed?}

          {:error, error} ->
            if DateTime.compare(DateTime.utc_now(), entry.lease_until) == :lt do
              Logger.warning(
                "MallaJobs job #{entry.job.uid}: cannot write the outcome, trying again: #{error}"
              )

              {%State{state | writes: [ref | state.writes]}, true}
            else
              Logger.warning("MallaJobs job #{entry.job.uid}: cannot write the outcome: #{error}")
              {drop_entry(state, ref), failed?}
            end
        end
      end)

    if failed? and not state.flush? do
      Process.send_after(self(), :flush_writes, @write_retry_ms)
      %State{state | flush?: true}
    else
      flush_writes(state)
    end
  end

  # the outcome is in the database: metrics, and the hook if there is one
  defp report(ref, %{job: job, dur: dur} = entry, state) do
    {op, outcome, hook} =
      case entry.report do
        {:done, op} ->
          {op, op, {:jobs_on_done, [job, op]}}

        {:error, error, outcome, delay} ->
          {:error, outcome, {:jobs_on_error, [job, error, delay]}}
      end

    metric_done(job, op, state.service_id)
    metric_run(job, outcome, dur, state.service_id)
    {fun, args} = hook

    if hook_active?(state.hooks, fun) do
      worker = self()
      slim = slim(state)
      state = put_entry(state, ref, entry)

      # `call_hook/3` ends it before this timeout does
      start_process(ref, :hook, state.hook_timeout + 1_000, state, fn ->
        call_hook(fun, args, slim)
        send(worker, {:job_step, ref, :hook_done})
      end)
    else
      drop_entry(state, ref)
    end
  end

  defp warn_lease_lost(uid),
    do: Logger.warning("MallaJobs job #{uid}: lease lost before applying outcome")

  defp execute_handler(srv_id, job, hooks) do
    Malla.put_service_id(srv_id)
    Process.put(@running_key, job.uid)

    run_body = fn ->
      try do
        {:ok, invoke_cb(srv_id, :jobs_process, [job], hooks.cb_in)}
      catch
        kind, reason ->
          if hooks.span_error, do: error({:job_exception, kind})

          text = ErrorText.format(kind, reason, __STACKTRACE__)
          {:exception, "Exception calling jobs_process: #{text}"}
      end
    end

    if hooks.span do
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

  # When woken with no rate limits, lock the next due row directly inside the
  # transaction (2 roundtrips before the handler instead of 3).
  defp run_direct(%State{stop: {:stop, _}} = state, _left), do: state
  # the partition moved to another node between two jobs
  defp run_direct(%State{is_master: false} = state, _left), do: state

  defp run_direct(state, 0) do
    send(self(), :local_wake)
    state
  end

  defp run_direct(state, left) do
    case state |> check_stop() |> rebalance() do
      %State{stop: {:stop, _}} = state ->
        state

      %State{is_master: false} = state ->
        state

      state ->
        case run_next_job(state) do
          {:ran, _op, false} -> run_direct(state, left - 1)
          {:ran, _op, true} -> state
          :empty -> state
          :error -> state
        end
    end
  end

  defp run_next_job(state) do
    t0 = System.monotonic_time(:millisecond)
    fun = fn -> locked_next_job(state) end

    try do
      case repo(:transaction, [fun], state, timeout: state.tx_timeout) do
        {:ok, :empty} ->
          :empty

        {:ok, {:ran, job, op, outcome, dur, post_commit, immediate?}} ->
          metric_done(job, op, state.service_id)
          metric_run(job, outcome, dur, state.service_id)
          run_post_commit(post_commit, state)
          {:ran, op, immediate?}

        other ->
          handle_next_job_failure(other, t0, state)
      end
    catch
      kind, reason ->
        case Process.get(@tx_uid_key) do
          nil ->
            Logger.warning(
              "MallaJobs: cannot read jobs of #{state.service}: #{ErrorText.banner(kind, reason, __STACKTRACE__)}"
            )

            :error

          uid ->
            dur = System.monotonic_time(:millisecond) - t0
            failed_next(uid, ErrorText.format(kind, reason, __STACKTRACE__), dur, state)
        end
    after
      Process.delete(@tx_uid_key)
    end
  end

  defp handle_next_job_failure(other, t0, state) do
    case Process.get(@tx_uid_key) do
      nil ->
        Logger.warning(
          "MallaJobs: cannot read jobs of #{state.service}: #{ErrorText.shape(other)}"
        )

        :error

      uid ->
        dur = System.monotonic_time(:millisecond) - t0
        failed_next(uid, "Transaction failed: #{ErrorText.shape(other)}", dur, state)
    end
  end

  # the row may be gone, or locked by the connection that was lost: carry on with the next
  defp failed_next(uid, error, dur, state) do
    case failed(uid, error, dur, state) do
      {{:ran, op}, immediate?} -> {:ran, op, immediate?}
      {:skipped, _} -> {:ran, :skipped, false}
    end
  end

  defp locked_next_job(state) do
    %{service: service, partition: partition} = state
    now = DateTime.utc_now()

    q =
      from(e in @table,
        select: [e.uid, e.type, e.fire, e.labels, e.payload, e.errors, e.last_error],
        where: e.service == ^service and e.partition == ^partition and e.fire <= ^now,
        order_by: [asc: e.fire, asc: e.uid],
        limit: 1,
        lock: "FOR UPDATE SKIP LOCKED"
      )
      |> not_leased(state, now)

    case repo(:all, [q], state) do
      [] ->
        :empty

      [[uid, type, fire, labels, payload, errors, last_error]] ->
        Process.put(@tx_uid_key, uid)
        execute_locked_row(uid, type, fire, labels, payload, errors, last_error, state)
    end
  end

  defp run_batches(%State{stop: {:stop, _}} = state, _left, _throttled?), do: state
  defp run_batches(%State{is_master: false} = state, _left, _throttled?), do: state

  defp run_batches(state, 0, _throttled?) do
    send(self(), :local_wake)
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
    ref = Process.send_after(self(), :local_wake, delay_ms)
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

  defp due_query(%State{service: service, partition: partition} = state) do
    now = DateTime.utc_now()

    from(e in @table,
      where: e.service == ^service and e.partition == ^partition and e.fire <= ^now
    )
    |> not_leased(state, now)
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
    case state |> check_stop() |> rebalance() do
      %State{stop: {:stop, _}} = state -> {:skipped, state}
      %State{is_master: false} = state -> {:skipped, state}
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

        {:ok, {:ran, job, op, outcome, dur, post_commit, _immediate?}} ->
          metric_done(job, op, state.service_id)
          metric_run(job, outcome, dur, state.service_id)
          run_post_commit(post_commit, state)
          {{:ran, op}, state}

        other ->
          dur = System.monotonic_time(:millisecond) - t0
          {res, _} = failed(uid, "Transaction failed: #{ErrorText.shape(other)}", dur, state)
          {res, state}
      end
    catch
      kind, reason ->
        dur = System.monotonic_time(:millisecond) - t0
        {res, _} = failed(uid, ErrorText.format(kind, reason, __STACKTRACE__), dur, state)
        {res, state}
    end
  end

  defp locked_job(uid, state) do
    %{service: service, partition: partition} = state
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
      |> not_leased(state, now)

    case repo(:all, [q], state) do
      [] ->
        :skipped

      [[type, fire, labels, payload, errors, last_error]] ->
        execute_locked_row(uid, type, fire, labels, payload, errors, last_error, state)
    end
  end

  defp execute_locked_row(uid, type, fire, labels, payload, errors, last_error, state) do
    {decode_error, payload} = decode_for_run(payload, state)

    job = %Job{
      uid: uid,
      service: service_module(state.service),
      type: type,
      fire_time: to_utc_datetime(fire),
      partition: state.partition,
      labels: labels,
      payload: payload,
      errors: errors,
      last_error: last_error
    }

    extend_idle_timeout(state)
    timeout = Map.get(state.timeouts, type, state.timeout)
    t0 = System.monotonic_time(:millisecond)

    res =
      if decode_error,
        do: decode_error,
        else: safe_call(state.service_id, job, timeout, state.hooks, state.watcher)

    dur = System.monotonic_time(:millisecond) - t0
    {op, outcome, post_commit, immediate?} = apply_result(res, job, state)
    {:ran, job, op, outcome, dur, post_commit, immediate?}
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
        {:ok, :ok, {:notify_done, job, :ok}, false}

      {:ok, {:snooze, secs}} when is_integer(secs) and secs >= 0 ->
        snooze(job.uid, secs, state)
        {:snooze, :snooze, {:notify_done, job, :snooze}, secs == 0}

      {:ok, {:retry_secs, secs}} when is_integer(secs) and secs >= 0 ->
        retry(job.uid, "retry", secs, state)
        {:retry, :retry, {:notify_done, job, :retry}, secs == 0}

      {:ok, {:retry_secs, secs, reason}} when is_integer(secs) and secs >= 0 ->
        retry(job.uid, retry_reason(reason), secs, state)
        {:retry, :retry, {:notify_done, job, :retry}, secs == 0}

      {:ok, {:jobs, jobs}} ->
        records = replacement_records(jobs, state)
        delete!(job.uid, state)

        for chunk <- Enum.chunk_every(records, @insert_rows),
            do: insert_chunk!(state.repo, chunk, telemetry_options: [no_debug_query: true])

        {:reinsert, :reinsert, {:wake_and_done, records, job}, false}

      # `:unhandled` is what the callback of `MallaJobs` itself answers
      {:ok, unhandled} when unhandled in [:unhandled, :cont] ->
        error = "No jobs_process/1 handles this job (type #{inspect(job.type)})"
        Logger.warning("MallaJobs job #{job.uid}: #{error}")
        {post_commit, immediate?} = handle_error_tx(job, error, state)
        {:error, :error, post_commit, immediate?}

      {:ok, other} ->
        error = "Invalid response from jobs_process: #{ErrorText.shape(other)}"
        Logger.warning("MallaJobs job #{job.uid}: #{error}")
        {post_commit, immediate?} = handle_error_tx(job, error, state)
        {:error, :error, post_commit, immediate?}

      {:exception, error} ->
        Logger.warning("MallaJobs job #{job.uid}: #{error}")
        outcome = if String.starts_with?(error, "Timeout after "), do: :timeout, else: :error
        {post_commit, immediate?} = handle_error_tx(job, error, state)
        {:error, outcome, post_commit, immediate?}
    end
  end

  # the rows of `{:jobs, jobs}`; raises if they are not valid
  defp replacement_records(jobs, state) do
    {new_jobs, new_opts} =
      case run_before_insert(state.service_id, jobs, source: :reinsert) do
        {:ok, new_jobs, new_opts} ->
          {new_jobs, new_opts}

        {:error, reason} ->
          raise ArgumentError, "jobs_before_insert rejected jobs: #{ErrorText.shape(reason)}"
      end

    {_repo, partitions} = MallaJobs.cached_config(state.service_id)

    case prepare_fields(
           new_jobs,
           new_opts,
           state.service_id,
           {partitions, ser_opts(state)},
           fallback_partition: state.partition
         ) do
      {:ok, records} -> records
      {:error, {:invalid_partition, p}} -> raise ArgumentError, "invalid partition #{inspect(p)}"
    end
  end

  defp handle_error_tx(job, error, state) do
    case resolve_error_delay(job, error, state) do
      :discard ->
        delete_if_exists(job.uid, state)
        {{:notify_error, job, error, :discard}, false}

      delay ->
        retry(job.uid, error, delay, state)
        {{:notify_error, job, error, delay}, delay == 0}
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
  # at most, and a failing one is ignored. `nil` when it gave no answer or is not overridden.
  defp call_hook(fun, args, %{
         service_id: srv_id,
         hook_timeout: timeout,
         hooks: hooks,
         watcher: watcher
       }) do
    if hook_active?(hooks, fun) do
      run = fn ->
        Malla.put_service_id(srv_id)

        if fun == :jobs_error_delay do
          [%Job{uid: uid} | _] = args
          Process.put(@running_key, uid)
        end

        try do
          invoke_cb(srv_id, fun, args, hooks.cb_in)
        catch
          _, _ -> nil
        end
      end

      case isolated(run, timeout, watcher) do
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

  defp hook_active?(%{on_done: active?}, :jobs_on_done), do: active?
  defp hook_active?(%{on_error: active?}, :jobs_on_error), do: active?
  defp hook_active?(%{error_delay: active?}, :jobs_error_delay), do: active?

  defp run_before_insert(srv_id, jobs, opts) do
    jobs = if is_list(jobs), do: jobs, else: [jobs]
    hooks = MallaJobs.cached_hooks(srv_id)

    if hooks.before_insert do
      case invoke_cb(srv_id, :jobs_before_insert, [jobs, opts], hooks.cb_in) do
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

  defp invoke_cb(srv_id, fun, args, true), do: Malla.local(srv_id, fun, args)
  defp invoke_cb(srv_id, fun, args, false), do: apply(srv_id, fun, args)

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
    |> not_leased(state, now)
  end

  # `{result, immediate?}`: `immediate?` when the row is, or may be, still due, so the
  # caller must not go straight for it again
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
          {post_commit, immediate?} = handle_error_tx(job, error, state)
          {:handled, job, post_commit, immediate?}

        [] ->
          :skipped
      end
    end

    try do
      case repo(:transaction, [fun], state, timeout: state.tx_timeout) do
        {:ok, {:handled, job, post_commit, immediate?}} ->
          metric_done(job, :error, state.service_id)
          metric_run(job, :error, dur, state.service_id)
          run_post_commit(post_commit, state)
          {{:ran, :error}, immediate?}

        {:ok, :skipped} ->
          {:skipped, false}

        other ->
          Logger.warning("MallaJobs job #{uid}: failed tx returned #{ErrorText.shape(other)}")
          {{:ran, :error}, true}
      end
    rescue
      e ->
        Logger.warning(
          "MallaJobs job #{uid}: cannot record the error: #{ErrorText.banner(:error, e, __STACKTRACE__)}"
        )

        {{:ran, :error}, true}
    catch
      kind, reason ->
        Logger.warning(
          "MallaJobs job #{uid}: cannot record the error: #{ErrorText.banner(kind, reason, __STACKTRACE__)}"
        )

        {{:ran, :error}, true}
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

  defp wake(fallback_srv_id, [%{service: service, partition: p}]) do
    target_srv =
      if service == Malla.get_service_name(fallback_srv_id) do
        fallback_srv_id
      else
        case service_module(service) do
          mod when is_atom(mod) -> mod
          _ -> fallback_srv_id
        end
      end

    if pid = wake_target(target_srv, p), do: send(pid, :wake)
    :ok
  end

  defp wake(fallback_srv_id, fields) do
    for {target_srv, p} <- wake_targets(fallback_srv_id, fields),
        pid = wake_target(target_srv, p),
        do: send(pid, :wake)

    :ok
  end

  # with `concurrency > 1` any worker of the partition can take the job
  defp wake_target(srv_id, partition) do
    case :pg.get_members(@pg_scope, shared(srv_id, partition)) do
      [] -> get_master(srv_id, partition)
      pids -> Enum.random(pids)
    end
  end

  # one run serves all the wakes that are waiting. A `:wake` among them prevails, as it may
  # have to reach the other workers.
  defp flush_wakes(wake) do
    receive do
      :wake -> flush_wakes(:wake)
      :local_wake -> flush_wakes(wake)
    after
      0 -> wake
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
    built_jobs = Job.make_jobs(jobs, Keyword.take(opts, [:labels, :partition]))

    same_service? =
      extra == [] and Enum.all?(built_jobs, &(&1.service == fallback_service))

    configs =
      if same_service? do
        %{fallback_service => {fallback_partitions, fallback_ser_opts}}
      else
        config_fn = Keyword.get(extra, :config_fn, &target_service_config/1)

        # once per service, as it may need a call to another node
        for service <- built_jobs |> Enum.map(& &1.service) |> Enum.uniq(), into: %{} do
          target_srv = service_module(service)
          cfg = if is_atom(target_srv), do: config_fn.(target_srv), else: nil
          {partitions, ser_opts} = cfg || {fallback_partitions, nil}
          {service, {partitions, ser_opts || fallback_ser_opts}}
        end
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
          row = %{
            uid: job.uid,
            service: job.service,
            type: job.type,
            partition: part,
            labels: job.labels,
            fire: DateTime.truncate(job.fire_time, :second),
            errors: job.errors,
            last_error: job.last_error,
            payload: encode_payload(job.payload, target_ser_opts)
          }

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
