defmodule MallaJobs.Test.ReliabilityRepo do
  @moduledoc false
  use Ecto.Repo, otp_app: :malla_jobs, adapter: Ecto.Adapters.Postgres
end

defmodule MallaJobs.Test.NoHandlerSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [repo: MallaJobs.Test.ReliabilityRepo]
end

defmodule MallaJobs.Test.ContSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [repo: MallaJobs.Test.ReliabilityRepo]

  defcb jobs_process(%MallaJobs.Job{type: "known"}), do: :done
  defcb jobs_process(_job), do: :cont
end

defmodule MallaJobs.Test.LeakSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [repo: MallaJobs.Test.ReliabilityRepo]

  defcb jobs_process(%MallaJobs.Job{type: "clause", payload: payload}), do: only_integer(payload)

  defcb jobs_process(%MallaJobs.Job{type: "match", payload: payload}) do
    :ok = Function.identity(payload)
    :done
  end

  defcb jobs_process(%MallaJobs.Job{type: "reply", payload: payload}), do: {:error, payload}

  defp only_integer(n) when is_integer(n), do: :done
end

defmodule MallaJobs.Test.DrainSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [repo: MallaJobs.Test.ReliabilityRepo, timeout: 1_000]

  defcb jobs_process(%MallaJobs.Job{uid: uid, payload: to}) do
    send(to, {:started, uid})
    Process.sleep(300)
    send(to, {:finished, uid})
    :done
  end
end

defmodule MallaJobs.Test.SlowHookSvc do
  @moduledoc false
  # every hook of a "slow" job hangs
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [repo: MallaJobs.Test.ReliabilityRepo, hook_timeout: 200]

  defcb jobs_process(%MallaJobs.Job{payload: {to, tag, reply}}) do
    send(to, {:started, tag})
    reply
  end

  defcb jobs_error_delay(%MallaJobs.Job{type: "slow"}, _error), do: Process.sleep(:infinity)
  defcb jobs_error_delay(_job, _error), do: :default

  defcb jobs_on_done(%MallaJobs.Job{type: "slow", payload: {to, _, _}}, _outcome) do
    send(to, {:hook, self()})
    Process.sleep(:infinity)
  end

  defcb jobs_on_done(_job, _outcome), do: :ok

  defcb jobs_on_error(%MallaJobs.Job{type: "slow", payload: {to, _, _}}, _error, delay) do
    send(to, {:hook, self(), delay})
    Process.sleep(:infinity)
  end

  defcb jobs_on_error(_job, _error, _delay), do: :ok
end

defmodule MallaJobs.Test.ReplaceSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [repo: MallaJobs.Test.ReliabilityRepo]

  defcb jobs_process(%MallaJobs.Job{type: "replace", payload: count}) do
    {:jobs,
     for(
       n <- 1..count,
       do: %{service: __MODULE__, payload: n, fire_time: ~U[2099-01-01 00:00:00Z]}
     )}
  end
end

defmodule MallaJobs.Test.ReliabilitySmallRepo do
  @moduledoc false
  use Ecto.Repo, otp_app: :malla_jobs, adapter: Ecto.Adapters.Postgres
end

defmodule MallaJobs.Test.PoolSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [repo: MallaJobs.Test.ReliabilitySmallRepo, partitions: 2]
end

defmodule MallaJobs.Test.ReliabilityTimeoutRepo do
  @moduledoc false
  use Ecto.Repo, otp_app: :malla_jobs, adapter: Ecto.Adapters.Postgres

  # tells the test the timeout of the transactions it starts itself
  def prepare_transaction(fun, opts) do
    if Process.get(:report_timeout), do: send(self(), {:timeout, opts[:timeout]})
    {fun, opts}
  end
end

defmodule MallaJobs.Test.TimeoutSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [repo: MallaJobs.Test.ReliabilityTimeoutRepo]
end

defmodule MallaJobs.Test.ReliabilityIdleRepo do
  @moduledoc false
  use Ecto.Repo, otp_app: :malla_jobs, adapter: Ecto.Adapters.Postgres
end

defmodule MallaJobs.Test.IdleSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [repo: MallaJobs.Test.ReliabilityIdleRepo]

  defcb jobs_process(%MallaJobs.Job{payload: to}) do
    Process.sleep(1_200)
    send(to, :idle_job_ran)
    :done
  end
end

defmodule MallaJobs.Test.SelfDeleteSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [repo: MallaJobs.Test.ReliabilityRepo, timeout: 2_000, hook_timeout: 2_000]

  defcb jobs_process(%MallaJobs.Job{type: "delete_in_delay", payload: {_to, _where, reply}}),
    do: reply

  defcb jobs_process(%MallaJobs.Job{uid: uid, payload: {to, where, reply}}) do
    delete = fn -> MallaJobs.Worker.delete_job(uid, service_id: __MODULE__) end
    result = if where == :task, do: delete |> Task.async() |> Task.await(), else: delete.()
    send(to, {:deleted, uid, result})
    reply
  end

  defcb jobs_error_delay(
          %MallaJobs.Job{type: "delete_in_delay", uid: uid, payload: {to, where, _reply}},
          _error
        ) do
    delete = fn -> MallaJobs.Worker.delete_job(uid, service_id: __MODULE__) end
    result = if where == :task, do: delete |> Task.async() |> Task.await(), else: delete.()
    send(to, {:deleted_in_delay, uid, result})
    :default
  end

  defcb jobs_error_delay(_job, _error), do: :default
end

defmodule MallaJobs.ReliabilityDbTest do
  # Failure modes that need PostgreSQL: see test_helper.exs (MALLA_JOBS_TEST_DB_URL).
  # Each test starts its own service on the shared `pending_jobs` table.
  use ExUnit.Case, async: false

  @moduletag :db

  alias MallaJobs.Test.ReliabilityRepo, as: Repo

  alias MallaJobs.Test.{
    ContSvc,
    DrainSvc,
    IdleSvc,
    LeakSvc,
    NoHandlerSvc,
    PoolSvc,
    ReliabilityIdleRepo,
    ReliabilitySmallRepo,
    ReliabilityTimeoutRepo,
    ReplaceSvc,
    SelfDeleteSvc,
    SlowHookSvc,
    TimeoutSvc
  }

  alias MallaJobs.Worker

  setup_all do
    url = System.get_env("MALLA_JOBS_TEST_DB_URL", "ecto://postgres@127.0.0.1/none")
    {:ok, _} = Repo.start_link(url: url, pool_size: 10, log: false)

    Repo.query!(
      "CREATE TABLE IF NOT EXISTS schema_migrations (version bigint PRIMARY KEY, inserted_at timestamp(0))"
    )

    _ = MallaJobs.migrate(Repo, log: false)
    %{url: url}
  end

  setup do
    Repo.query!("DELETE FROM pending_jobs")
    on_exit(fn -> Repo.query!("DELETE FROM pending_jobs") end)
    :ok
  end

  ## helpers

  defp start(svc) do
    start_supervised!(svc)

    wait_until(fn ->
      n = MallaJobs.get_partitions(svc)
      n > 0 and Enum.all?(0..(n - 1), &(Worker.get_master(svc, &1) != nil))
    end)
  end

  defp insert(svc, attrs) do
    {:ok, [uid]} = Worker.insert(Map.merge(%{service: svc}, Map.new(attrs)), service_id: svc)
    uid
  end

  defp row(uid) do
    case Repo.query!("SELECT errors, last_error FROM pending_jobs WHERE uid = $1", [uid]) do
      %{rows: [[errors, last_error]]} -> %{errors: errors, last_error: last_error}
      %{rows: []} -> nil
    end
  end

  defp gone(uid), do: wait_until(fn -> row(uid) == nil end)
  defp failed(uid), do: wait_until(fn -> match?(%{errors: n} when n > 0, row(uid)) end)

  defp wait_until(fun, ms \\ 5_000) do
    cond do
      fun.() ->
        :ok

      ms <= 0 ->
        flunk("condition not met in time")

      true ->
        Process.sleep(20)
        wait_until(fun, ms - 20)
    end
  end

  defp received?(msg) do
    receive do
      ^msg -> true
    after
      0 -> false
    end
  end

  ## tests

  test "a job is kept as an error when the service has no jobs_process/1" do
    start(NoHandlerSvc)
    uid = insert(NoHandlerSvc, type: "unknown", payload: 1)
    failed(uid)
    assert %{errors: 1, last_error: error} = row(uid)
    assert error == ~s[No jobs_process/1 handles this job (type "unknown")]
  end

  test "the payload does not reach the log or last_error when a handler fails" do
    start(LeakSvc)

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        for type <- ["clause", "match", "reply"] do
          uid = insert(LeakSvc, type: type, payload: %{ssn: "123-45-6789"})
          failed(uid)
          error = row(uid).last_error
          refute error =~ "123-45-6789"
          assert error =~ "jobs_process"
        end
      end)

    assert log =~ "MallaJobs job"
    refute log =~ "123-45-6789"
  end

  test "a job is kept as an error when every jobs_process/1 clause returns :cont" do
    start(ContSvc)
    known = insert(ContSvc, type: "known", payload: 1)
    unknown = insert(ContSvc, type: "unknown", payload: 1)
    gone(known)
    failed(unknown)
    assert row(unknown).last_error =~ "No jobs_process/1 handles this job"
  end

  test "a worker asked to stop finishes its job and starts no other" do
    start(DrainSvc)
    reqs = for _ <- 1..20, do: %{service: DrainSvc, payload: self()}
    {:ok, [first | rest]} = Worker.insert(reqs, service_id: DrainSvc)
    assert_receive {:started, ^first}, 3_000

    {us, :ok} = :timer.tc(fn -> stop_supervised!(DrainSvc) end)
    assert us < 1_500_000
    assert_received {:finished, ^first}

    # the signal may arrive just after the first job
    started = for uid <- rest, received?({:started, uid}), do: uid
    finished = for uid <- rest, received?({:finished, uid}), do: uid
    assert length(started) <= 1
    assert finished == started

    for uid <- rest -- finished, do: assert(%{errors: 0} = row(uid))
  end

  test "a hook that hangs is killed and the partition carries on" do
    start(SlowHookSvc)

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        done = insert(SlowHookSvc, type: "slow", payload: {self(), :done, :done})
        assert_receive {:hook, on_done}, 3_000
        error = insert(SlowHookSvc, type: "slow", payload: {self(), :error, :bad_reply})
        # jobs_error_delay/2 hangs too: the default delay applies
        assert_receive {:hook, on_error, 15}, 3_000
        insert(SlowHookSvc, payload: {self(), :next, :done})
        assert_receive {:started, :next}, 1_000

        gone(done)
        assert %{errors: 1} = row(error)
        refute Process.alive?(on_done)
        refute Process.alive?(on_error)
      end)

    assert log =~ "jobs_on_done killed after 200 ms"
    assert log =~ "jobs_error_delay killed after 200 ms"
    assert log =~ "jobs_on_error killed after 200 ms"
  end

  test "inserts more jobs than fit in one statement, all or none" do
    start(ContSvc)
    far = ~U[2099-01-01 00:00:00Z]

    reqs =
      for n <- 1..8_000, do: %{service: ContSvc, uid: "big-#{n}", payload: n, fire_time: far}

    count = fn -> Repo.query!("SELECT count(*) FROM pending_jobs").rows end

    assert {:ok, uids} = Worker.insert(reqs, service_id: ContSvc)
    assert length(uids) == 8_000
    assert count.() == [[8_000]]
    Repo.query!("DELETE FROM pending_jobs")

    assert {:ok, _} = Worker.insert_direct!(reqs, service_id: ContSvc)
    assert count.() == [[8_000]]
    Repo.query!("DELETE FROM pending_jobs")

    # the last row repeats a uid: the first statement is rolled back too
    repeated = reqs ++ [hd(reqs)]
    assert {:error, %Postgrex.Error{}} = Worker.insert(repeated, service_id: ContSvc)
    assert count.() == [[0]]

    # as the answer of a job
    start(ReplaceSvc)
    uid = insert(ReplaceSvc, type: "replace", payload: 8_000)
    wait_until(fn -> count.() == [[8_000]] end, 10_000)
    assert row(uid) == nil
  end

  test "a large insert keeps the timeout of the repo when it is longer", %{url: url} do
    far = ~U[2099-01-01 00:00:00Z]
    reqs = for n <- 1..5_001, do: %{service: TimeoutSvc, payload: n, fire_time: far}
    Process.put(:report_timeout, true)

    # two statements: 30 s unless the repo has more
    for {opts, expected} <- [
          {[], 30_000},
          {[timeout: 1_000], 30_000},
          {[timeout: 60_000], 60_000},
          {[timeout: :infinity], :infinity}
        ] do
      start_supervised!({ReliabilityTimeoutRepo, [url: url, pool_size: 3, log: false] ++ opts})
      start(TimeoutSvc)
      assert {:ok, _} = Worker.insert(reqs, service_id: TimeoutSvc)
      assert_received {:timeout, ^expected}
      stop_supervised!(TimeoutSvc)
      stop_supervised!(ReliabilityTimeoutRepo)
    end
  end

  test "warns about due jobs in a partition that no worker serves" do
    Repo.query!(
      "INSERT INTO pending_jobs (uid, service, partition, labels, fire, errors, payload) " <>
        "VALUES ('lost', 'MallaJobs.Test.ContSvc', 3, '{}', now() at time zone 'utc' - interval '5 s', 0, $1)",
      [:erlang.term_to_binary(1)]
    )

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        start(ContSvc)
        # the check comes before the jobs of the same round
        gone(insert(ContSvc, type: "known", payload: 1))
      end)

    assert log =~ "1 due jobs of MallaJobs.Test.ContSvc will not run"
    assert row("lost").errors == 0
  end

  test "warns when the pool has no connection left for the handlers", %{url: url} do
    for {size, warns?} <- [{2, true}, {5, false}] do
      start_supervised!({ReliabilitySmallRepo, url: url, pool_size: size, log: false})
      log = ExUnit.CaptureLog.capture_log(fn -> start(PoolSvc) end)
      assert log =~ "has 2 connections for the 2 partitions" == warns?
      stop_supervised!(PoolSvc)
      stop_supervised!(ReliabilitySmallRepo)
    end
  end

  test "a job may run longer than idle_in_transaction_session_timeout", %{url: url} do
    params = [idle_in_transaction_session_timeout: "400"]

    start_supervised!(
      {ReliabilityIdleRepo, url: url, pool_size: 4, log: false, parameters: params}
    )

    start(IdleSvc)

    uid = insert(IdleSvc, payload: self())
    assert_receive :idle_job_ran, 5_000
    gone(uid)
    refute_receive :idle_job_ran, 1_500

    # the session keeps its own value
    assert %{rows: [["400ms"]]} =
             ReliabilityIdleRepo.query!("SHOW idle_in_transaction_session_timeout")
  end

  test "a handler that deletes its own job gets an error at once, and its answer counts" do
    start(SelfDeleteSvc)

    for where <- [:handler, :task] do
      done = insert(SelfDeleteSvc, payload: {self(), where, :done})
      assert_receive {:deleted, ^done, {:error, :job_running}}, 1_500
      gone(done)

      retried = insert(SelfDeleteSvc, payload: {self(), where, {:retry_secs, 60, "later"}})
      assert_receive {:deleted, ^retried, {:error, :job_running}}, 1_500
      failed(retried)
      assert row(retried) == %{errors: 1, last_error: "later"}

      # from anywhere else it is deleted as usual
      assert :ok = Worker.delete_job(retried, service_id: SelfDeleteSvc)

      # also inside jobs_error_delay/2 (which runs under the same row lock)
      in_delay = insert(SelfDeleteSvc, type: "delete_in_delay", payload: {self(), where, :bad})
      assert_receive {:deleted_in_delay, ^in_delay, {:error, :job_running}}, 1_500
      failed(in_delay)
      assert :ok = Worker.delete_job(in_delay, service_id: SelfDeleteSvc)
    end
  end

  test "a payload that cannot be decoded does not hide the other jobs" do
    start(ContSvc)
    far = ~U[2099-01-01 00:00:00Z]
    for uid <- ["pre-1", "pre-2"], do: insert(ContSvc, uid: uid, payload: uid, fire_time: far)
    Repo.query!("UPDATE pending_jobs SET payload = $1 WHERE uid = 'pre-2'", [<<0, 1, 2>>])

    jobs = Worker.get_jobs("pre-", is_prefix: true, service_id: ContSvc)

    assert %{"pre-1" => "pre-1", "pre-2" => {:error, :undecodable}} =
             Map.new(jobs, &{&1.uid, &1.payload})

    assert {:ok, %{payload: {:error, :undecodable}}} =
             Worker.get_job("pre-2", service_id: ContSvc)

    assert {:ok, %{payload: <<0, 1, 2>>}} =
             Worker.get_job("pre-2", service_id: ContSvc, decode: false)
  end
end
