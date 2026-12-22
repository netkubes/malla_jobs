defmodule MallaJobs.Test.StressRepo do
  @moduledoc false
  use Ecto.Repo, otp_app: :malla_jobs, adapter: Ecto.Adapters.Postgres
end

defmodule MallaJobs.Test.StressOutageRepo do
  @moduledoc false
  use Ecto.Repo, otp_app: :malla_jobs, adapter: Ecto.Adapters.Postgres
end

defmodule MallaJobs.Test.StressFifoSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: MallaJobs.Test.StressRepo,
      partitions: 1,
      timeout: 5_000
    ]

  defcb jobs_process(%MallaJobs.Job{payload: {table, seq}}) do
    order = :ets.update_counter(table, :seq, 1, {:seq, 0})
    :ets.insert(table, {order, seq})
    :done
  end
end

defmodule MallaJobs.Test.StressMultiSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: MallaJobs.Test.StressRepo,
      partitions: 4,
      timeout: 5_000
    ]

  defcb jobs_process(%MallaJobs.Job{payload: {table, id}}) do
    :ets.insert(table, {id})
    :done
  end
end

defmodule MallaJobs.Test.StressRateSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: MallaJobs.Test.StressRepo,
      partitions: 1,
      rates: %{"limited" => {5, :minute}, nil => {3, :minute}}
    ]

  defcb jobs_process(%MallaJobs.Job{type: type, payload: {to, tag}}) do
    send(to, {:rate_job, type, tag})
    :done
  end
end

defmodule MallaJobs.Test.StressGracefulSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: MallaJobs.Test.StressRepo,
      partitions: 1,
      timeout: 2_000,
      shutdown: 2_500
    ]

  defcb jobs_process(%MallaJobs.Job{payload: {:graceful, to, tag, sleep_ms}}) do
    send(to, {:started, tag})
    Process.sleep(sleep_ms)
    send(to, {:finished, tag})
    :done
  end
end

defmodule MallaJobs.Test.StressShortShutdownSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: MallaJobs.Test.StressRepo,
      partitions: 1,
      timeout: 5_000,
      shutdown: 150
    ]

  defcb jobs_process(%MallaJobs.Job{payload: {:hang_linked, to, tag}}) do
    linked = spawn_link(fn -> Process.sleep(:infinity) end)
    send(to, {:hang_started, tag, self(), linked})
    Process.sleep(:infinity)
  end
end

defmodule MallaJobs.Test.StressReconfigSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: MallaJobs.Test.StressRepo,
      partitions: 1,
      timeout: 1_000
    ]

  defcb jobs_process(%MallaJobs.Job{payload: {to, tag}, partition: part}) do
    send(to, {:reconfig_job, tag, part})
    :done
  end
end

defmodule MallaJobs.Test.StressOutageSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: MallaJobs.Test.StressOutageRepo,
      partitions: 1,
      timeout: 1_000
    ]

  defcb jobs_process(%MallaJobs.Job{payload: {to, tag}}) do
    send(to, {:outage_job, tag})
    :done
  end
end

defmodule MallaJobs.StressDbTest do
  # High-volume draining, concurrent producers, large rate-limiter backlogs,
  # graceful/forced shutdowns, live reconfigure/1, DB outage recovery, and
  # migration down/up lifecycle tests.
  use ExUnit.Case, async: false

  @moduletag :db

  alias MallaJobs.Migrations.PendingJobs00
  alias MallaJobs.Worker

  alias MallaJobs.Test.{
    StressFifoSvc,
    StressGracefulSvc,
    StressMultiSvc,
    StressOutageRepo,
    StressOutageSvc,
    StressRateSvc,
    StressReconfigSvc,
    StressRepo,
    StressShortShutdownSvc
  }

  @stress_services [
    "MallaJobs.Test.StressFifoSvc",
    "MallaJobs.Test.StressMultiSvc",
    "MallaJobs.Test.StressRateSvc",
    "MallaJobs.Test.StressGracefulSvc",
    "MallaJobs.Test.StressShortShutdownSvc",
    "MallaJobs.Test.StressReconfigSvc",
    "MallaJobs.Test.StressOutageSvc"
  ]

  setup_all do
    url = System.get_env("MALLA_JOBS_TEST_DB_URL", "ecto://postgres@127.0.0.1/none")
    {:ok, _} = StressRepo.start_link(url: url, pool_size: 16, log: false)

    StressRepo.query!(
      "CREATE TABLE IF NOT EXISTS schema_migrations (version bigint PRIMARY KEY, inserted_at timestamp(0))"
    )

    _ = MallaJobs.migrate(StressRepo, log: false)
    %{url: url}
  end

  setup do
    cleanup_stress_rows()
    on_exit(fn -> cleanup_stress_rows() end)
    :ok
  end

  defp cleanup_stress_rows do
    if Process.whereis(StressRepo) do
      StressRepo.query!("DELETE FROM pending_jobs WHERE service = ANY($1)", [@stress_services])
    end
  end

  defp pending_count(svc_mod) do
    service = Malla.get_service_name(svc_mod)

    %{rows: [[count]]} =
      StressRepo.query!("SELECT count(*) FROM pending_jobs WHERE service = $1", [service])

    count
  end

  defp wait_masters(svc_mod) do
    wait_until(fn ->
      partitions = MallaJobs.get_partitions(svc_mod)

      partitions > 0 and
        Enum.all?(0..(partitions - 1), fn p ->
          is_pid(Worker.get_master(svc_mod, p))
        end)
    end)
  end

  defp wait_until(fun, ms \\ 10_000) do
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

  test "drains 1,250 jobs on 1 partition in strict FIFO across multiple batches and yields" do
    start_supervised!(StressFifoSvc)
    wait_masters(StressFifoSvc)

    table = :ets.new(:stress_fifo, [:ordered_set, :public])

    reqs =
      for seq <- 1..1_250 do
        %{service: StressFifoSvc, payload: {table, seq}}
      end

    # Single batch exceeds @batch (100) and @max_batches * @batch (1,000),
    # forcing multiple self-:wake yields with strict microsecond UID ordering.
    {:ok, uids} = Worker.insert(reqs, service_id: StressFifoSvc, partition: 0)
    assert length(uids) == 1_250

    wait_until(fn -> pending_count(StressFifoSvc) == 0 end, 15_000)

    recorded =
      :ets.tab2list(table)
      |> Enum.reject(&match?({:seq, _}, &1))
      |> Enum.map(fn {_order, seq} -> seq end)

    assert recorded == Enum.to_list(1..1_250)
  end

  test "8 concurrent producers inserting 1,200 jobs while 4 partitions actively drain" do
    start_supervised!(StressMultiSvc)
    wait_masters(StressMultiSvc)

    table = :ets.new(:stress_multi, [:bag, :public])

    producers =
      for worker_idx <- 0..7 do
        Task.async(fn ->
          for batch_idx <- 0..9 do
            reqs =
              for item <- 0..14 do
                id = worker_idx * 150 + batch_idx * 15 + item
                %{service: StressMultiSvc, payload: {table, id}}
              end

            {:ok, uids} = Worker.insert(reqs, service_id: StressMultiSvc)
            assert length(uids) == 15
          end
        end)
      end

    Task.await_many(producers, 15_000)
    wait_until(fn -> pending_count(StressMultiSvc) == 0 end, 15_000)

    seen = :ets.tab2list(table) |> Enum.map(fn {id} -> id end)
    assert length(seen) == 1_200
    assert MapSet.new(seen) == MapSet.new(0..1_199)
  end

  test "large rate-limiter backlog of 2,500 limited + nil rows does not starve unthrottled jobs" do
    test_pid = self()
    handler = "stress-held-#{inspect(test_pid)}"
    svc_name = Malla.get_service_name(StressRateSvc)

    :telemetry.attach(
      handler,
      [:malla_jobs, :held],
      fn _, %{value: v}, meta, _ ->
        if meta.class == svc_name, do: send(test_pid, {:held, meta.part, meta.type, v})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    start_supervised!(StressRateSvc)
    wait_masters(StressRateSvc)

    past = DateTime.add(DateTime.utc_now(), -5) |> DateTime.truncate(:second)

    for chunk <- Enum.chunk_every(1..2_000, 500) do
      reqs =
        for n <- chunk do
          %{
            service: StressRateSvc,
            type: "limited",
            fire_time: past,
            payload: {test_pid, {:l, n}}
          }
        end

      {:ok, _} = Worker.insert(reqs, service_id: StressRateSvc, partition: 0)
    end

    nil_reqs =
      for n <- 1..500 do
        %{service: StressRateSvc, type: nil, fire_time: past, payload: {test_pid, {:n, n}}}
      end

    {:ok, _} = Worker.insert(nil_reqs, service_id: StressRateSvc, partition: 0)

    # First let the initial bucket allowances drain (5 limited + 3 nil)
    for n <- 1..5, do: assert_receive({:rate_job, "limited", {:l, ^n}}, 5_000)
    for n <- 1..3, do: assert_receive({:rate_job, nil, {:n, ^n}}, 5_000)

    # Enqueue 20 unthrottled jobs with newer fire_time behind 2,492 held rows
    free_reqs =
      for n <- 1..20 do
        %{service: StressRateSvc, type: "free", payload: {test_pid, {:f, n}}}
      end

    {:ok, _} = Worker.insert(free_reqs, service_id: StressRateSvc, partition: 0)

    for n <- 1..20, do: assert_receive({:rate_job, "free", {:f, ^n}}, 5_000)

    assert_receive {:held, 0, "limited", 1_995}, 3_000
    assert_receive {:held, 0, nil, 497}, 3_000

    # Extra settle wait verifies exhausted types remain paused
    Process.sleep(1_200)
    refute_received {:rate_job, "limited", _}
    refute_received {:rate_job, nil, _}
  end

  test "graceful shutdown waits for in-flight job; expired shutdown kills job + linked children" do
    # 1. Graceful shutdown completes in-flight job (400 ms job < 2,500 ms shutdown)
    start_supervised!(StressGracefulSvc)
    wait_masters(StressGracefulSvc)

    tag_ok = make_ref()

    {:ok, [uid_ok]} =
      Worker.insert(
        %{service: StressGracefulSvc, payload: {:graceful, self(), tag_ok, 400}},
        service_id: StressGracefulSvc,
        partition: 0
      )

    assert_receive {:started, ^tag_ok}, 3_000
    :ok = stop_supervised!(StressGracefulSvc)
    assert_receive {:finished, ^tag_ok}, 3_000

    assert %{rows: [[0]]} =
             StressRepo.query!("SELECT count(*) FROM pending_jobs WHERE uid = $1", [uid_ok])

    # 2. Short shutdown (150 ms) kills hanging job and its linked child without leaving row broken
    start_supervised!(StressShortShutdownSvc)
    wait_masters(StressShortShutdownSvc)

    tag_kill = make_ref()

    {:ok, [uid_kill]} =
      Worker.insert(
        %{service: StressShortShutdownSvc, payload: {:hang_linked, self(), tag_kill}},
        service_id: StressShortShutdownSvc,
        partition: 0
      )

    assert_receive {:hang_started, ^tag_kill, job_pid, linked_pid}, 3_000
    ref_job = Process.monitor(job_pid)
    ref_linked = Process.monitor(linked_pid)

    :ok = stop_supervised!(StressShortShutdownSvc)

    assert_receive {:DOWN, ^ref_job, :process, ^job_pid, _}, 1_500
    assert_receive {:DOWN, ^ref_linked, :process, ^linked_pid, _}, 1_500

    assert %{rows: [[0]]} =
             StressRepo.query!("SELECT errors FROM pending_jobs WHERE uid = $1", [uid_kill])
  end

  test "live reconfigure/1 restarts workers on config changes and is a no-op when unchanged" do
    start_supervised!(StressReconfigSvc)
    wait_masters(StressReconfigSvc)
    assert MallaJobs.get_partitions(StressReconfigSvc) == 1

    :ok =
      StressReconfigSvc.reconfigure(malla_jobs: [repo: StressRepo, partitions: 3, timeout: 2_000])

    wait_until(fn ->
      MallaJobs.get_partitions(StressReconfigSvc) == 3 and
        Enum.all?(0..2, &(Worker.get_master(StressReconfigSvc, &1) != nil))
    end)

    tag = make_ref()

    {:ok, [uid]} =
      Worker.insert(
        %{service: StressReconfigSvc, partition: 2, payload: {self(), tag}},
        service_id: StressReconfigSvc
      )

    assert_receive {:reconfig_job, ^tag, 2}, 3_000
    wait_until(fn -> pending_count(StressReconfigSvc) == 0 end)

    assert %{rows: [[0]]} =
             StressRepo.query!("SELECT count(*) FROM pending_jobs WHERE uid = $1", [uid])

    # Identical options with reordered keys must NOT restart workers
    pids_before = MallaJobs.get_worker_pids(StressReconfigSvc) |> Enum.sort()

    :ok =
      StressReconfigSvc.reconfigure(malla_jobs: [timeout: 2_000, partitions: 3, repo: StressRepo])

    Process.sleep(250)
    assert MallaJobs.get_worker_pids(StressReconfigSvc) |> Enum.sort() == pids_before
  end

  test "survives transient DB outage and supports migration down/up lifecycle", %{url: url} do
    # 1. Transient DB outage
    start_supervised!(%{
      id: StressOutageRepo,
      start: {StressOutageRepo, :start_link, [[url: url, pool_size: 4, log: false]]}
    })

    start_supervised!(StressOutageSvc)
    wait_masters(StressOutageSvc)
    [{0, worker_pid}] = MallaJobs.get_worker_pids(StressOutageSvc)

    # Stop the Repo so worker :process_events ticks encounter :noproc exits
    :ok = stop_supervised!(StressOutageRepo)
    Process.sleep(1_300)

    assert Process.alive?(worker_pid)
    assert :sys.get_state(worker_pid).is_master == true

    # Restore Repo and confirm normal execution resumes
    start_supervised!(%{
      id: StressOutageRepo,
      start: {StressOutageRepo, :start_link, [[url: url, pool_size: 4, log: false]]}
    })

    tag = make_ref()

    {:ok, [uid]} =
      Worker.insert(
        %{service: StressOutageSvc, partition: 0, payload: {self(), tag}},
        service_id: StressOutageSvc
      )

    assert_receive {:outage_job, ^tag}, 3_000
    wait_until(fn -> pending_count(StressOutageSvc) == 0 end)

    assert %{rows: [[0]]} =
             StressRepo.query!("SELECT count(*) FROM pending_jobs WHERE uid = $1", [uid])

    # 2. Migration down & clean re-up in an isolated schema
    schema = "malla_jobs_mig_test"
    StressRepo.query!("DROP SCHEMA IF EXISTS #{schema} CASCADE")
    StressRepo.query!("CREATE SCHEMA #{schema}")
    on_exit(fn -> StressRepo.query!("DROP SCHEMA IF EXISTS #{schema} CASCADE") end)

    assert :ok = MallaJobs.migrate(StressRepo, log: false, prefix: schema)
    assert :already_up = MallaJobs.migrate(StressRepo, log: false, prefix: schema)

    assert %{rows: [["malla_jobs_mig_test.pending_jobs"]]} =
             StressRepo.query!("SELECT to_regclass('#{schema}.pending_jobs')::text")

    assert %{rows: [[3]]} =
             StressRepo.query!(
               "SELECT count(*) FROM pg_indexes WHERE schemaname = $1 AND tablename = 'pending_jobs'",
               [schema]
             )

    assert :ok =
             Ecto.Migrator.down(StressRepo, PendingJobs00.version(), PendingJobs00,
               log: false,
               prefix: schema
             )

    assert %{rows: [[nil]]} =
             StressRepo.query!("SELECT to_regclass('#{schema}.pending_jobs')::text")

    assert :ok = MallaJobs.migrate(StressRepo, log: false, prefix: schema)
  end
end
