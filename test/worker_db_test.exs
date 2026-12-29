defmodule MallaJobs.Test.Repo do
  @moduledoc false
  use Ecto.Repo, otp_app: :malla_jobs, adapter: Ecto.Adapters.Postgres
end

defmodule MallaJobs.Test.JsonSerializer do
  @moduledoc false
  @behaviour MallaJobs.Serializer

  @impl true
  def encode(term), do: Jason.encode!(term)

  @impl true
  def decode(bin), do: Jason.decode!(bin)
end

defmodule MallaJobs.Test.Svc do
  @moduledoc false
  # timeout 1 s (3 s for "slow"), "limited" at 5/minute and "fast" at 1/200ms per partition
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      partitions: 2,
      repo: MallaJobs.Test.Repo,
      timeout: 1_000,
      timeouts: %{"slow" => 3_000},
      rates: %{"limited" => {5, :minute}, "fast" => {1, 200}}
    ]

  defcb jobs_process(job), do: MallaJobs.Test.Handler.jobs_process(job)
  defcb jobs_error_delay(job, error), do: MallaJobs.Test.Handler.jobs_error_delay(job, error)

  defcb jobs_on_error(job, error, delay),
    do: MallaJobs.Test.Handler.jobs_on_error(job, error, delay)
end

defmodule MallaJobs.Test.JsonSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      partitions: 1,
      repo: MallaJobs.Test.Repo,
      serializer: MallaJobs.Test.JsonSerializer
    ]

  defcb jobs_process(job), do: MallaJobs.Test.Handler.jobs_process(job)
end

defmodule MallaJobs.Test.SafeSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      partitions: 1,
      repo: MallaJobs.Test.Repo
    ]

  defcb jobs_process(job), do: MallaJobs.Test.Handler.jobs_process(job)
end

defmodule MallaJobs.Test.UnsafeSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      partitions: 1,
      repo: MallaJobs.Test.Repo,
      safe_decode: false
    ]

  defcb jobs_process(job), do: MallaJobs.Test.Handler.jobs_process(job)
end

defmodule MallaJobs.Test.MiddlewarePlugin do
  @moduledoc false
  use Malla.Plugin, plugin_deps: [MallaJobs]

  defcb service_cb_in(
          :jobs_process,
          [%MallaJobs.Job{type: "enriched", payload: {to, tag, _}} = job],
          opts
        )
        when is_pid(to) do
    send(to, {:cb_in, tag, :jobs_process})
    enriched = %{job | labels: Map.put(job.labels, "mw_enriched", true)}
    {:cont, [:jobs_process, [enriched], opts]}
  end

  defcb service_cb_in(:jobs_process, [%MallaJobs.Job{payload: {to, tag, _}}], _opts)
        when is_pid(to) do
    send(to, {:cb_in, tag, :jobs_process})
    :cont
  end

  defcb service_cb_in(_fun, _args, _opts), do: :cont

  defcb jobs_insert(_jobs, opts) do
    if to = Process.get(:plugin_trace), do: send(to, {:plugin_jobs_insert, opts})
    :cont
  end

  defcb jobs_insert_direct!(_jobs, opts) do
    if to = Process.get(:plugin_trace), do: send(to, {:plugin_jobs_insert_direct, opts})
    :cont
  end

  defcb jobs_before_insert(jobs, opts) do
    if Enum.any?(jobs, &(&1[:type] == "reject_me")) do
      {:error, :rejected_by_plugin}
    else
      labels = Map.put(opts[:labels] || %{}, "via_plugin", Atom.to_string(opts[:source]))
      {:cont, [jobs, Keyword.put(opts, :labels, labels)]}
    end
  end

  defcb jobs_process(%MallaJobs.Job{type: "plugin_owned", payload: {to, tag, :plugin}}) do
    send(to, {:plugin_handled, tag})
    :done
  end

  defcb jobs_process(_job), do: :cont

  defcb jobs_on_done(%MallaJobs.Job{type: "done_exits"}, _outcome), do: exit(:observer_crashed)

  defcb jobs_on_done(%MallaJobs.Job{payload: {to, tag, _}} = job, outcome) when is_pid(to) do
    send(to, {:plugin_on_done, tag, outcome, job})
    :cont
  end

  defcb jobs_on_done(_job, _outcome), do: :cont

  defcb jobs_error_delay(%MallaJobs.Job{type: "plugin_discard"}, _error), do: :discard
  defcb jobs_error_delay(_job, _error), do: :cont

  defcb jobs_on_error(%MallaJobs.Job{payload: {to, tag, _}} = job, error, delay)
        when is_pid(to) do
    send(to, {:plugin_on_error, tag, delay, error, job})
    :cont
  end

  defcb jobs_on_error(_job, _error, _delay), do: :cont
end

defmodule MallaJobs.Test.PluginSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs.Test.MiddlewarePlugin],
    malla_jobs: [
      partitions: 1,
      repo: MallaJobs.Test.Repo,
      timeout: 1_000
    ]

  # Delegate plugin-owned types down the chain
  defcb jobs_process(%MallaJobs.Job{type: "plugin_owned"}), do: :cont

  defcb jobs_process(%MallaJobs.Job{payload: {to, tag, {:spawn_replacement, req}}} = job) do
    send(to, {:svc_process, tag, job})
    {:jobs, [req]}
  end

  defcb jobs_process(%MallaJobs.Job{payload: {to, tag, action}} = job) do
    send(to, {:svc_process, tag, job})
    MallaJobs.Test.Handler.jobs_process(%MallaJobs.Job{job | payload: {to, tag, action}})
  end

  defcb jobs_on_done(%MallaJobs.Job{payload: {to, tag, _}}, outcome) when is_pid(to) do
    send(to, {:svc_on_done, tag, outcome})
    :cont
  end

  defcb jobs_on_done(_job, _outcome), do: :cont

  defcb jobs_on_error(%MallaJobs.Job{payload: {to, tag, _}}, _error, delay) when is_pid(to) do
    send(to, {:svc_on_error, tag, delay})
    :cont
  end

  defcb jobs_on_error(_job, _error, _delay), do: :cont
end

defmodule MallaJobs.WorkerDbTest do
  # Needs a throwaway Postgres: see test_helper.exs (MALLA_JOBS_TEST_DB_URL).
  #
  # Starts `MallaJobs.Test.Repo` and `MallaJobs.Test.Svc` (two partitions),
  # rebuilds `pending_jobs` with `MallaJobs.migrate/2` and drives the workers
  # through jobs whose payload says what `jobs_process` does
  # (`MallaJobs.Test.Handler`). Rows on partition 7, which no worker serves,
  # are run by hand with `run_job/2`.
  use ExUnit.Case, async: false

  @moduletag :db

  alias MallaJobs.Test.{JsonSvc, PluginSvc, Repo, SafeSvc, Svc, UnsafeSvc}
  alias MallaJobs.Worker

  @service "MallaJobs.Test.Svc"

  setup_all do
    url = System.get_env("MALLA_JOBS_TEST_DB_URL", "ecto://postgres@127.0.0.1/none")
    {:ok, _} = Repo.start_link(url: url, pool_size: 10, log: false)

    Repo.query!("DROP TABLE IF EXISTS pending_jobs")

    Repo.query!(
      "CREATE TABLE IF NOT EXISTS schema_migrations (version bigint PRIMARY KEY, inserted_at timestamp(0))"
    )

    # all of them: the table is new
    for mod <- MallaJobs.migrations(),
        do: Repo.query!("DELETE FROM schema_migrations WHERE version = #{mod.version()}")

    assert :ok = MallaJobs.migrate(Repo, log: false)
    assert :already_up = MallaJobs.migrate(Repo, log: false)

    {:ok, _} = Svc.start_link()
    wait_until(fn -> Worker.get_master(Svc, 0) != nil and Worker.get_master(Svc, 1) != nil end)
    :ok
  end

  setup do
    Malla.put_service_id(Svc)
    Repo.query!("DELETE FROM pending_jobs")
    :ok
  end

  ## helpers

  defp job(action, opts \\ []) do
    tag = make_ref()
    req = %{service: Svc, payload: {self(), tag, action}} |> Map.merge(Map.new(opts))
    {tag, req}
  end

  defp insert(action, opts \\ []) do
    {tag, req} = job(action, opts)
    {:ok, [uid]} = Worker.insert(req, service_id: Svc)
    {tag, uid}
  end

  # a row written straight to the table (defaults: due now, partition 7)
  defp raw_row(attrs) do
    row =
      Map.merge(
        %{
          uid: "raw-#{System.unique_integer([:positive])}",
          service: @service,
          type: nil,
          partition: 7,
          labels: %{},
          fire: DateTime.utc_now() |> DateTime.add(-1) |> DateTime.truncate(:second),
          errors: 0,
          last_error: nil,
          payload: :erlang.term_to_binary(:none)
        },
        attrs
      )

    {1, _} = Repo.insert_all("pending_jobs", [row])
    row.uid
  end

  defp payload(action) do
    tag = make_ref()
    {tag, :erlang.term_to_binary({self(), tag, action})}
  end

  # `%{errors, last_error, fire}` of a row, or nil once it is gone
  defp row(uid) do
    case Repo.query!("SELECT errors, last_error, fire FROM pending_jobs WHERE uid = $1", [uid]) do
      %{rows: [[errors, last_error, fire]]} ->
        %{errors: errors, last_error: last_error, fire: fire}

      %{rows: []} ->
        nil
    end
  end

  defp wait_until(fun, ms \\ 5_000) do
    cond do
      fun.() -> :ok
      ms <= 0 -> flunk("condition not met in time")
      true -> wait_again(fun, ms)
    end
  end

  defp wait_again(fun, ms) do
    Process.sleep(20)
    wait_until(fun, ms - 20)
  end

  defp gone(uid), do: wait_until(fn -> row(uid) == nil end)
  defp failed(uid), do: wait_until(fn -> match?(%{errors: n} when n > 0, row(uid)) end)

  defp worker_pid(p), do: MallaJobs.get_worker_pids(Svc) |> Map.new() |> Map.fetch!(p)

  defp secs_from_now(%NaiveDateTime{} = t),
    do: NaiveDateTime.diff(t, NaiveDateTime.utc_now(), :second)

  defp secs_from_now(%DateTime{} = t), do: DateTime.diff(t, DateTime.utc_now(), :second)

  defp state(p, opts \\ []), do: Worker.new_state(Svc, Repo, p, opts)

  ## replies

  test "done deletes the job and delivers standardized DateTime fire_time and atom service" do
    {tag, uid} = insert(:done)

    assert_receive {:job, ^tag, _,
                    %MallaJobs.Job{
                      uid: ^uid,
                      service: Svc,
                      fire_time: %DateTime{},
                      errors: 0
                    }},
                   3_000

    gone(uid)
  end

  test "snooze reschedules fire without incrementing errors or setting last_error" do
    {tag, uid} = insert({:reply, {:snooze, 120}})
    assert_receive {:job, ^tag, _, _}, 3_000

    wait_until(fn ->
      case row(uid) do
        %{errors: 0, last_error: nil, fire: fire} -> secs_from_now(fire) in 115..121
        _ -> false
      end
    end)

    assert %{errors: 0, last_error: nil} = row(uid)
  end

  test "retry_secs keeps it with one more error and a later fire" do
    {tag, uid} = insert({:reply, {:retry_secs, 120}})
    assert_receive {:job, ^tag, _, _}, 3_000
    failed(uid)
    assert %{errors: 1, last_error: "retry", fire: fire} = row(uid)
    assert secs_from_now(fire) in 115..121
  end

  test "retry_secs with custom reason stores reason and retry_secs 0 truncates to second" do
    {tag, uid} = insert({:reply, {:retry_secs, 120, :upstream_down}})
    assert_receive {:job, ^tag, _, _}, 3_000
    failed(uid)
    assert %{errors: 1, last_error: ":upstream_down", fire: fire} = row(uid)
    assert secs_from_now(fire) in 115..121

    # {:retry_secs, 0, reason} truncates fire to :second (never +1s rounded), so re-run is due at once
    {tag2, pl2} = payload({:reply, {:retry_secs, 0, "first reason"}})
    uid2 = raw_row(%{payload: pl2})
    assert {{:ran, :retry}, _} = Worker.run_job(uid2, state(7))
    assert_received {:job, ^tag2, _, _}
    assert %{errors: 1, last_error: "first reason"} = row(uid2)
    assert {{:ran, :retry}, _} = Worker.run_job(uid2, state(7))
    assert_received {:job, ^tag2, _, %MallaJobs.Job{errors: 1, last_error: "first reason"}}
  end

  test "{:jobs, new} replaces the job and wakes target partition after commit" do
    {tag2, req2} = job(:done, partition: 0)
    {tag, uid} = insert({:reply, {:jobs, [req2]}}, partition: 1)
    assert_receive {:job, ^tag, _, _}, 3_000
    # Cross-partition wake runs well before the 1s poll tick
    assert_receive {:job, ^tag2, _, %MallaJobs.Job{partition: 0, service: Svc}}, 350
    gone(uid)
  end

  test "{:jobs, new} with an invalid partition is an error and changes nothing else" do
    {_tag2, req2} = job(:done, partition: 9)
    {tag, uid} = insert({:reply, {:jobs, [req2]}})
    assert_receive {:job, ^tag, _, _}, 3_000
    failed(uid)
    assert row(uid).last_error =~ "invalid partition 9"
    assert %{rows: [[1]]} = Repo.query!("SELECT count(*) FROM pending_jobs")
  end

  test "an invalid reply is an error retried after 15 s" do
    {tag, uid} = insert({:reply, :whatever})
    assert_receive {:job, ^tag, _, _}, 3_000
    failed(uid)
    assert %{errors: 1, last_error: error, fire: fire} = row(uid)
    assert error =~ "Invalid response from jobs_process: :whatever"
    assert secs_from_now(fire) in 10..16
  end

  test "errors back off: the second waits 30 s" do
    {tag, payload} = payload({:reply, :whatever})
    uid = raw_row(%{payload: payload, errors: 1, last_error: "earlier"})
    assert {{:ran, :error}, _} = Worker.run_job(uid, state(7))
    assert_received {:job, ^tag, _, %MallaJobs.Job{errors: 1, last_error: "earlier"}}
    assert %{errors: 2, fire: fire} = row(uid)
    assert secs_from_now(fire) in 25..31
  end

  test "jobs_error_delay/2 and jobs_on_error/3 control discard, custom retry, and run outside transaction" do
    # :discard deletes the row and passes :discard to jobs_on_error/3
    {tag1, uid1} = insert(:raise, type: "discard_me", partition: 0)
    assert_receive {:job, ^tag1, _, _}, 3_000
    assert_receive {:on_error, ^tag1, %MallaJobs.Job{uid: ^uid1}, err1, :discard}, 3_000
    assert err1 =~ "boom"
    gone(uid1)

    # {:retry, 42} overrides exponential backoff
    {tag2, uid2} = insert(:raise, type: "custom_delay", partition: 0)
    assert_receive {:job, ^tag2, _, _}, 3_000
    assert_receive {:on_error, ^tag2, %MallaJobs.Job{uid: ^uid2}, _, 42}, 3_000
    failed(uid2)
    assert secs_from_now(row(uid2).fire) in 37..43

    # raise or exit inside jobs_error_delay/2 falls back to default 15s backoff
    {tag3, uid3} = insert(:raise, type: "delay_raises", partition: 0)
    assert_receive {:on_error, ^tag3, _, _, 15}, 3_000
    {tag4, uid4} = insert(:raise, type: "delay_exits", partition: 0)
    assert_receive {:on_error, ^tag4, _, _, 15}, 3_000
    failed(uid3)
    failed(uid4)

    # an exit inside jobs_on_error/3 does NOT roll back the DB retry update
    {tag5, uid5} = insert(:raise, type: "on_error_exits", partition: 0)
    assert_receive {:job, ^tag5, _, _}, 3_000
    failed(uid5)
    assert %{errors: 1} = row(uid5)
  end

  test "a raise neither stops the worker nor the next job" do
    pid = worker_pid(0)
    {tag, uid} = insert(:raise, partition: 0)
    {tag2, uid2} = insert(:done, partition: 0)
    assert_receive {:job, ^tag, _, _}, 3_000
    assert_receive {:job, ^tag2, _, _}, 3_000
    failed(uid)
    gone(uid2)
    assert row(uid).last_error =~ "boom"
    assert worker_pid(0) == pid
  end

  test "a corrupt payload is recorded on the job and the worker carries on" do
    pid = worker_pid(0)
    uid = raw_row(%{partition: 0, payload: <<1, 2, 3>>})
    {tag2, uid2} = insert(:done, partition: 0)
    assert_receive {:job, ^tag2, _, _}, 3_000
    failed(uid)
    gone(uid2)
    assert row(uid).last_error =~ "ArgumentError"
    assert worker_pid(0) == pid

    # Inspecting with decode: false returns raw binary without crashing
    assert {:ok, %MallaJobs.Job{payload: <<1, 2, 3>>}} =
             Worker.get_job(uid, service_id: Svc, decode: false)
  end

  test "a long text error is cut to 4000 characters" do
    {_tag, payload} = payload({:reply, {:retry_secs, 60, String.duplicate("x", 10_000)}})
    uid = raw_row(%{payload: payload})
    assert {{:ran, :retry}, _} = Worker.run_job(uid, state(7))
    assert String.length(row(uid).last_error) == 4_000
  end

  ## which rows run

  test "a job not yet due is skipped" do
    {_tag, payload} = payload(:done)
    future = DateTime.utc_now() |> DateTime.add(60) |> DateTime.truncate(:second)
    uid = raw_row(%{payload: payload, fire: future})
    assert {:skipped, _} = Worker.run_job(uid, state(7))
    assert %{errors: 0} = row(uid)
  end

  test "a row locked by another connection is skipped, then runs" do
    {tag, payload} = payload(:done)
    uid = raw_row(%{payload: payload})
    parent = self()

    holder =
      Task.async(fn ->
        Repo.transaction(fn ->
          Repo.query!("SELECT uid FROM pending_jobs WHERE uid = $1 FOR UPDATE", [uid])
          send(parent, :locked)

          receive do
            :release -> :ok
          end
        end)
      end)

    assert_receive :locked, 2_000
    assert {:skipped, _} = Worker.run_job(uid, state(7))
    refute_received {:job, ^tag, _, _}

    send(holder.pid, :release)
    Task.await(holder)
    assert {{:ran, :ok}, _} = Worker.run_job(uid, state(7))
    assert_received {:job, ^tag, _, _}
    assert row(uid) == nil
  end

  test "jobs of another service or partition are left alone" do
    {tag, payload} = payload(:done)
    other = raw_row(%{payload: payload, service: "Other.Service", partition: 0})
    mine = raw_row(%{payload: payload, partition: 7})

    assert {:skipped, _} = Worker.run_job(other, state(0))
    assert {:skipped, _} = Worker.run_job(mine, state(0))

    Process.sleep(1_500)
    refute_received {:job, ^tag, _, _}
    assert %{errors: 0} = row(other)
    assert %{errors: 0} = row(mine)
  end

  test "jobs of a set run in order" do
    reqs = for n <- 1..20, do: %{service: Svc, payload: {self(), n, :done}}
    {:ok, uids} = Worker.insert(reqs, service_id: Svc, partition: 1)
    assert length(uids) == 20

    for n <- 1..20, do: assert_receive({:job, ^n, _, _}, 3_000)
    for uid <- uids, do: gone(uid)
  end

  test "a shared fire_time keeps the order of the set" do
    at = DateTime.utc_now() |> DateTime.add(-5)
    reqs = for n <- 1..10, do: %{service: Svc, payload: {self(), n, :done}, fire_time: at}
    {:ok, _} = Worker.insert(reqs, service_id: Svc, partition: 1)
    for n <- 1..10, do: assert_receive({:job, ^n, _, _}, 3_000)
  end

  ## inserting & querying

  test "an insert does not wait for a long job, and runs right after it" do
    {tag, uid} = insert({:sleep, 800}, partition: 0)
    assert_receive {:job, ^tag, _, _}, 3_000

    {tag2, req2} = job(:done, partition: 0)
    {us, {:ok, [uid2]}} = :timer.tc(fn -> Worker.insert(req2, service_id: Svc) end)
    assert us < 200_000

    assert_receive {:job, ^tag2, _, _}, 2_000
    gone(uid)
    gone(uid2)
  end

  test "an insert wakes the master: the job runs well before the next tick" do
    for _ <- 1..5 do
      {tag, _uid} = insert(:done, partition: 1)
      assert_receive {:job, ^tag, _, _}, 250
    end
  end

  test "an invalid partition is refused" do
    {_tag, req} = job(:done)
    assert Worker.insert(req, service_id: Svc, partition: 2) == {:error, {:invalid_partition, 2}}

    assert Worker.insert(Map.put(req, :partition, 5), service_id: Svc) ==
             {:error, {:invalid_partition, 5}}

    assert_raise ArgumentError, ~r/invalid partition/, fn ->
      Worker.insert_direct!(req, service_id: Svc, partition: 2)
    end

    assert %{rows: [[0]]} = Repo.query!("SELECT count(*) FROM pending_jobs")
  end

  test "insert_direct! inside a rolled back transaction leaves nothing" do
    {_tag, req} = job(:done)

    Repo.transaction(fn ->
      {:ok, [_]} = Worker.insert_direct!(req, service_id: Svc, partition: 1)
      Repo.rollback(:no)
    end)

    assert %{rows: [[0]]} = Repo.query!("SELECT count(*) FROM pending_jobs")
  end

  test "a duplicate uid is an error, not a crash" do
    {_tag, req} = job({:sleep, 0}, uid: "dup", fire_time: DateTime.add(DateTime.utc_now(), 60))
    assert {:ok, ["dup"]} = Worker.insert(req, service_id: Svc)
    assert {:error, %Postgrex.Error{}} = Worker.insert(req, service_id: Svc)
  end

  test "unstarted service checks across Worker API" do
    assert Worker.insert(%{service: Svc, payload: 1}, service_id: Not.Started) ==
             {:error, :service_not_available}

    assert Worker.get_job("u", service_id: Not.Started) == {:error, :service_not_available}
    assert Worker.delete_job("u", service_id: Not.Started) == {:error, :service_not_available}

    assert_raise ArgumentError, ~r/not started/, fn ->
      Worker.get_pending_stats(service_id: Not.Started)
    end
  end

  test "get_jobs finds by prefix without treating _ and % as wildcards, returning DateTime" do
    {_t, a} = job(:done, uid: "pre_1", fire_time: DateTime.add(DateTime.utc_now(), 60))
    {_t, b} = job(:done, uid: "preX1", fire_time: DateTime.add(DateTime.utc_now(), 60))
    {:ok, _} = Worker.insert([a], service_id: Svc)
    {:ok, _} = Worker.insert([b], service_id: Svc)

    assert ["pre_1"] =
             Worker.get_jobs("pre_", is_prefix: true, service_id: Svc) |> Enum.map(& &1.uid)

    assert {:ok, %MallaJobs.Job{service: Svc, fire_time: %DateTime{}}} =
             Worker.get_job("pre_1", service_id: Svc)

    assert :ok = Worker.delete_job("pre_1", service_id: Svc)
    assert {:error, :job_not_found} = Worker.delete_job("pre_1", service_id: Svc)
  end

  test "get_pending, get_pending_errors, and get_pending_stats are scoped per service" do
    future = DateTime.utc_now() |> DateTime.add(120) |> DateTime.truncate(:second)
    past = DateTime.utc_now() |> DateTime.add(-30) |> DateTime.truncate(:second)

    raw_row(%{service: @service, type: "a", fire: past, errors: 0})
    raw_row(%{service: @service, type: "b", fire: future, errors: 0})
    raw_row(%{service: @service, type: "a", fire: future, errors: 2})
    raw_row(%{service: "Other.Service", type: "a", fire: past, errors: 0})
    raw_row(%{service: "Other.Service", type: "a", fire: future, errors: 1})

    assert Worker.get_pending(service_id: Svc) == 2
    assert Worker.get_pending(service_id: Svc, due_only: true) == 1
    assert Worker.get_pending(service_id: Svc, type: "b") == 1
    assert Worker.get_pending_errors(service_id: Svc) == 1

    stats = Worker.get_pending_stats(service_id: Svc)
    assert stats.due == 1
    assert stats.scheduled == 1
    assert stats.errors == 1
    assert stats.oldest_due_age_seconds >= 25

    all_stats = Worker.get_pending_stats(service_id: Svc, all_services: true)
    assert all_stats.due == 2
    assert all_stats.scheduled == 1
    assert all_stats.errors == 2
  end

  ## plugin inspection

  test "MallaJobs inspection helpers report partitions, pids, queues, and memory" do
    assert MallaJobs.get_partitions(Svc) == 2
    pids = MallaJobs.get_worker_pids(Svc)
    assert length(pids) == 2
    assert Enum.all?(pids, fn {pos, pid} -> pos in [0, 1] and is_pid(pid) end)
    assert MallaJobs.get_queues(Svc) >= 0
    assert MallaJobs.get_memory(Svc) > 0
  end

  ## serialization & safe_decode

  test "custom MallaJobs.Serializer encodes and decodes JSON payloads" do
    start_supervised!(JsonSvc)
    wait_until(fn -> Worker.get_master(JsonSvc, 0) != nil end)

    pid_str = self() |> :erlang.pid_to_list() |> List.to_string()

    {:ok, [uid]} =
      Worker.insert(%{service: JsonSvc, payload: %{"to" => pid_str, "tag" => "j1"}},
        service_id: JsonSvc
      )

    assert_receive {:json_job, "j1", %MallaJobs.Job{uid: ^uid, service: JsonSvc}}, 3_000
    gone(uid)
  end

  test "payloads with unknown atoms are rejected by default, and run with safe_decode: false" do
    for svc <- [SafeSvc, UnsafeSvc] do
      start_supervised!(svc)
      wait_until(fn -> Worker.get_master(svc, 0) != nil end)
    end

    # ETF SMALL_ATOM_UTF8_EXT (119) of an atom that is not in the atom table
    etf = fn ->
      name = "unknown_atom_#{System.unique_integer([:positive])}"
      <<131, 119, byte_size(name), name::binary>>
    end

    uid = raw_row(%{service: "MallaJobs.Test.SafeSvc", partition: 0, payload: etf.()})
    failed(uid)
    assert row(uid).last_error =~ "Cannot decode the payload: ArgumentError"
    assert row(uid).last_error =~ ":safe_decode"

    # it is decoded, and fails later: it is not what the handler expects
    uid = raw_row(%{service: "MallaJobs.Test.UnsafeSvc", partition: 0, payload: etf.()})
    failed(uid)
    assert row(uid).last_error =~ "FunctionClauseError"
  end

  ## master

  test "a :global name conflict makes the worker stop being master" do
    pid = worker_pid(1)
    assert :sys.get_state(pid).is_master
    send(pid, {:global_name_conflict, {Worker, Svc, 1}})
    refute :sys.get_state(pid).is_master
    # it takes the name back on its next check, as it is still registered
    wait_until(fn -> :sys.get_state(pid).is_master end, 7_000)
  end

  test "a stray message does not crash the worker" do
    pid = worker_pid(0)
    send(pid, :what_is_this)
    send(pid, {:safe_call, make_ref(), {:ok, :done}})
    assert :sys.get_state(pid).is_master
    assert worker_pid(0) == pid
  end

  ## timeouts

  test "a job over its timeout is killed and recorded; its type may have a longer one" do
    {tag, uid} = insert({:sleep, 1_500}, partition: 1)
    assert_receive {:job, ^tag, job_pid, _}, 3_000
    failed(uid)
    assert row(uid).last_error == "Timeout after 1000 ms"
    refute Process.alive?(job_pid)

    {tag, uid} = insert({:sleep, 1_500}, partition: 1, type: "slow")
    assert_receive {:job, ^tag, _, _}, 3_000
    gone(uid)
  end

  test "a hanging job's linked processes die with it" do
    {tag, uid} = insert(:hang_linked, partition: 1)
    assert_receive {:linked, ^tag, linked}, 3_000
    ref = Process.monitor(linked)
    assert_receive {:DOWN, ^ref, :process, ^linked, :killed}, 3_000
    failed(uid)
  end

  ## rate limit & telemetry

  test "sub-second rate limits wake faster than the 1 s poll tick" do
    reqs =
      for n <- 1..4 do
        %{service: Svc, type: "fast", payload: {self(), {:fast, n}, :done}}
      end

    {us, _} =
      :timer.tc(fn ->
        {:ok, _} = Worker.insert(reqs, service_id: Svc, partition: 0)
        for n <- 1..4, do: assert_receive({:job, {:fast, ^n}, _, _}, 2_000)
      end)

    # 4 jobs at 1/200ms should finish in ~600ms (< 1.5s vs > 3s if limited to 1s tick)
    assert us < 1_500_000
  end

  test "telemetry emits insert, done, and run events across outcomes including timeout" do
    test = self()
    handler = "telemetry-#{inspect(test)}"

    :telemetry.attach_many(
      handler,
      [
        [:malla_jobs, :insert],
        [:malla_jobs, :done],
        [:malla_jobs, :run]
      ],
      fn event, meas, meta, _ ->
        if meta.service == @service do
          send(test, {:telemetry, event, meas, meta})
        end
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    {_tag, uid1} = insert(:done, partition: 0, type: "t_ok")

    assert_receive {:telemetry, [:malla_jobs, :insert], %{value: 1},
                    %{part: 0, op: :insert, type: "t_ok"}},
                   2_000

    assert_receive {:telemetry, [:malla_jobs, :done], %{value: 1},
                    %{part: 0, op: :ok, type: "t_ok"}},
                   2_000

    assert_receive {:telemetry, [:malla_jobs, :run], %{counter: 1, duration: dur1},
                    %{outcome: :ok, type: "t_ok"}},
                   2_000

    assert is_integer(dur1) and dur1 >= 0
    gone(uid1)

    {_tag, uid2} = insert({:sleep, 1_300}, partition: 1, type: "t_to")

    assert_receive {:telemetry, [:malla_jobs, :done], %{value: 1},
                    %{part: 1, op: :error, type: "t_to"}},
                   3_000

    assert_receive {:telemetry, [:malla_jobs, :run], %{counter: 1, duration: dur2},
                    %{outcome: :timeout, type: "t_to"}},
                   3_000

    assert dur2 >= 900
    failed(uid2)

    # {:jobs, new} emits [:malla_jobs, :insert] with op: :reinsert for replacement jobs
    replacement = %{
      service: Svc,
      type: "t_reins_child",
      payload: {self(), make_ref(), :done}
    }

    {_tag, uid3} = insert({:reply, {:jobs, [replacement]}}, partition: 0, type: "t_reins_parent")

    assert_receive {:telemetry, [:malla_jobs, :insert], %{value: 1},
                    %{part: 0, op: :reinsert, type: "t_reins_child"}},
                   2_000

    gone(uid3)
  end

  test "a limited type runs its count and the rest wait untouched" do
    test = self()
    handler = "held-#{inspect(test)}"

    :telemetry.attach(
      handler,
      [:malla_jobs, :held],
      fn _, %{value: v}, meta, _ -> send(test, {:held, meta.part, meta.type, v}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    limited =
      for n <- 1..8, do: %{service: Svc, type: "limited", payload: {self(), {:l, n}, :done}}

    free = for n <- 1..3, do: %{service: Svc, payload: {self(), {:u, n}, :done}}
    other = for n <- 1..3, do: %{service: Svc, type: "other", payload: {self(), {:o, n}, :done}}
    {:ok, _} = Worker.insert(limited ++ free ++ other, service_id: Svc, partition: 0)

    for n <- 1..5, do: assert_receive({:job, {:l, ^n}, _, _}, 3_000)
    for n <- 1..3, do: assert_receive({:job, {:u, ^n}, _, _}, 3_000)
    for n <- 1..3, do: assert_receive({:job, {:o, ^n}, _, _}, 3_000)

    Process.sleep(2_500)
    refute_received {:job, {:l, _}, _, _}

    assert %{rows: [[3, 0]]} =
             Repo.query!("SELECT count(*), sum(errors) FROM pending_jobs WHERE type = 'limited'")

    assert %{rows: [[3]]} = Repo.query!("SELECT count(*) FROM pending_jobs")

    # the gauge counts the held-back jobs of partition 0, and 0 in partition 1
    assert_receive {:held, 0, "limited", 3}, 2_000
    assert_receive {:held, 1, "limited", 0}, 2_000

    # with the type held back, the query that leaves it out still finds others
    {tag, uid} = insert(:done, partition: 0)
    assert_receive {:job, ^tag, _, _}, 2_000
    gone(uid)
    refute_received {:job, {:l, _}, _, _}
  end

  ## plugin composition

  test "stacked defcb plugin intercepts inserts, transforms jobs, observes outcomes, and runs via service_cb_in" do
    start_supervised!(PluginSvc)
    wait_until(fn -> Worker.get_master(PluginSvc, 0) != nil end)

    Process.put(:plugin_trace, self())
    on_exit(fn -> Process.delete(:plugin_trace) end)

    # 1. Arity-1 jobs_insert/1 chains through MiddlewarePlugin.jobs_insert/2 and jobs_before_insert/2
    t_owned = make_ref()

    assert {:ok, [uid_owned]} =
             PluginSvc.jobs_insert(%{
               service: PluginSvc,
               type: "plugin_owned",
               payload: {self(), t_owned, :plugin}
             })

    assert_received {:plugin_jobs_insert, []}
    assert_receive {:cb_in, ^t_owned, :jobs_process}, 3_000
    assert_receive {:plugin_handled, ^t_owned}, 3_000
    refute_received {:svc_process, ^t_owned, _}

    assert_receive {:plugin_on_done, ^t_owned, :ok,
                    %MallaJobs.Job{labels: %{"via_plugin" => "insert"}}},
                   3_000

    assert_receive {:svc_on_done, ^t_owned, :ok}, 3_000
    gone(uid_owned)

    # 2. Enriched job via jobs_insert_direct!/1 receives modified job and labels, observes :snooze
    t_snooze = make_ref()

    assert {:ok, [uid_snooze]} =
             PluginSvc.jobs_insert_direct!(%{
               service: PluginSvc,
               type: "enriched",
               payload: {self(), t_snooze, {:reply, {:snooze, 120}}}
             })

    assert_received {:plugin_jobs_insert_direct, []}

    assert_receive {:svc_process, ^t_snooze,
                    %MallaJobs.Job{labels: %{"via_plugin" => "direct", "mw_enriched" => true}}},
                   3_000

    assert_receive {:plugin_on_done, ^t_snooze, :snooze, _}, 3_000
    assert_receive {:svc_on_done, ^t_snooze, :snooze}, 3_000
    assert %{errors: 0} = row(uid_snooze)

    # 3. {:jobs, new} invokes jobs_before_insert/2 with source: :reinsert and notifies :reinsert on done
    t_parent = make_ref()
    t_child = make_ref()

    child_req = %{
      service: PluginSvc,
      type: "enriched",
      payload: {self(), t_child, :done}
    }

    assert {:ok, [uid_parent]} =
             PluginSvc.jobs_insert(%{
               service: PluginSvc,
               payload: {self(), t_parent, {:spawn_replacement, child_req}}
             })

    assert_receive {:plugin_on_done, ^t_parent, :reinsert, _}, 3_000
    assert_receive {:svc_on_done, ^t_parent, :reinsert}, 3_000

    assert_receive {:svc_process, ^t_child,
                    %MallaJobs.Job{labels: %{"via_plugin" => "reinsert", "mw_enriched" => true}}},
                   3_000

    assert_receive {:plugin_on_done, ^t_child, :ok, _}, 3_000
    gone(uid_parent)

    # 4. jobs_before_insert/2 rejection across all 3 paths
    assert {:error, :rejected_by_plugin} =
             PluginSvc.jobs_insert(%{service: PluginSvc, type: "reject_me", payload: :x})

    assert_raise ArgumentError, ~r/rejected_by_plugin/, fn ->
      PluginSvc.jobs_insert_direct!(%{service: PluginSvc, type: "reject_me", payload: :x})
    end

    t_bad_reinsert = make_ref()

    assert {:ok, [uid_bad_reinsert]} =
             PluginSvc.jobs_insert(%{
               service: PluginSvc,
               payload:
                 {self(), t_bad_reinsert,
                  {:spawn_replacement, %{service: PluginSvc, type: "reject_me", payload: :x}}}
             })

    failed(uid_bad_reinsert)
    assert row(uid_bad_reinsert).last_error =~ "rejected_by_plugin"

    # 5. jobs_error_delay/2 + jobs_on_error/3 chain via :cont across plugin and service
    t_discard = make_ref()

    assert {:ok, [uid_discard]} =
             PluginSvc.jobs_insert(%{
               service: PluginSvc,
               type: "plugin_discard",
               payload: {self(), t_discard, :raise}
             })

    assert_receive {:plugin_on_error, ^t_discard, :discard, err, _}, 3_000
    assert err =~ "boom"
    assert_receive {:svc_on_error, ^t_discard, :discard}, 3_000
    gone(uid_discard)

    # 6. Exit inside jobs_on_done/2 never rolls back delete or crashes worker
    t_exit = make_ref()

    assert {:ok, [uid_exit]} =
             PluginSvc.jobs_insert(%{
               service: PluginSvc,
               type: "done_exits",
               payload: {self(), t_exit, :done}
             })

    assert_receive {:svc_process, ^t_exit, _}, 3_000
    gone(uid_exit)
  end
end
