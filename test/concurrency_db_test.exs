defmodule MallaJobs.Test.ConcRepo do
  @moduledoc false
  use Ecto.Repo, otp_app: :malla_jobs, adapter: Ecto.Adapters.Postgres
end

defmodule MallaJobs.Test.ConcSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: MallaJobs.Test.ConcRepo,
      partitions: 1,
      concurrency: 8,
      timeout: 1_000,
      hook_timeout: 1_000
    ]

  defcb jobs_process(%MallaJobs.Job{type: "db_io", payload: {to, tag, sleep_ms}}) do
    %{rows: [[1]]} = MallaJobs.Test.ConcRepo.query!("SELECT 1")
    send(to, {:started, tag, self()})
    Process.sleep(sleep_ms)
    send(to, {:finished, tag})
    :done
  end

  defcb jobs_process(%MallaJobs.Job{type: "hang_linked", payload: {to, tag}}) do
    linked = spawn_link(fn -> Process.sleep(:infinity) end)
    send(to, {:hang_started, tag, self(), linked})
    Process.sleep(:infinity)
  end

  defcb jobs_process(%MallaJobs.Job{type: "replace", payload: {to, tag, child_req}}) do
    send(to, {:replacing, tag})
    {:jobs, [child_req]}
  end

  defcb jobs_process(%MallaJobs.Job{payload: {to, tag, action}}) do
    send(to, {:started, tag, self()})

    case action do
      :done -> :done
      {:reply, r} -> r
      {:sleep_reply, ms, r} -> Process.sleep(ms) && r
      :raise -> raise("conc boom")
      :exit -> exit(:conc_exit)
      :throw -> throw(:conc_throw)
      :kill -> Process.exit(self(), :kill)
      {:cont} -> :cont
    end
  end

  defcb jobs_error_delay(%MallaJobs.Job{type: "discard_me"}, _error), do: :discard
  defcb jobs_error_delay(%MallaJobs.Job{type: "custom_delay"}, _error), do: {:retry, 42}
  defcb jobs_error_delay(_job, _error), do: :default

  defcb jobs_on_done(%MallaJobs.Job{payload: {to, tag, _}}, outcome) when is_pid(to) do
    send(to, {:on_done, tag, outcome})
    :ok
  end

  defcb jobs_on_done(_job, _outcome), do: :ok

  defcb jobs_on_error(%MallaJobs.Job{payload: {to, tag, _}}, error, delay) when is_pid(to) do
    send(to, {:on_error, tag, error, delay})
    :ok
  end

  defcb jobs_on_error(_job, _error, _delay), do: :ok
end

defmodule MallaJobs.Test.ConcRateSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: MallaJobs.Test.ConcRepo,
      partitions: 1,
      concurrency: 8,
      timeout: 2_000,
      rates: %{"limited" => {3, :minute}}
    ]

  defcb jobs_process(%MallaJobs.Job{type: type, payload: {to, tag}}) do
    send(to, {:rate_ran, type, tag})
    :done
  end
end

defmodule MallaJobs.Test.ConcGracefulSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: MallaJobs.Test.ConcRepo,
      partitions: 1,
      concurrency: 4,
      timeout: 2_000,
      shutdown: 2_500
    ]

  defcb jobs_process(%MallaJobs.Job{uid: uid, payload: {to, sleep_ms}}) do
    send(to, {:g_started, uid})
    Process.sleep(sleep_ms)
    send(to, {:g_finished, uid})
    :done
  end
end

defmodule MallaJobs.Test.ConcShortShutdownSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: MallaJobs.Test.ConcRepo,
      partitions: 1,
      concurrency: 4,
      timeout: 5_000,
      shutdown: 150
    ]

  defcb jobs_process(%MallaJobs.Job{payload: {to, tag}}) do
    linked = spawn_link(fn -> Process.sleep(:infinity) end)
    send(to, {:s_started, tag, self(), linked})
    Process.sleep(:infinity)
  end
end

defmodule MallaJobs.Test.ConcSlowHookSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: MallaJobs.Test.ConcRepo,
      partitions: 1,
      concurrency: 8,
      timeout: 1_000,
      hook_timeout: 1_000
    ]

  defcb jobs_process(%MallaJobs.Job{uid: uid, payload: {to, reply}}) do
    send(to, {:ran, uid})
    if reply == :raise, do: raise("slow hook boom"), else: reply
  end

  defcb jobs_error_delay(_job, _error) do
    Process.sleep(200)
    {:retry, 60}
  end

  defcb jobs_on_done(%MallaJobs.Job{uid: uid, payload: {to, _}}, outcome) do
    Process.sleep(200)
    send(to, {:hook_done, uid, outcome})
  end
end

defmodule MallaJobs.Test.ConcSerialSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [repo: MallaJobs.Test.ConcRepo, partitions: 1, concurrency: 1]

  defcb jobs_process(%MallaJobs.Job{uid: uid, payload: to}) do
    send(to, {:serial_ran, uid})
    :done
  end
end

defmodule MallaJobs.ConcurrencyDbTest do
  use ExUnit.Case, async: false

  @moduletag :db

  alias MallaJobs.Test.{
    ConcGracefulSvc,
    ConcRateSvc,
    ConcRepo,
    ConcSerialSvc,
    ConcShortShutdownSvc,
    ConcSlowHookSvc,
    ConcSvc
  }

  alias MallaJobs.Worker

  setup_all do
    url = System.get_env("MALLA_JOBS_TEST_DB_URL", "ecto://postgres@127.0.0.1/none")
    # pool_size: 4 is deliberately smaller than concurrency: 8
    {:ok, _} = ConcRepo.start_link(url: url, pool_size: 4, log: false)

    ConcRepo.query!(
      "CREATE TABLE IF NOT EXISTS schema_migrations (version bigint PRIMARY KEY, inserted_at timestamp(0))"
    )

    _ = MallaJobs.migrate(ConcRepo, log: false)
    :ok
  end

  setup do
    ConcRepo.query!("DELETE FROM pending_jobs")
    on_exit(fn -> ConcRepo.query!("DELETE FROM pending_jobs") end)
    :ok
  end

  defp start(svc) do
    start_supervised!(svc)
    wait_until(fn -> Worker.get_master(svc, 0) != nil end)
  end

  defp row(uid) do
    case ConcRepo.query!(
           "SELECT errors, last_error, locked_until, locked_by FROM pending_jobs WHERE uid = $1",
           [uid]
         ) do
      %{rows: [[errors, last_error, locked_until, locked_by]]} ->
        %{
          errors: errors,
          last_error: last_error,
          locked_until: locked_until,
          locked_by: locked_by
        }

      %{rows: []} ->
        nil
    end
  end

  defp gone(uid), do: wait_until(fn -> row(uid) == nil end)
  defp failed(uid), do: wait_until(fn -> match?(%{errors: n} when n > 0, row(uid)) end)

  defp wait_until(fun, ms \\ 5_000) do
    cond do
      fun.() -> :ok
      ms <= 0 -> flunk("condition not met in time")
      true -> Process.sleep(20) && wait_until(fun, ms - 20)
    end
  end

  test "runs 8 concurrent I/O jobs with repo queries on a pool_size: 4 pool" do
    start(ConcSvc)
    me = self()

    reqs =
      for i <- 1..8,
          do: %{service: ConcSvc, type: "db_io", payload: {me, i, 200}}

    {us, {:ok, uids}} =
      :timer.tc(fn ->
        {:ok, uids} = Worker.insert(reqs, service_id: ConcSvc)
        for i <- 1..8, do: assert_receive({:finished, ^i}, 2_000)
        {:ok, uids}
      end)

    # Serial would take >= 1,600ms; 8 parallel on pool 4 finishes near ~200ms
    assert us < 800_000
    for uid <- uids, do: gone(uid)
  end

  test "supports all outcomes, error hooks, timeouts, and linked child cleanup" do
    start(ConcSvc)
    me = self()

    # :done
    {:ok, [u_done]} =
      Worker.insert(%{service: ConcSvc, payload: {me, :done, :done}}, service_id: ConcSvc)

    assert_receive {:on_done, :done, :ok}, 2_000
    gone(u_done)

    # :snooze
    {:ok, [u_snooze]} =
      Worker.insert(%{service: ConcSvc, payload: {me, :snooze, {:reply, {:snooze, 60}}}},
        service_id: ConcSvc
      )

    assert_receive {:on_done, :snooze, :snooze}, 2_000
    assert %{errors: 0, locked_until: nil, locked_by: nil} = row(u_snooze)

    # :retry_secs with reason
    {:ok, [u_retry]} =
      Worker.insert(
        %{service: ConcSvc, payload: {me, :retry, {:reply, {:retry_secs, 60, "later"}}}},
        service_id: ConcSvc
      )

    assert_receive {:on_done, :retry, :retry}, 2_000
    assert %{errors: 1, last_error: "later", locked_until: nil, locked_by: nil} = row(u_retry)

    # {:jobs, replacement}
    child = %{service: ConcSvc, payload: {me, :child, :done}}

    {:ok, [u_rep]} =
      Worker.insert(%{service: ConcSvc, type: "replace", payload: {me, :parent, child}},
        service_id: ConcSvc
      )

    assert_receive {:on_done, :parent, :reinsert}, 2_000
    assert_receive {:on_done, :child, :ok}, 2_000
    gone(u_rep)

    # :discard via jobs_error_delay/2
    {:ok, [u_disc]} =
      Worker.insert(%{service: ConcSvc, type: "discard_me", payload: {me, :disc, :raise}},
        service_id: ConcSvc
      )

    assert_receive {:on_error, :disc, err, :discard}, 2_000
    assert err =~ "conc boom"
    gone(u_disc)

    # custom retry delay
    {:ok, [u_cust]} =
      Worker.insert(%{service: ConcSvc, type: "custom_delay", payload: {me, :cust, :exit}},
        service_id: ConcSvc
      )

    assert_receive {:on_error, :cust, _err, 42}, 2_000
    assert %{errors: 1, locked_until: nil, locked_by: nil} = row(u_cust)

    # unhandled (:cont), invalid reply, throw, kill
    for {tag, action} <- [
          {:cont, {:cont}},
          {:invalid, {:reply, :wat}},
          {:throw, :throw},
          {:kill, :kill}
        ] do
      {:ok, [uid]} =
        Worker.insert(%{service: ConcSvc, payload: {me, tag, action}}, service_id: ConcSvc)

      assert_receive {:on_error, ^tag, _err, 15}, 2_000
      assert %{errors: 1, locked_until: nil, locked_by: nil} = row(uid)
    end

    # timeout kills hanging job AND its linked child
    {:ok, [u_hang]} =
      Worker.insert(%{service: ConcSvc, type: "hang_linked", payload: {me, :hang}},
        service_id: ConcSvc
      )

    assert_receive {:hang_started, :hang, job_pid, linked_pid}, 2_000
    jref = Process.monitor(job_pid)
    lref = Process.monitor(linked_pid)
    assert_receive {:DOWN, ^jref, :process, ^job_pid, :killed}, 2_500
    assert_receive {:DOWN, ^lref, :process, ^linked_pid, :killed}, 2_500
    failed(u_hang)
    assert row(u_hang).last_error =~ "Timeout after 1000 ms"
  end

  test "fencing ignores late completion when lease was modified or row deleted" do
    start(ConcSvc)
    me = self()

    {:ok, [uid]} =
      Worker.insert(%{service: ConcSvc, payload: {me, :fenced, {:sleep_reply, 200, :done}}},
        service_id: ConcSvc
      )

    assert_receive {:started, :fenced, _pid}, 2_000
    # Steal/clear the lease while the handler is running
    ConcRepo.query!(
      "UPDATE pending_jobs SET locked_until = NULL, locked_by = NULL, fire = $1 WHERE uid = $2",
      [~U[2099-01-01 00:00:00Z], uid]
    )

    refute_receive {:on_done, :fenced, :ok}, 500
    # Row must still exist untouched
    assert %{errors: 0, locked_until: nil, locked_by: nil} = row(uid)
  end

  test "graceful shutdown finishes in-flight concurrent jobs and claims no others" do
    start(ConcGracefulSvc)
    me = self()
    reqs = for _ <- 1..8, do: %{service: ConcGracefulSvc, payload: {me, 250}}
    {:ok, uids} = Worker.insert(reqs, service_id: ConcGracefulSvc)

    started =
      for _ <- 1..4 do
        assert_receive {:g_started, uid}, 2_000
        uid
      end

    :ok = stop_supervised!(ConcGracefulSvc)

    for uid <- started do
      assert_received {:g_finished, ^uid}
      assert row(uid) == nil
    end

    for uid <- uids -- started do
      assert %{errors: 0, locked_until: nil} = row(uid)
    end
  end

  test "brutal shutdown kills multiple in-flight jobs and their linked children via persistent watcher" do
    start(ConcShortShutdownSvc)
    me = self()

    reqs = for i <- 1..3, do: %{service: ConcShortShutdownSvc, payload: {me, i}}
    {:ok, _uids} = Worker.insert(reqs, service_id: ConcShortShutdownSvc)

    pairs =
      for i <- 1..3 do
        assert_receive {:s_started, ^i, job_pid, linked_pid}, 2_000
        {Process.monitor(job_pid), job_pid, Process.monitor(linked_pid), linked_pid}
      end

    :ok = stop_supervised!(ConcShortShutdownSvc)

    for {jref, job_pid, lref, linked_pid} <- pairs do
      assert_receive {:DOWN, ^jref, :process, ^job_pid, :killed}, 1_500
      assert_receive {:DOWN, ^lref, :process, ^linked_pid, :killed}, 1_500
    end
  end

  test "rate limiting enforces per-type limits and releases over-claimed leases without head-of-line blocking" do
    start(ConcRateSvc)
    me = self()

    limited = for i <- 1..6, do: %{service: ConcRateSvc, type: "limited", payload: {me, {:l, i}}}
    free = for i <- 1..4, do: %{service: ConcRateSvc, type: "free", payload: {me, {:f, i}}}
    {:ok, _} = Worker.insert(limited ++ free, service_id: ConcRateSvc)

    for _ <- 1..3, do: assert_receive({:rate_ran, "limited", _}, 2_000)
    for i <- 1..4, do: assert_receive({:rate_ran, "free", {:f, ^i}}, 2_000)

    Process.sleep(400)
    refute_received {:rate_ran, "limited", _}

    assert %{rows: [[3, 0]]} =
             ConcRepo.query!(
               "SELECT count(*), count(locked_until) FROM pending_jobs WHERE type = 'limited'"
             )
  end

  test "same-node stale leases are released immediately when master starts" do
    future = DateTime.utc_now() |> DateTime.add(300, :second) |> DateTime.truncate(:second)
    past = DateTime.utc_now() |> DateTime.add(-5, :second) |> DateTime.truncate(:second)
    payload = :erlang.term_to_binary({self(), :recovered, :done})

    ConcRepo.query!(
      "INSERT INTO pending_jobs (uid, service, partition, labels, fire, errors, payload, locked_until, locked_by) " <>
        "VALUES ('stale-1', 'MallaJobs.Test.ConcSvc', 0, '{}', $1, 0, $2, $3, $4)",
      [past, payload, future, Worker.lease_base() <> "#an_earlier_worker"]
    )

    start(ConcSvc)
    assert_receive {:on_done, :recovered, :ok}, 3_000
    gone("stale-1")
  end

  defp insert_leased(uid, svc, payload, locked_until, locked_by) do
    past = DateTime.utc_now() |> DateTime.add(-5, :second) |> DateTime.truncate(:second)

    ConcRepo.query!(
      "INSERT INTO pending_jobs (uid, service, partition, labels, fire, errors, payload, locked_until, locked_by) " <>
        "VALUES ($1, $2, 0, '{}', $3, 0, $4, $5, $6)",
      [
        uid,
        Malla.get_service_name(svc),
        past,
        :erlang.term_to_binary(payload),
        locked_until,
        locked_by
      ]
    )
  end

  defp secs_from_now(secs),
    do: DateTime.utc_now() |> DateTime.add(secs, :second) |> DateTime.truncate(:second)

  test "slow hooks run in parallel and no job runs twice" do
    start(ConcSlowHookSvc)
    me = self()
    done = for _ <- 1..16, do: %{service: ConcSlowHookSvc, payload: {me, :done}}
    bad = for _ <- 1..8, do: %{service: ConcSlowHookSvc, payload: {me, :raise}}

    {us, uids} =
      :timer.tc(fn ->
        {:ok, uids} = Worker.insert(done, service_id: ConcSlowHookSvc)
        for uid <- uids, do: assert_receive({:hook_done, ^uid, :ok}, 5_000)
        uids
      end)

    # one after the other they take 3.2 s; two rounds of 8 take 0.4 s
    assert us < 1_500_000
    for uid <- uids, do: gone(uid)

    {us, bad_uids} =
      :timer.tc(fn ->
        {:ok, uids} = Worker.insert(bad, service_id: ConcSlowHookSvc)
        for uid <- uids, do: failed(uid)
        uids
      end)

    # `jobs_error_delay/2` too: 1.6 s in a row, 0.2 s together
    assert us < 1_000_000
    for uid <- bad_uids, do: assert(%{errors: 1, locked_until: nil} = row(uid))

    for uid <- uids ++ bad_uids do
      assert_received {:ran, ^uid}
      refute_received {:ran, ^uid}
    end
  end

  test "many outcomes are written with a few statements" do
    start(ConcSvc)
    me = self()
    parent = self()
    handler = "conc-writes-#{System.unique_integer([:positive])}"

    :telemetry.attach(
      handler,
      [:malla_jobs, :test, :conc_repo, :query],
      fn _, _, %{query: query}, _ ->
        if query =~ "DELETE FROM pending_jobs p", do: send(parent, :delete_statement)
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    # the first job ends before the others
    reqs =
      for i <- 1..8,
          do: %{type: "db_io", service: ConcSvc, payload: {me, i, if(i == 1, do: 500, else: 800)}}

    {:ok, [first | _] = uids} = Worker.insert(reqs, service_id: ConcSvc)
    for i <- 1..8, do: assert_receive({:started, ^i, _pid}, 3_000)

    # its row is locked, so its outcome is still being written when the others end
    ConcRepo.transaction(fn ->
      ConcRepo.query!("SELECT 1 FROM pending_jobs WHERE uid = $1 FOR UPDATE", [first])
      for i <- 1..8, do: assert_receive({:finished, ^i}, 3_000)
      Process.sleep(200)
      refute_received {:on_done, _, _}
    end)

    for i <- 1..8, do: assert_receive({:on_done, ^i, :ok}, 3_000)
    for uid <- uids, do: gone(uid)

    # one for the first, and one for all the others
    assert count_messages(:delete_statement, 0) == 2
  end

  defp count_messages(msg, n) do
    receive do
      ^msg -> count_messages(msg, n + 1)
    after
      100 -> n
    end
  end

  test "an outcome that the database rejects does not stop the others" do
    start(ConcSvc)
    me = self()

    # PostgreSQL has no text with a NUL character
    replies = [
      {:bad, {:retry_secs, 60, <<0>>}},
      {:good1, {:retry_secs, 60, "one"}},
      {:good2, {:retry_secs, 60, "two"}}
    ]

    reqs =
      for {tag, reply} <- replies,
          do: %{service: ConcSvc, payload: {me, tag, {:sleep_reply, 100, reply}}}

    {:ok, [bad, good1, good2]} = Worker.insert(reqs, service_id: ConcSvc)
    assert_receive {:on_done, :good1, :retry}, 3_000
    assert_receive {:on_done, :good2, :retry}, 3_000
    assert %{errors: 1, last_error: "one"} = row(good1)
    assert %{errors: 1, last_error: "two"} = row(good2)
    assert %{errors: 0} = row(bad)
    refute_received {:on_done, :bad, _}
    ConcRepo.query!("DELETE FROM pending_jobs WHERE uid = $1", [bad])
  end

  test "a job due again at once waits for the next tick" do
    start(ConcSvc)

    {:ok, [_]} =
      Worker.insert(
        %{service: ConcSvc, payload: {self(), :again, {:reply, {:retry_secs, 0, "again"}}}},
        service_id: ConcSvc
      )

    Process.sleep(2_500)
    ConcRepo.query!("DELETE FROM pending_jobs")
    assert count_messages_like(0) in 2..5
  end

  defp count_messages_like(n) do
    receive do
      {:started, :again, _} -> count_messages_like(n + 1)
    after
      100 -> n
    end
  end

  test "a lease that is taken again while its job runs goes on with the same run" do
    start(ConcSvc)

    {:ok, [uid]} =
      Worker.insert(
        %{service: ConcSvc, payload: {self(), :renewed, {:sleep_reply, 900, :done}}},
        service_id: ConcSvc
      )

    assert_receive {:started, :renewed, _pid}, 2_000
    # as if it had expired: the next claim takes the row again
    ConcRepo.query!("UPDATE pending_jobs SET locked_until = NULL WHERE uid = $1", [uid])
    send(Worker.get_master(ConcSvc, 0), :wake)
    assert_receive {:on_done, :renewed, :ok}, 3_000
    gone(uid)
    refute_received {:started, :renewed, _}
  end

  test "concurrency 1 leaves alone the jobs that another node has leased" do
    insert_leased("taken", ConcSerialSvc, self(), secs_from_now(300), "other@host")
    insert_leased("expired", ConcSerialSvc, self(), secs_from_now(-1), "other@host")
    start(ConcSerialSvc)

    assert_receive {:serial_ran, "expired"}, 3_000

    # by the direct path of a wake, and by the one of the tick
    {:ok, [uid]} =
      Worker.insert(%{service: ConcSerialSvc, payload: self()}, service_id: ConcSerialSvc)

    assert_receive {:serial_ran, ^uid}, 2_000
    refute_receive {:serial_ran, "taken"}, 1_500
    assert %{errors: 0, locked_by: "other@host"} = row("taken")
  end

  test "PendingJobs01 can run on a table that already has its columns, and be undone" do
    alias MallaJobs.Migrations.PendingJobs01

    columns = fn ->
      ConcRepo.query!(
        "SELECT count(*) FROM pg_attribute WHERE attrelid = to_regclass('pending_jobs') " <>
          "AND attname IN ('locked_until', 'locked_by') AND NOT attisdropped"
      ).rows
    end

    version = 99_990_101_000_000
    assert columns.() == [[2]]
    assert :ok = Ecto.Migrator.up(ConcRepo, version, PendingJobs01, log: false)
    assert columns.() == [[2]]
    assert :ok = Ecto.Migrator.down(ConcRepo, version, PendingJobs01, log: false)
    assert columns.() == [[0]]
    assert :ok = Ecto.Migrator.up(ConcRepo, version, PendingJobs01, log: false)
    assert columns.() == [[2]]
    ConcRepo.query!("DELETE FROM schema_migrations WHERE version = $1", [version])
  end
end
