defmodule MallaJobs.ClusterDbTest do
  # Distributed Erlang cluster tests using isolated :peer nodes connected to a
  # shared PostgreSQL database.
  #
  # The parent ExUnit VM intentionally stays non-distributed so Malla.Node /
  # :global state in other test files is untouched; all cluster assertions run
  # over standard_io peer RPCs and Postgres queries.
  use ExUnit.Case, async: false

  @moduletag :db

  @service_name "MallaJobs.Test.ClusterSvc"
  @failover_service_name "MallaJobs.Test.FailoverSvc"
  @split_service_name "MallaJobs.Test.SplitSvc"
  @balance_service_names [
    "MallaJobs.Test.BalanceSvc",
    "MallaJobs.Test.BalanceLeasesSvc",
    "MallaJobs.Test.SharedSvc"
  ]

  @cluster_source ~S"""
  defmodule MallaJobs.Test.ClusterRepo do
    use Ecto.Repo, otp_app: :malla_jobs, adapter: Ecto.Adapters.Postgres
  end

  defmodule MallaJobs.Test.ClusterCollector do
    use GenServer

    def start_link(notify_to \\ nil) do
      GenServer.start_link(__MODULE__, notify_to, name: __MODULE__)
    end

    def events do
      GenServer.call(__MODULE__, :events)
    end

    def reset(notify_to \\ nil) do
      GenServer.call(__MODULE__, {:reset, notify_to})
    end

    @impl true
    def init(notify_to), do: {:ok, %{notify_to: notify_to, events: []}}

    @impl true
    def handle_call(:events, _from, state) do
      {:reply, Enum.reverse(state.events), state}
    end

    def handle_call({:reset, notify_to}, _from, _state) do
      {:reply, :ok, %{notify_to: notify_to, events: []}}
    end

    @impl true
    def handle_info({:cluster_event, _tag, _uid, _node, _part} = ev, state) do
      if is_pid(state.notify_to), do: send(state.notify_to, ev)
      {:noreply, %{state | events: [ev | state.events]}}
    end

    def handle_info(_msg, state), do: {:noreply, state}
  end

  defmodule MallaJobs.Test.ClusterHelper do
    def record_run(tag, job) do
      MallaJobs.Test.ClusterRepo.query!(
        "INSERT INTO cluster_runs (tag, uid, node, partition) VALUES ($1, $2, $3, $4)",
        [to_string(tag), job.uid, Atom.to_string(node()), job.partition]
      )
    end
  end

  defmodule MallaJobs.Test.ClusterSvc do
    use Malla.Service,
      plugins: [MallaJobs],
      malla_jobs: [
        repo: MallaJobs.Test.ClusterRepo,
        partitions: 4,
        # these tests need to know where the masters are
        rebalance: false,
        timeout: 5_000
      ]

    defcb jobs_process(%MallaJobs.Job{payload: {:record, tag}} = job) do
      MallaJobs.Test.ClusterHelper.record_run(tag, job)
      :done
    end

    defcb jobs_process(
            %MallaJobs.Job{payload: {:block_and_record, collector_node, tag, sleep_ms}} = job
          ) do
      send(
        {MallaJobs.Test.ClusterCollector, collector_node},
        {:cluster_event, {:started, tag}, job.uid, node(), job.partition}
      )

      Process.sleep(sleep_ms)
      MallaJobs.Test.ClusterHelper.record_run(tag, job)
      :done
    end
  end

  defmodule MallaJobs.Test.FailoverSvc do
    use Malla.Service,
      plugins: [MallaJobs],
      malla_jobs: [
        repo: MallaJobs.Test.ClusterRepo,
        partitions: 4,
        # these tests need to know where the masters are
        rebalance: false,
        timeout: 5_000
      ]

    defcb jobs_process(%MallaJobs.Job{payload: {:record, tag}} = job) do
      MallaJobs.Test.ClusterHelper.record_run(tag, job)
      :done
    end

    defcb jobs_process(
            %MallaJobs.Job{payload: {:block_and_record, collector_node, tag, sleep_ms}} = job
          ) do
      send(
        {MallaJobs.Test.ClusterCollector, collector_node},
        {:cluster_event, {:started, tag}, job.uid, node(), job.partition}
      )

      Process.sleep(sleep_ms)
      MallaJobs.Test.ClusterHelper.record_run(tag, job)
      :done
    end
  end

  defmodule MallaJobs.Test.SplitSvc do
    use Malla.Service,
      plugins: [MallaJobs],
      malla_jobs: [
        repo: MallaJobs.Test.ClusterRepo,
        partitions: 4,
        concurrency: 4,
        rebalance: false,
        timeout: 10_000
      ]

    defcb jobs_process(%MallaJobs.Job{payload: {:record_and_sleep, tag, sleep_ms}} = job) do
      MallaJobs.Test.ClusterHelper.record_run(tag, job)
      Process.sleep(sleep_ms)
      :done
    end
  end

  for {name, concurrency} <- [BalanceSvc: 1, BalanceLeasesSvc: 8] do
    defmodule Module.concat(MallaJobs.Test, name) do
      use Malla.Service,
        plugins: [MallaJobs],
        malla_jobs: [
          repo: MallaJobs.Test.ClusterRepo,
          partitions: 4,
          concurrency: concurrency,
          rebalance: 500,
          timeout: 10_000
        ]

      defcb jobs_process(%MallaJobs.Job{payload: {:record_and_sleep, tag, sleep_ms}} = job) do
        MallaJobs.Test.ClusterHelper.record_run(tag, job)
        Process.sleep(sleep_ms)
        :done
      end
    end
  end

  defmodule MallaJobs.Test.SharedSvc do
    use Malla.Service,
      plugins: [MallaJobs],
      malla_jobs: [
        repo: MallaJobs.Test.ClusterRepo,
        partitions: 1,
        concurrency: 4,
        rates: %{"limited" => {5, :second}},
        timeout: 10_000
      ]

    defcb jobs_process(%MallaJobs.Job{payload: {:record_and_sleep, tag, sleep_ms}} = job) do
      MallaJobs.Test.ClusterHelper.record_run(tag, job)
      Process.sleep(sleep_ms)
      :done
    end
  end

  # Runs on one node only, with fewer partitions than ClusterSvc
  defmodule MallaJobs.Test.SmallSvc do
    use Malla.Service,
      plugins: [MallaJobs],
      malla_jobs: [repo: MallaJobs.Test.ClusterRepo, partitions: 1]

    defcb jobs_process(%MallaJobs.Job{payload: {:record, tag}} = job) do
      MallaJobs.Test.ClusterHelper.record_run(tag, job)
      :done
    end
  end

  defmodule MallaJobs.Test.ClusterNode do
    alias MallaJobs.Test.{ClusterCollector, ClusterRepo, ClusterSvc}

    def boot(db_url, start_collector? \\ false, svc \\ ClusterSvc) do
      {:ok, _} = Application.ensure_all_started(:malla_jobs)
      caller = self()
      ref = make_ref()

      spawn(fn ->
        repo_spec = %{
          id: ClusterRepo,
          start: {ClusterRepo, :start_link, [[url: db_url, pool_size: 8, log: false]]}
        }

        {:ok, _repo_sup} = Supervisor.start_link([repo_spec], strategy: :one_for_one)
        ensure_schema!()

        children =
          if start_collector?,
            do: [%{id: ClusterCollector, start: {ClusterCollector, :start_link, []}}],
            else: []

        children = children ++ [svc]
        {:ok, _svc_sup} = Supervisor.start_link(children, strategy: :one_for_one)
        wait_running(svc, 200)
        send(caller, {ref, :ok})
        Process.sleep(:infinity)
      end)

      receive do
        {^ref, :ok} -> :ok
      after
        15_000 -> {:error, :boot_timeout}
      end
    end

    defp wait_running(_svc, 0), do: :ok

    defp wait_running(svc, tries) do
      if svc.get_status() == :running do
        :ok
      else
        Process.sleep(25)
        wait_running(svc, tries - 1)
      end
    end

    defp ensure_schema! do
      ClusterRepo.query!(
        "CREATE TABLE IF NOT EXISTS schema_migrations (version bigint PRIMARY KEY, inserted_at timestamp(0))"
      )

      _ = MallaJobs.migrate(ClusterRepo, log: false)

      ClusterRepo.query!(
        "CREATE TABLE IF NOT EXISTS cluster_runs (id bigserial PRIMARY KEY, tag text NOT NULL, uid text NOT NULL, node text NOT NULL, partition integer NOT NULL, at timestamptz NOT NULL DEFAULT clock_timestamp())"
      )
    end

    def connect_and_sync(other_node) do
      true = :net_kernel.connect_node(other_node)
      :ok = :global.sync()
      :ok
    end

    def slots(svc) do
      [{0, pid}] = MallaJobs.get_worker_pids(svc)
      s = :sys.get_state(pid)
      if s.ready?, do: s.slots
    end

    def concurrency(svc) do
      [{_, pid} | _] = MallaJobs.get_worker_pids(svc)
      :sys.get_state(pid).concurrency
    end

    def masters(svc \\ ClusterSvc) do
      for p <- 0..3, into: %{} do
        {p, MallaJobs.Worker.get_master(svc, p)}
      end
    end

    def worker_states(svc \\ ClusterSvc) do
      for {p, pid} <- MallaJobs.get_worker_pids(svc), into: %{} do
        s = :sys.get_state(pid)
        {p, %{pid: pid, is_master: s.is_master, master_pid: s.master_pid, master_ref: s.master_ref}}
      end
    end

    def insert_jobs(reqs, svc \\ ClusterSvc, opts \\ []) do
      svc.jobs_insert(reqs, opts)
    end

    def start_extra(svc) do
      caller = self()
      ref = make_ref()

      pid =
        spawn(fn ->
          {:ok, sup} = Supervisor.start_link([svc], strategy: :one_for_one)
          wait_running(svc, 200)
          send(caller, {ref, :ok})

          receive do
            :stop -> Supervisor.stop(sup)
          end
        end)

      receive do
        {^ref, :ok} -> {:ok, pid}
      after
        10_000 -> {:error, :timeout}
      end
    end

    def master_node(svc, partition) do
      case MallaJobs.Worker.get_master(svc, partition) do
        nil -> nil
        pid -> node(pid)
      end
    end

    def collector_events do
      ClusterCollector.events()
    end

    def collector_reset do
      ClusterCollector.reset()
    end

    # Owning process must stay alive because MallaJobs.Periodic.list/0 prunes dead pids
    def register_periodic(id) do
      caller = self()
      ref = make_ref()

      pid =
        spawn(fn ->
          :ok =
            MallaJobs.Periodic.register(id,
              service: ClusterSvc,
              title: to_string(id),
              every_ms: 60_000
            )

          send(caller, {ref, :ok})

          receive do
            :stop -> MallaJobs.Periodic.unregister(id)
          end
        end)

      receive do
        {^ref, :ok} -> {:ok, pid}
      after
        5_000 -> {:error, :timeout}
      end
    end

    def stop_periodic_owner(pid) when is_pid(pid) do
      send(pid, :stop)
      :ok
    end

    def periodic_multicall do
      nodes = [node() | Node.list()]

      :erpc.multicall(nodes, MallaJobs.Periodic, :list, [], 5_000)
      |> Enum.flat_map(fn
        {:ok, list} -> list
        _ -> []
      end)
    end
  end
  """

  setup_all do
    url = System.get_env("MALLA_JOBS_TEST_DB_URL", "ecto://postgres@127.0.0.1/none")
    epmd = System.find_executable("epmd") || Path.join([:code.root_dir(), "bin", "epmd"])
    {_, 0} = System.cmd(epmd, ["-daemon"])

    beam_dir =
      Path.join(System.tmp_dir!(), "mj_cluster_beams_#{System.unique_integer([:positive])}")

    File.mkdir_p!(beam_dir)

    modules = Code.compile_string(@cluster_source)

    for {mod, beam} <- modules do
      File.write!(Path.join(beam_dir, "#{mod}.beam"), beam)
    end

    {:ok, _} =
      apply(MallaJobs.Test.ClusterRepo, :start_link, [[url: url, pool_size: 4, log: false]])

    repo_query!(
      "CREATE TABLE IF NOT EXISTS schema_migrations (version bigint PRIMARY KEY, inserted_at timestamp(0))"
    )

    _ = MallaJobs.migrate(MallaJobs.Test.ClusterRepo, log: false)

    repo_query!(
      "CREATE TABLE IF NOT EXISTS cluster_runs (id bigserial PRIMARY KEY, tag text NOT NULL, uid text NOT NULL, node text NOT NULL, partition integer NOT NULL, at timestamptz NOT NULL DEFAULT clock_timestamp())"
    )

    cookie = :"mj_cluster_#{System.unique_integer([:positive])}"

    {:ok, peer_a, node_a} = start_peer("mj_a", cookie, beam_dir)
    :ok = :peer.call(peer_a, MallaJobs.Test.ClusterNode, :boot, [url, false], 15_000)
    wait_until(fn -> all_masters_on?(peer_a, node_a) end, 10_000)

    {:ok, peer_b, node_b} = start_peer("mj_b", cookie, beam_dir)
    :ok = :peer.call(peer_b, MallaJobs.Test.ClusterNode, :connect_and_sync, [node_a], 10_000)
    :ok = :peer.call(peer_a, :global, :sync, [], 10_000)
    :ok = :peer.call(peer_b, MallaJobs.Test.ClusterNode, :boot, [url, true], 15_000)

    # Wait past worker init's 1_000 ms :set_master delay so peer_b attempts and resolves standby
    wait_until(
      fn ->
        states = :peer.call(peer_b, MallaJobs.Test.ClusterNode, :worker_states, [])

        map_size(states) == 4 and
          Enum.all?(0..3, fn p ->
            s = Map.fetch!(states, p)
            s.is_master == false and is_pid(s.master_pid) and is_reference(s.master_ref)
          end)
      end,
      10_000
    )

    on_exit(fn ->
      stop_peer_safe(peer_a)
      stop_peer_safe(peer_b)

      try do
        repo_query!("DELETE FROM pending_jobs WHERE service = ANY($1)", [
          [@service_name, @failover_service_name, @split_service_name | @balance_service_names]
        ])

        repo_query!("DROP TABLE IF EXISTS cluster_runs")
      catch
        _, _ -> :ok
      end

      File.rm_rf(beam_dir)
    end)

    %{
      url: url,
      beam_dir: beam_dir,
      peer_a: peer_a,
      node_a: node_a,
      peer_b: peer_b,
      node_b: node_b
    }
  end

  setup %{peer_b: peer_b} do
    repo_query!("DELETE FROM pending_jobs WHERE service = ANY($1)", [
      [@service_name, @failover_service_name, @split_service_name | @balance_service_names]
    ])

    repo_query!("DELETE FROM cluster_runs")
    :ok = :peer.call(peer_b, MallaJobs.Test.ClusterNode, :collector_reset, [])
    :ok
  end

  defp repo_query!(sql, params \\ []),
    do: apply(MallaJobs.Test.ClusterRepo, :query!, [sql, params])

  defp start_peer(prefix, cookie, beam_dir, extra_args \\ []) do
    name = "#{prefix}_#{System.unique_integer([:positive])}"
    pa_paths = [String.to_charlist(beam_dir) | :code.get_path()]

    args =
      [~c"-sname", String.to_charlist(name), ~c"-setcookie", Atom.to_charlist(cookie)] ++
        Enum.flat_map(pa_paths, fn p ->
          [
            ~c"-pa",
            if(is_binary(p), do: String.to_charlist(p), else: p)
          ]
        end) ++ extra_args

    {:ok, peer, _} = :peer.start(%{connection: :standard_io, args: args})
    node = :peer.call(peer, :erlang, :node, [], 10_000)
    {:ok, peer, node}
  end

  defp stop_peer_safe(peer) do
    if is_pid(peer) and Process.alive?(peer) do
      :peer.stop(peer)
    end
  catch
    _, _ -> :ok
  end

  defp all_masters_on?(peer, expected_node, svc \\ MallaJobs.Test.ClusterSvc) do
    masters = :peer.call(peer, MallaJobs.Test.ClusterNode, :masters, [svc])

    Enum.all?(0..3, fn p ->
      pid = Map.get(masters, p)
      is_pid(pid) and node(pid) == expected_node
    end)
  end

  defp wait_until(fun, ms \\ 5_000) do
    cond do
      fun.() ->
        :ok

      ms <= 0 ->
        flunk("condition not met in time")

      true ->
        Process.sleep(25)
        wait_until(fun, ms - 25)
    end
  end

  defp cluster_run_rows do
    %{rows: rows} =
      repo_query!("SELECT tag, uid, node, partition FROM cluster_runs ORDER BY id")

    rows
  end

  defp pending_count(service_name) do
    %{rows: [[count]]} =
      repo_query!("SELECT count(*) FROM pending_jobs WHERE service = $1", [service_name])

    count
  end

  test "cluster elects single master per partition and non-masters monitor it", %{
    peer_a: peer_a,
    node_a: node_a,
    peer_b: peer_b,
    node_b: node_b
  } do
    masters_a = :peer.call(peer_a, MallaJobs.Test.ClusterNode, :masters, [])
    masters_b = :peer.call(peer_b, MallaJobs.Test.ClusterNode, :masters, [])
    assert masters_a == masters_b

    states_a = :peer.call(peer_a, MallaJobs.Test.ClusterNode, :worker_states, [])
    states_b = :peer.call(peer_b, MallaJobs.Test.ClusterNode, :worker_states, [])

    for p <- 0..3 do
      master_pid = Map.fetch!(masters_a, p)
      assert node(master_pid) == node_a
      assert states_a[p].is_master == true
      assert states_a[p].pid == master_pid
      assert states_b[p].is_master == false
      assert states_b[p].master_pid == master_pid
      assert node(states_b[p].master_pid) == node_a
      assert is_reference(states_b[p].master_ref)
    end

    assert node_a != node_b
  end

  test "inserting on a non-master node wakes the remote partition master immediately", %{
    peer_b: peer_b,
    node_a: node_a
  } do
    node_a_str = Atom.to_string(node_a)

    # 5 sequential round-trips from peer_b targeting partition 0 on peer_a:
    # without cross-node :wake, 5 serial 1s poll ticks would take ~5s.
    {us, _} =
      :timer.tc(fn ->
        for i <- 1..5 do
          tag = "remote-wake-#{i}"

          {:ok, [uid]} =
            :peer.call(peer_b, MallaJobs.Test.ClusterNode, :insert_jobs, [
              %{service: MallaJobs.Test.ClusterSvc, partition: 0, payload: {:record, tag}}
            ])

          wait_until(fn ->
            Enum.any?(cluster_run_rows(), fn [t, u, _n, _p] -> t == tag and u == uid end)
          end)
        end
      end)

    rows = cluster_run_rows()
    assert length(rows) == 5
    assert Enum.all?(rows, fn [_t, _u, n, p] -> n == node_a_str and p == 0 end)
    assert us < 2_000_000
  end

  test "jobs for a service on another node only go to the partitions it has", %{
    peer_a: peer_a,
    node_a: node_a,
    peer_b: peer_b
  } do
    small = MallaJobs.Test.SmallSvc
    helper = MallaJobs.Test.ClusterNode
    {:ok, owner} = :peer.call(peer_a, helper, :start_extra, [small], 15_000)

    on_exit(fn ->
      if Process.alive?(peer_a), do: :peer.call(peer_a, helper, :stop_periodic_owner, [owner])
      repo_query!("DELETE FROM pending_jobs WHERE service = $1", ["MallaJobs.Test.SmallSvc"])
    end)

    wait_until(fn -> :peer.call(peer_b, helper, :master_node, [small, 0]) == node_a end, 10_000)

    # ClusterSvc, which inserts, has 4 partitions; each call would choose one of them
    for n <- 1..20 do
      req = %{service: small, payload: {:record, "small-#{n}"}}
      assert {:ok, [_]} = :peer.call(peer_b, helper, :insert_jobs, [req])
    end

    req = %{service: small, partition: 3, payload: {:record, "small-bad"}}

    assert {:error, {:invalid_partition, 3}} =
             :peer.call(peer_b, helper, :insert_jobs, [req])

    wait_until(fn -> length(cluster_run_rows()) == 20 end)
    assert pending_count("MallaJobs.Test.SmallSvc") == 0
  end

  test "MallaJobs.Periodic tasks aggregate across connected nodes", %{
    peer_a: peer_a,
    node_a: node_a,
    peer_b: peer_b,
    node_b: node_b
  } do
    {:ok, owner_a} =
      :peer.call(peer_a, MallaJobs.Test.ClusterNode, :register_periodic, [:cluster_task_a])

    {:ok, owner_b} =
      :peer.call(peer_b, MallaJobs.Test.ClusterNode, :register_periodic, [:cluster_task_b])

    on_exit(fn ->
      if Process.alive?(peer_a),
        do: :peer.call(peer_a, MallaJobs.Test.ClusterNode, :stop_periodic_owner, [owner_a])

      if Process.alive?(peer_b),
        do: :peer.call(peer_b, MallaJobs.Test.ClusterNode, :stop_periodic_owner, [owner_b])
    end)

    tasks = :peer.call(peer_b, MallaJobs.Test.ClusterNode, :periodic_multicall, [])
    by_id = Map.new(tasks, &{&1.id, &1})

    assert by_id[:cluster_task_a].node == node_a
    assert by_id[:cluster_task_b].node == node_b
  end

  test "master crash triggers immediate failover, replays in-flight job once, and new joiner stands by",
       %{url: url, beam_dir: beam_dir} do
    # Use a dedicated cookie + FailoverSvc so killing nodes never affects shared peers
    fail_cookie = :"mj_failover_#{System.unique_integer([:positive])}"
    svc = MallaJobs.Test.FailoverSvc

    {:ok, fail_a, node_a} = start_peer("mj_fa", fail_cookie, beam_dir)
    on_exit(fn -> stop_peer_safe(fail_a) end)
    :ok = :peer.call(fail_a, MallaJobs.Test.ClusterNode, :boot, [url, false, svc], 15_000)
    wait_until(fn -> all_masters_on?(fail_a, node_a, svc) end, 10_000)

    {:ok, fail_b, node_b} = start_peer("mj_fb", fail_cookie, beam_dir)
    on_exit(fn -> stop_peer_safe(fail_b) end)
    :ok = :peer.call(fail_b, MallaJobs.Test.ClusterNode, :connect_and_sync, [node_a], 10_000)
    :ok = :peer.call(fail_a, :global, :sync, [], 10_000)
    :ok = :peer.call(fail_b, MallaJobs.Test.ClusterNode, :boot, [url, true, svc], 15_000)

    wait_until(
      fn ->
        states = :peer.call(fail_b, MallaJobs.Test.ClusterNode, :worker_states, [svc])

        map_size(states) == 4 and
          Enum.all?(0..3, fn p ->
            s = Map.fetch!(states, p)
            s.is_master == false and is_pid(s.master_pid) and is_reference(s.master_ref)
          end)
      end,
      10_000
    )

    node_a_str = Atom.to_string(node_a)
    node_b_str = Atom.to_string(node_b)

    # 1. Start a blocking job on partition 0 (mastered by fail_a)
    {:ok, [inflight_uid]} =
      :peer.call(fail_b, MallaJobs.Test.ClusterNode, :insert_jobs, [
        %{
          service: svc,
          partition: 0,
          payload: {:block_and_record, node_b, "inflight", 1_500}
        },
        svc
      ])

    # Confirm fail_a started the job and is currently holding its Postgres row lock
    wait_until(fn ->
      Enum.any?(:peer.call(fail_b, MallaJobs.Test.ClusterNode, :collector_events, []), fn
        {:cluster_event, {:started, "inflight"}, ^inflight_uid, ^node_a, 0} -> true
        _ -> false
      end)
    end)

    # 2. Enqueue 20 more jobs on partition 0 behind the in-flight job
    queued_reqs =
      for i <- 1..20 do
        %{service: svc, partition: 0, payload: {:record, "q-#{i}"}}
      end

    {:ok, queued_uids} =
      :peer.call(fail_b, MallaJobs.Test.ClusterNode, :insert_jobs, [queued_reqs, svc])

    assert length(queued_uids) == 20
    Process.sleep(100)
    assert cluster_run_rows() == []

    # 3. Crash fail_a abruptly mid-transaction
    :peer.stop(fail_a)

    # 4. fail_b's monitors should promote all 4 partitions immediately via :DOWN
    wait_until(fn -> all_masters_on?(fail_b, node_b, svc) end, 3_000)

    # 5. Wait for in-flight recovery + all 20 queued jobs to finish
    wait_until(fn -> pending_count(@failover_service_name) == 0 end, 12_000)

    rows = cluster_run_rows()
    tags = Enum.map(rows, fn [t, _u, _n, _p] -> t end)
    assert length(rows) == 21
    assert MapSet.size(MapSet.new(tags)) == 21
    assert Enum.all?(rows, fn [_t, _u, n, p] -> n == node_b_str and p == 0 end)
    refute Enum.any?(rows, fn [_t, _u, n, _p] -> n == node_a_str end)

    # 6. Bring up a third node fail_c and verify it stands by while fail_b keeps mastery
    {:ok, fail_c, node_c} = start_peer("mj_fc", fail_cookie, beam_dir)
    on_exit(fn -> stop_peer_safe(fail_c) end)

    :ok = :peer.call(fail_c, MallaJobs.Test.ClusterNode, :connect_and_sync, [node_b], 10_000)
    :ok = :peer.call(fail_b, :global, :sync, [], 10_000)
    :ok = :peer.call(fail_c, MallaJobs.Test.ClusterNode, :boot, [url, false, svc], 15_000)

    wait_until(
      fn ->
        states_c = :peer.call(fail_c, MallaJobs.Test.ClusterNode, :worker_states, [svc])
        masters_c = :peer.call(fail_c, MallaJobs.Test.ClusterNode, :masters, [svc])

        map_size(states_c) == 4 and
          Enum.all?(0..3, fn p ->
            states_c[p].is_master == false and node(masters_c[p]) == node_b
          end)
      end,
      5_000
    )

    assert node_c != node_b

    # Enqueue 40 jobs across all 4 partitions from fail_c; only node_b runs them
    repo_query!("DELETE FROM cluster_runs")

    batch =
      for i <- 1..40 do
        %{service: svc, partition: rem(i, 4), payload: {:record, "c-#{i}"}}
      end

    {:ok, _} = :peer.call(fail_c, MallaJobs.Test.ClusterNode, :insert_jobs, [batch, svc])
    wait_until(fn -> pending_count(@failover_service_name) == 0 end, 10_000)

    c_rows = cluster_run_rows()
    assert length(c_rows) == 40
    assert Enum.all?(c_rows, fn [_t, _u, n, _p] -> n == node_b_str end)
  end

  test "with concurrency > 1, a node that only lost the connection keeps its running jobs", %{
    url: url,
    beam_dir: beam_dir
  } do
    cookie = :"mj_split_#{System.unique_integer([:positive])}"
    svc = MallaJobs.Test.SplitSvc

    # once disconnected, they stay so
    args = [~c"-kernel", ~c"dist_auto_connect", ~c"never"]

    {:ok, split_a, node_a} = start_peer("mj_sa", cookie, beam_dir, args)
    on_exit(fn -> stop_peer_safe(split_a) end)
    :ok = :peer.call(split_a, MallaJobs.Test.ClusterNode, :boot, [url, false, svc], 15_000)
    wait_until(fn -> all_masters_on?(split_a, node_a, svc) end, 10_000)

    {:ok, split_b, node_b} = start_peer("mj_sb", cookie, beam_dir, args)
    on_exit(fn -> stop_peer_safe(split_b) end)
    :ok = :peer.call(split_b, MallaJobs.Test.ClusterNode, :connect_and_sync, [node_a], 10_000)
    :ok = :peer.call(split_a, :global, :sync, [], 10_000)
    :ok = :peer.call(split_b, MallaJobs.Test.ClusterNode, :boot, [url, false, svc], 15_000)

    wait_until(
      fn ->
        states = :peer.call(split_b, MallaJobs.Test.ClusterNode, :worker_states, [svc])

        map_size(states) == 4 and
          Enum.all?(states, fn {_p, s} -> not s.is_master and is_reference(s.master_ref) end)
      end,
      10_000
    )

    {:ok, [_uid]} =
      :peer.call(split_a, MallaJobs.Test.ClusterNode, :insert_jobs, [
        %{service: svc, partition: 0, payload: {:record_and_sleep, "split", 5_000}},
        svc
      ])

    wait_until(fn -> length(cluster_run_rows()) == 1 end)

    :peer.call(split_a, :erlang, :disconnect_node, [node_b])
    wait_until(fn -> all_masters_on?(split_b, node_b, svc) end, 3_000)
    # still running on the node that took it, either of them
    assert pending_count(@split_service_name) == 1

    # that node ends the job, and the other one never ran it
    wait_until(fn -> pending_count(@split_service_name) == 0 end, 10_000)
    assert [["split", _uid, ran_on, 0]] = cluster_run_rows()
    assert ran_on in [Atom.to_string(node_a), Atom.to_string(node_b)]
  end

  defp master_counts(peer, svc, nodes) do
    masters = :peer.call(peer, MallaJobs.Test.ClusterNode, :masters, [svc])
    owners = for {_p, pid} <- masters, is_pid(pid), do: node(pid)
    Enum.map(nodes, fn n -> Enum.count(owners, &(&1 == n)) end)
  end

  defp start_member(prefix, cookie, svc, others, %{url: url, beam_dir: beam_dir}) do
    {:ok, peer, node} = start_peer(prefix, cookie, beam_dir)
    on_exit(fn -> stop_peer_safe(peer) end)

    for {other, other_node} <- others do
      :ok = :peer.call(peer, MallaJobs.Test.ClusterNode, :connect_and_sync, [other_node], 10_000)
      :ok = :peer.call(other, :global, :sync, [], 10_000)
    end

    :ok = :peer.call(peer, MallaJobs.Test.ClusterNode, :boot, [url, false, svc], 15_000)
    {peer, node}
  end

  for {svc, name, ms} <- [
        {MallaJobs.Test.BalanceSvc, "one by one", 25},
        {MallaJobs.Test.BalanceLeasesSvc, "with concurrency > 1", 200}
      ] do
    @svc svc
    @ms ms
    test "partitions spread over the nodes with work in progress, #{name}", ctx do
      svc = @svc
      service = inspect(svc)
      cookie = :"mj_balance_#{System.unique_integer([:positive])}"

      {peer_a, node_a} = a = start_member("mj_ba", cookie, svc, [], ctx)
      wait_until(fn -> master_counts(peer_a, svc, [node_a]) == [4] end, 10_000)

      # enough work for the partitions to move with a queue behind
      total = 600
      ms = @ms

      jobs =
        for i <- 1..total do
          %{service: svc, partition: rem(i, 4), payload: {:record_and_sleep, "#{i}", ms}}
        end

      # one insert each, so that the order is known
      for group <- Enum.chunk_every(jobs, 4) do
        {:ok, _} = :peer.call(peer_a, MallaJobs.Test.ClusterNode, :insert_jobs, [group, svc])
      end

      {_peer_b, node_b} = b = start_member("mj_bb", cookie, svc, [a], ctx)
      wait_until(fn -> master_counts(peer_a, svc, [node_a, node_b]) == [2, 2] end, 10_000)
      assert pending_count(service) > 0, "the partitions moved with nothing to do"

      {peer_c, node_c} = start_member("mj_bc", cookie, svc, [a, b], ctx)

      wait_until(
        fn ->
          peer_a |> master_counts(svc, [node_a, node_b, node_c]) |> Enum.sort() == [1, 1, 2]
        end,
        10_000
      )

      wait_until(fn -> pending_count(service) == 0 end, 20_000)
      rows = cluster_run_rows()

      # all of them, once
      assert length(rows) == total
      assert rows |> Enum.uniq_by(fn [tag | _] -> tag end) |> length() == total
      assert rows |> Enum.map(fn [_, _, n, _] -> n end) |> Enum.uniq() |> length() >= 2

      if :peer.call(peer_a, MallaJobs.Test.ClusterNode, :concurrency, [svc]) == 1 do
        for {_p, rows} <- Enum.group_by(rows, fn [_, _, _, p] -> p end) do
          order = Enum.map(rows, fn [tag | _] -> String.to_integer(tag) end)
          assert order == Enum.sort(order)
        end
      end

      # a node that leaves gives its partitions back, and they spread again
      :peer.stop(peer_c)

      wait_until(fn -> master_counts(peer_a, svc, [node_a, node_b]) == [2, 2] end, 10_000)
    end
  end

  test "with concurrency > 1 the nodes share a partition, its concurrency, and its rates", ctx do
    svc = MallaJobs.Test.SharedSvc
    service = inspect(svc)
    cookie = :"mj_shared_#{System.unique_integer([:positive])}"
    slots = fn peer -> :peer.call(peer, MallaJobs.Test.ClusterNode, :slots, [svc]) end

    {peer_a, node_a} = a = start_member("mj_ha", cookie, svc, [], ctx)
    wait_until(fn -> slots.(peer_a) == 4 end)
    {peer_b, node_b} = start_member("mj_hb", cookie, svc, [a], ctx)
    wait_until(fn -> slots.(peer_a) == 2 and slots.(peer_b) == 2 end)

    insert = fn peer, jobs ->
      jobs = for job <- jobs, do: Map.merge(%{service: svc, partition: 0}, job)
      {:ok, _} = :peer.call(peer, MallaJobs.Test.ClusterNode, :insert_jobs, [jobs, svc])
    end

    # 1. one insert, more jobs than any of them can take
    insert.(peer_a, for(i <- 1..60, do: %{payload: {:record_and_sleep, "#{i}", 150}}))
    wait_until(fn -> pending_count(service) == 0 end, 20_000)

    rows = shared_rows()
    assert length(rows) == 60
    assert rows |> Enum.uniq_by(fn [tag | _] -> tag end) |> length() == 60
    by_node = Enum.frequencies_by(rows, fn [_, node, _] -> node end)
    assert Map.get(by_node, to_string(node_a), 0) >= 20
    assert Map.get(by_node, to_string(node_b), 0) >= 20

    # never more than 4 at a time: a job lasts 150 ms from the time it is recorded
    times = Enum.map(rows, fn [_, _, at] -> at end)
    assert most_within(times, 145) <= 4

    # 2. the rate is for both
    repo_query!("DELETE FROM cluster_runs")

    for {peer, name} <- [{peer_a, "a"}, {peer_b, "b"}] do
      insert.(
        peer,
        for(
          i <- 1..10,
          do: %{type: "limited", payload: {:record_and_sleep, "#{name}#{i}", 0}}
        )
      )
    end

    wait_until(fn -> pending_count(service) == 0 end, 20_000)
    times = Enum.map(shared_rows(), fn [_, _, at] -> at end)
    assert length(times) == 20
    # a full bucket, and what it gets in a second
    assert most_within(times, 950) <= 10

    # 3. alone again, it takes the part of the other
    :peer.stop(peer_b)
    wait_until(fn -> slots.(peer_a) == 4 end, 3_000)
    repo_query!("DELETE FROM cluster_runs")
    insert.(peer_a, for(i <- 1..8, do: %{payload: {:record_and_sleep, "z#{i}", 50}}))
    wait_until(fn -> pending_count(service) == 0 end)
    assert length(shared_rows()) == 8
  end

  defp shared_rows() do
    %{rows: rows} =
      repo_query!(
        "SELECT tag, node, (extract(epoch from at) * 1000)::bigint FROM cluster_runs ORDER BY at"
      )

    rows
  end

  defp most_within(times, ms) do
    times
    |> Enum.map(fn t -> Enum.count(times, &(&1 >= t and &1 < t + ms)) end)
    |> Enum.max()
  end
end
