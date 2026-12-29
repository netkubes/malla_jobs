defmodule MallaJobs.PluginTest do
  use ExUnit.Case, async: true

  defmodule ValidSerializer do
    @behaviour MallaJobs.Serializer

    @impl true
    def encode(term), do: Jason.encode!(term)

    @impl true
    def decode(bin), do: Jason.decode!(bin)
  end

  defmodule InvalidSerializer do
    def encode(term), do: :erlang.term_to_binary(term)
  end

  defmodule UnitStackPlugin do
    use Malla.Plugin, plugin_deps: [MallaJobs]

    defcb jobs_insert(jobs, opts) do
      if to = Process.get(:unit_plugin_trace), do: send(to, {:unit_jobs_insert, jobs, opts})
      :cont
    end

    defcb jobs_insert_direct!(jobs, opts) do
      if to = Process.get(:unit_plugin_trace),
        do: send(to, {:unit_jobs_insert_direct, jobs, opts})

      :cont
    end
  end

  defmodule UnitStackedSvc do
    use Malla.Service,
      plugins: [UnitStackPlugin],
      malla_jobs: [repo: MallaJobs.MissingRepo]
  end

  test "migrations/0 returns the ordered migration modules" do
    assert MallaJobs.migrations() == [
             MallaJobs.Migrations.PendingJobs00,
             MallaJobs.Migrations.PendingJobs01
           ]
  end

  test "plugin_deps: [MallaJobs] pulls MallaJobs into the plugin chain before dependent plugins" do
    chain = UnitStackedSvc.service().plugin_chain
    assert MallaJobs in chain
    assert UnitStackPlugin in chain

    assert Enum.find_index(chain, &(&1 == UnitStackPlugin)) <
             Enum.find_index(chain, &(&1 == MallaJobs))
  end

  test "arity-1 jobs_insert/1 and jobs_insert_direct!/1 route through stacked plugin callbacks" do
    Process.put(:unit_plugin_trace, self())
    on_exit(fn -> Process.delete(:unit_plugin_trace) end)

    req = %{service: UnitStackedSvc, payload: :hello}
    assert {:error, :service_not_available} = UnitStackedSvc.jobs_insert(req)
    assert_received {:unit_jobs_insert, ^req, []}

    assert_raise ArgumentError, ~r/not started/, fn ->
      UnitStackedSvc.jobs_insert_direct!(req)
    end

    assert_received {:unit_jobs_insert_direct, ^req, []}
  end

  test "plugin_config/2 validates defaults, custom options, and rejects invalid configs" do
    assert MallaJobs.plugin_config(Svc, []) == :ok

    assert {:ok, config} = MallaJobs.plugin_config(Svc, malla_jobs: [repo: FakeRepo])
    opts = config[:malla_jobs]
    assert opts[:repo] == FakeRepo
    assert opts[:partitions] == 1
    assert opts[:concurrency] == 1
    assert opts[:timeout] == 15_000
    assert opts[:timeouts] == %{}
    assert opts[:hook_timeout] == 5_000
    assert opts[:rates] == %{}
    assert opts[:safe_decode] == true
    assert opts[:serializer] == nil
    assert opts[:rebalance] == true
    assert opts[:shutdown] == nil

    assert {:ok, custom} =
             MallaJobs.plugin_config(Svc,
               malla_jobs: [
                 repo: FakeRepo,
                 partitions: 4,
                 concurrency: 8,
                 timeout: 30_000,
                 timeouts: %{"slow" => 120_000, nil => 20_000},
                 rates: %{"email" => {10, :second}},
                 safe_decode: false,
                 serializer: ValidSerializer,
                 shutdown: :infinity
               ]
             )

    assert custom[:malla_jobs][:concurrency] == 8
    assert custom[:malla_jobs][:safe_decode] == false
    assert custom[:malla_jobs][:serializer] == ValidSerializer
    assert custom[:malla_jobs][:shutdown] == :infinity

    assert {:error, %NimbleOptions.ValidationError{}} =
             MallaJobs.plugin_config(Svc, malla_jobs: [repo: FakeRepo, concurrency: 0])

    assert {:error, %NimbleOptions.ValidationError{}} =
             MallaJobs.plugin_config(Svc, malla_jobs: [partitions: 2])

    assert {:error, %NimbleOptions.ValidationError{}} =
             MallaJobs.plugin_config(Svc,
               malla_jobs: [repo: FakeRepo, rates: %{"bad" => {0, :second}}]
             )

    assert {:error, %NimbleOptions.ValidationError{}} =
             MallaJobs.plugin_config(Svc,
               malla_jobs: [repo: FakeRepo, serializer: InvalidSerializer]
             )

    assert {:error, :multi_config_not_allowed} =
             MallaJobs.plugin_config(Svc, malla_jobs: [repo: A], malla_jobs: [repo: B])
  end

  test "plugin_updated/3 restarts only when :malla_jobs config changes" do
    old_cfg = [malla_jobs: [repo: FakeRepo, partitions: 1, timeout: 5_000]]
    assert MallaJobs.plugin_updated(Svc, old_cfg, old_cfg) == :ok

    reordered_cfg = [malla_jobs: [timeout: 5_000, partitions: 1, repo: FakeRepo]]
    assert MallaJobs.plugin_updated(Svc, old_cfg, reordered_cfg) == :ok

    new_cfg = [malla_jobs: [repo: FakeRepo, partitions: 2, timeout: 5_000]]
    assert MallaJobs.plugin_updated(Svc, old_cfg, new_cfg) == {:ok, restart: true}
  end

  test "wait_repo/2 returns :repo_not_available immediately when tries is 0" do
    assert MallaJobs.wait_repo(MallaJobs.MissingRepo, 0) == {:error, :repo_not_available}
  end

  defmodule MinimalHooksSvc do
    use Malla.Service,
      plugins: [MallaJobs],
      malla_jobs: [repo: MallaJobs.MissingRepo]

    defcb jobs_process(_job), do: :done
  end

  defmodule CustomHooksSvc do
    use Malla.Service,
      plugins: [MallaJobs],
      malla_jobs: [repo: MallaJobs.MissingRepo]

    defcb jobs_before_insert(jobs, opts), do: {:ok, jobs, opts}
    defcb jobs_on_done(_job, _outcome), do: :ok
    defcb jobs_error_delay(_job, _error), do: :default
    defcb jobs_on_error(_job, _error, _delay), do: :ok
  end

  defmodule CbInPlugin do
    use Malla.Plugin, plugin_deps: [MallaJobs]
    defcb service_cb_in(_fun, _args, _opts), do: :cont
  end

  defmodule CbInSvc do
    use Malla.Service,
      plugins: [CbInPlugin],
      malla_jobs: [repo: MallaJobs.MissingRepo]
  end

  test "detect_hooks/1 accurately detects unoverridden, overridden, and service_cb_in hooks" do
    assert %{
             cb_in: false,
             before_insert: false,
             on_done: false,
             on_error: false,
             error_delay: false
           } = MallaJobs.detect_hooks(MinimalHooksSvc)

    assert %{
             cb_in: false,
             before_insert: true,
             on_done: true,
             on_error: true,
             error_delay: true
           } = MallaJobs.detect_hooks(CustomHooksSvc)

    assert %{
             cb_in: true,
             before_insert: true,
             on_done: true,
             on_error: true,
             error_delay: true
           } = MallaJobs.detect_hooks(CbInSvc)
  end
end
