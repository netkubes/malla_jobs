defmodule MallaJobs.PeriodicTest do
  use ExUnit.Case, async: false

  alias MallaJobs.Periodic

  test "a registered task is listed with its runs; a dead owner is pruned" do
    owner =
      spawn(fn ->
        Periodic.register(:periodic_test_task, service: MallaJobs, title: "Test", every_ms: 1_000)
        Periodic.run(:periodic_test_task, fn -> {:ok, 3} end)
        receive do: (:stop -> :ok)
      end)

    Process.sleep(50)
    assert [task] = Enum.filter(Periodic.list(), &(&1.id == :periodic_test_task))
    assert task.title == "Test" and task.every_ms == 1_000 and task.enabled
    assert task.last_ok == true and task.last_result == "{:ok, 3}"
    assert is_integer(task.last_ms)
    assert %DateTime{} = task.last_run_at

    Periodic.ran(:periodic_test_task, {:error, :down})
    assert [%{last_ok: false}] = Enum.filter(Periodic.list(), &(&1.id == :periodic_test_task))

    ref = Process.monitor(owner)
    send(owner, :stop)
    assert_receive {:DOWN, ^ref, :process, ^owner, :normal}, 1_000
    refute Enum.any?(Periodic.list(), &(&1.id == :periodic_test_task))
    assert :ets.lookup(:malla_jobs_periodic, :periodic_test_task) == []
  end

  test "register/1 uses defaults, update/2 and ran/3 manage next_run_at, and unregister/1 removes it" do
    next = DateTime.utc_now() |> DateTime.add(60, :second)
    on_exit(fn -> Periodic.unregister(:periodic_test_defaults) end)

    assert :ok = Periodic.register(:periodic_test_defaults)
    assert [task] = Enum.filter(Periodic.list(), &(&1.id == :periodic_test_defaults))
    assert task.title == "periodic_test_defaults"
    assert task.enabled == true
    assert task.next_run_at == nil

    assert :ok = Periodic.update(:periodic_test_defaults, enabled: false, next_run_at: next)

    assert [%{enabled: false, next_run_at: ^next}] =
             Enum.filter(Periodic.list(), &(&1.id == :periodic_test_defaults))

    # Passing next_run_at: nil explicitly clears it
    assert :ok = Periodic.ran(:periodic_test_defaults, :ok, next_run_at: nil)

    assert [%{last_ok: true, next_run_at: nil}] =
             Enum.filter(Periodic.list(), &(&1.id == :periodic_test_defaults))

    assert :ok = Periodic.unregister(:periodic_test_defaults)
    refute Enum.any?(Periodic.list(), &(&1.id == :periodic_test_defaults))
  end

  test "run reports exceptions, exits, and throws as errors and re-raises them" do
    on_exit(fn ->
      Periodic.unregister(:periodic_test_raise)
      Periodic.unregister(:periodic_test_exit)
      Periodic.unregister(:periodic_test_throw)
    end)

    Periodic.register(:periodic_test_raise, title: "Raise")

    assert_raise RuntimeError, fn ->
      Periodic.run(:periodic_test_raise, fn -> raise "boom" end)
    end

    assert [%{last_ok: false, last_result: result}] =
             Enum.filter(Periodic.list(), &(&1.id == :periodic_test_raise))

    assert result =~ "boom"

    Periodic.register(:periodic_test_exit)

    assert catch_exit(Periodic.run(:periodic_test_exit, fn -> exit(:boom_exit) end)) == :boom_exit

    assert [%{last_ok: false, last_result: exit_res}] =
             Enum.filter(Periodic.list(), &(&1.id == :periodic_test_exit))

    assert exit_res =~ "boom_exit"

    Periodic.register(:periodic_test_throw)

    assert catch_throw(Periodic.run(:periodic_test_throw, fn -> throw(:boom_throw) end)) ==
             :boom_throw

    assert [%{last_ok: false, last_result: throw_res}] =
             Enum.filter(Periodic.list(), &(&1.id == :periodic_test_throw))

    assert throw_res =~ "boom_throw"
  end

  test "reports about unknown tasks are ignored" do
    assert :ok = Periodic.ran(:periodic_test_unknown, :ok)
    assert :ok = Periodic.update(:periodic_test_unknown, enabled: false)
  end

  test "concurrent ran/3 and update/2 serialize cleanly under supervised Periodic.Server" do
    assert Process.whereis(MallaJobs.Periodic.Server) |> is_pid()
    id = :periodic_test_concurrent
    on_exit(fn -> Periodic.unregister(id) end)

    assert :ok = Periodic.register(id, title: "Concurrent", enabled: true)
    next = ~U[2026-12-31 23:59:59Z]

    tasks =
      for i <- 1..20 do
        Task.async(fn ->
          if rem(i, 2) == 0 do
            Periodic.update(id, enabled: false, next_run_at: next)
          else
            Periodic.ran(id, {:ok, i}, ms: i)
          end
        end)
      end

    Enum.each(tasks, &Task.await/1)

    assert [task] = Enum.filter(Periodic.list(), &(&1.id == id))
    assert task.enabled == false
    assert task.next_run_at == next
    assert task.last_ok == true
  end

  test "tasks registered before the application starts do not stop it from starting" do
    on_exit(fn ->
      Application.ensure_all_started(:malla_jobs)
      Periodic.unregister(:periodic_test_early)
    end)

    ExUnit.CaptureLog.capture_log(fn -> :ok = Application.stop(:malla_jobs) end)
    assert Process.whereis(MallaJobs.Periodic.Server) == nil

    assert :ok = Periodic.register(:periodic_test_early)
    early = Process.whereis(MallaJobs.Periodic.Server)

    assert :ok = Application.start(:malla_jobs)
    assert Enum.any?(Periodic.list(), &(&1.id == :periodic_test_early))

    # the early processes are now children of the supervisor
    children = Supervisor.which_children(MallaJobs.Supervisor)
    assert {_, ^early, _, _} = List.keyfind(children, MallaJobs.Periodic.Server, 0)
    assert length(children) == 2
  end

  test "a crash of the server keeps the registered tasks" do
    on_exit(fn -> Periodic.unregister(:periodic_test_crash) end)
    assert :ok = Periodic.register(:periodic_test_crash)

    pid = Process.whereis(MallaJobs.Periodic.Server)
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}, 1_000

    assert Enum.any?(Periodic.list(), &(&1.id == :periodic_test_crash))
    assert :ok = Periodic.ran(:periodic_test_crash, :ok)
    assert [%{last_ok: true}] = Enum.filter(Periodic.list(), &(&1.id == :periodic_test_crash))
  end
end
