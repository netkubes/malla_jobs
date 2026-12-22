defmodule MallaJobs.SafeCallTest do
  use ExUnit.Case, async: true

  alias MallaJobs.{Job, Worker}
  alias MallaJobs.Test.Handler

  defp job(action, tag \\ make_ref()), do: %Job{uid: "u", payload: {self(), tag, action}}

  # nothing of the call is left in the caller's mailbox
  defp assert_clean_mailbox() do
    refute_received {:safe_call, _, _}
    refute_received {:DOWN, _, :process, _, _}
  end

  test "the reply, whatever it is" do
    assert Worker.safe_call(Handler, job(:done)) == {:ok, :done}
    assert Worker.safe_call(Handler, job({:reply, :whatever})) == {:ok, :whatever}
    assert Worker.safe_call(Handler, job({:reply, {:retry_secs, 5}})) == {:ok, {:retry_secs, 5}}
    assert_clean_mailbox()
  end

  test "a raise, an exit and a throw are exceptions" do
    assert {:exception, text} = Worker.safe_call(Handler, job(:raise))
    assert text =~ "RuntimeError"
    assert text =~ "boom"

    assert {:exception, text} = Worker.safe_call(Handler, job(:exit))
    assert text =~ "exit"

    assert {:exception, text} = Worker.safe_call(Handler, job(:throw))
    assert text =~ "throw"
    assert_clean_mailbox()
  end

  test "a process that dies without answering is reported at once" do
    {us, res} = :timer.tc(fn -> Worker.safe_call(Handler, job(:kill), 5_000) end)
    assert {:exception, "jobs_process died: :killed"} = res
    assert us < 1_000_000
    assert_clean_mailbox()
  end

  test "on timeout the job and the processes linked to it are killed" do
    tag = make_ref()
    {us, res} = :timer.tc(fn -> Worker.safe_call(Handler, job(:hang_linked, tag), 200) end)
    assert res == {:exception, "Timeout after 200 ms"}
    assert us >= 200_000 and us < 2_000_000

    assert_received {:job, ^tag, pid, _}
    assert_received {:linked, ^tag, linked}
    refute Process.alive?(pid)

    ref = Process.monitor(linked)
    assert_receive {:DOWN, ^ref, :process, ^linked, _}, 1_000
    assert_clean_mailbox()
  end

  test "killing the caller kills the running job and its linked processes" do
    test_pid = self()
    tag = make_ref()

    caller =
      spawn(fn ->
        Worker.safe_call(Handler, %Job{uid: "u", payload: {test_pid, tag, :hang_linked}}, 10_000)
      end)

    assert_receive {:job, ^tag, job_pid, _}, 1_000
    assert_receive {:linked, ^tag, linked}, 1_000

    job_ref = Process.monitor(job_pid)
    linked_ref = Process.monitor(linked)

    Process.exit(caller, :kill)

    assert_receive {:DOWN, ^job_ref, :process, ^job_pid, :killed}, 1_000
    assert_receive {:DOWN, ^linked_ref, :process, ^linked, :killed}, 1_000
  end

  test "a slow job within its timeout answers" do
    assert Worker.safe_call(Handler, job({:sleep, 100}), 1_000) == {:ok, :done}
    assert_clean_mailbox()
  end

  test "error_delay doubles from 15 s up to one hour" do
    assert Worker.error_delay(nil) == 15
    assert Worker.error_delay(0) == 15
    assert Worker.error_delay(1) == 30
    assert Worker.error_delay(2) == 60
    assert Worker.error_delay(7) == 1_920
    assert Worker.error_delay(8) == 3_600
    assert Worker.error_delay(1_000) == 3_600
    assert Worker.error_delay(-3) == 15
  end
end
