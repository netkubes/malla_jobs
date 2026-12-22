# Tests tagged :db need a Postgres they can create tables in:
#
#   MALLA_JOBS_TEST_DB_URL=ecto://postgres@127.0.0.1:5432/malla_jobs_test mix test
#
# Its `pending_jobs` table is dropped and rebuilt with `MallaJobs.migrate/2`,
# so point it at a throwaway database, never at a shared one.
if base = System.get_env("NK_TEST_PG_URL") do
  unless System.get_env("MALLA_JOBS_TEST_DB_URL"),
    do:
      System.put_env(
        "MALLA_JOBS_TEST_DB_URL",
        String.trim_trailing(base, "/") <> "/malla_jobs_test"
      )
end

exclude = if System.get_env("MALLA_JOBS_TEST_DB_URL"), do: [], else: [:db]

defmodule MallaJobs.Test.Handler do
  @moduledoc false
  # `jobs_process/1` of the tests: the payload `{test_pid, tag, action}` says
  # what to do; it first tells the test it started.

  def jobs_process(%MallaJobs.Job{payload: {to, tag, action}} = job) do
    send(to, {:job, tag, self(), job})
    act(action, to, tag)
  end

  def jobs_process(%MallaJobs.Job{payload: %{"to" => pid_str, "tag" => tag}} = job) do
    to = :erlang.list_to_pid(String.to_charlist(pid_str))
    send(to, {:json_job, tag, job})
    :done
  end

  defp act(:done, _to, _tag), do: :done
  defp act({:reply, reply}, _to, _tag), do: reply
  defp act(:raise, _to, _tag), do: raise("boom")
  defp act(:exit, _to, _tag), do: exit(:boom)
  defp act(:throw, _to, _tag), do: throw(:boom)
  defp act(:kill, _to, _tag), do: Process.exit(self(), :kill)

  defp act({:sleep, ms}, _to, _tag) do
    Process.sleep(ms)
    :done
  end

  # never answers; a process linked to it reports itself
  defp act(:hang_linked, to, tag) do
    linked = spawn_link(fn -> Process.sleep(:infinity) end)
    send(to, {:linked, tag, linked})
    Process.sleep(:infinity)
  end

  def jobs_error_delay(%{type: "discard_me"}, _error), do: :discard
  def jobs_error_delay(%{type: "custom_delay"}, _error), do: {:retry, 42}
  def jobs_error_delay(%{type: "delay_raises"}, _error), do: raise("delay failed")
  def jobs_error_delay(%{type: "delay_exits"}, _error), do: exit(:delay_exit)
  def jobs_error_delay(_job, _error), do: :default

  def jobs_on_error(%{type: "on_error_exits"}, _error, _delay), do: exit(:alert_down)

  def jobs_on_error(%{payload: {to, tag, _action}} = job, error, delay) when is_pid(to) do
    send(to, {:on_error, tag, job, error, delay})
    :ok
  end

  def jobs_on_error(_job, _error, _delay), do: :ok
end

ExUnit.start(exclude: exclude)
