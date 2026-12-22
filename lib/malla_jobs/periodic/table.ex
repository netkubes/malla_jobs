defmodule MallaJobs.Periodic.Table do
  @moduledoc false
  # Owns the ETS table of `MallaJobs.Periodic` and does nothing else, so a crash of
  # `MallaJobs.Periodic.Server`, which does the writes, does not lose the entries.
  use GenServer

  @table :malla_jobs_periodic

  def start_link(_opts \\ []), do: start_or_adopt(__MODULE__)

  # Both processes may be running already, started by a caller before the `:malla_jobs`
  # application (see `ensure_running/1`): the supervisor then takes them over.
  @doc false
  def start_or_adopt(mod) do
    case GenServer.start_link(mod, :ok, name: mod) do
      {:error, {:already_started, pid}} ->
        Process.link(pid)
        {:ok, pid}

      other ->
        other
    end
  end

  # Unlinked, so the process does not depend on whoever called first.
  @doc false
  def ensure_running(mod) do
    if Process.whereis(mod) == nil do
      case GenServer.start(mod, :ok, name: mod) do
        {:ok, _pid} -> :ok
        {:error, {:already_started, _pid}} -> :ok
      end
    end

    :ok
  end

  @impl true
  def init(:ok) do
    :ets.new(@table, [
      :named_table,
      :public,
      :set,
      read_concurrency: true,
      write_concurrency: true
    ])

    {:ok, @table}
  end
end
