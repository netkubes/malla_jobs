defmodule MallaJobs.Periodic.Server do
  @moduledoc false
  use GenServer

  @table :malla_jobs_periodic

  alias MallaJobs.Periodic.Table

  def start_link(_opts \\ []), do: Table.start_or_adopt(__MODULE__)

  @spec ensure_started() :: :ets.table()
  def ensure_started do
    :ok = Table.ensure_running(Table)
    :ok = Table.ensure_running(__MODULE__)
    @table
  end

  @impl true
  def init(:ok), do: {:ok, @table}

  @impl true
  def handle_call({:register, id, pid, opts}, _from, table) do
    task = %{
      id: id,
      service: opts[:service],
      title: opts[:title] || to_string(id),
      every_ms: opts[:every_ms],
      enabled: Keyword.get(opts, :enabled, true),
      pid: pid,
      node: node(),
      registered_at: DateTime.utc_now(),
      last_run_at: nil,
      last_ms: nil,
      last_result: nil,
      last_ok: nil,
      next_run_at: opts[:next_run_at]
    }

    :ets.insert(table, {id, task})
    {:reply, :ok, table}
  end

  def handle_call({:unregister, id}, _from, table) do
    :ets.delete(table, id)
    {:reply, :ok, table}
  end

  def handle_call({:ran, id, result, opts}, _from, table) do
    case :ets.lookup(table, id) do
      [] ->
        :ok

      [{^id, task}] ->
        next_run_at =
          if Keyword.has_key?(opts, :next_run_at),
            do: opts[:next_run_at],
            else: task.next_run_at

        :ets.insert(
          table,
          {id,
           %{
             task
             | last_run_at: DateTime.utc_now(),
               last_ms: opts[:ms],
               last_result:
                 result |> inspect(limit: 20, printable_limit: 200) |> String.slice(0, 300),
               last_ok: ok?(result),
               next_run_at: next_run_at
           }}
        )
    end

    {:reply, :ok, table}
  end

  def handle_call({:update, id, opts}, _from, table) do
    case :ets.lookup(table, id) do
      [] ->
        :ok

      [{^id, task}] ->
        :ets.insert(
          table,
          {id, Map.merge(task, Map.new(Keyword.take(opts, [:enabled, :next_run_at])))}
        )
    end

    {:reply, :ok, table}
  end

  defp ok?(:ok), do: true
  defp ok?({:ok, _}), do: true
  defp ok?({:error, _}), do: false
  defp ok?(:error), do: false
  defp ok?(_other), do: true
end
