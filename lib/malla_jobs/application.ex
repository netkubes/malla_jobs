defmodule MallaJobs.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    pg = %{id: :pg, start: {:pg, :start_link, [MallaJobs.Workers]}}
    children = [pg, MallaJobs.Periodic.Table, MallaJobs.Periodic.Server]
    Supervisor.start_link(children, strategy: :one_for_one, name: MallaJobs.Supervisor)
  end
end
