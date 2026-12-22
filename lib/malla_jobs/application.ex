defmodule MallaJobs.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    children = [MallaJobs.Periodic.Table, MallaJobs.Periodic.Server]
    Supervisor.start_link(children, strategy: :one_for_one, name: MallaJobs.Supervisor)
  end
end
