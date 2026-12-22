defmodule Bench.Repo do
  @moduledoc false
  use Ecto.Repo, otp_app: :malla_jobs_bench, adapter: Ecto.Adapters.Postgres
end

defmodule Bench.MonitorRepo do
  @moduledoc false
  use Ecto.Repo, otp_app: :malla_jobs_bench, adapter: Ecto.Adapters.Postgres
end

defmodule Bench.ObanMigration do
  @moduledoc false
  use Ecto.Migration

  def up, do: Oban.Migration.up()
  def down, do: Oban.Migration.down()
end

defmodule Bench.JsonSerializer do
  @moduledoc false
  @behaviour MallaJobs.Serializer

  @impl true
  def encode(term), do: Jason.encode!(term)

  @impl true
  def decode(bin), do: Jason.decode!(bin)
end
