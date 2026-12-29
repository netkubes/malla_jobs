defmodule MallaJobs.Migrations.PendingJobs00 do
  @moduledoc """
  Initial Ecto migration creating the `pending_jobs` table and indices.

  Run via `MallaJobs.migrate/2`, or call `change/0` from a migration of your own
  (see the [Quick Start](guides/01-quick-start.md#2-database-migration)).
  """

  use Ecto.Migration

  @table :pending_jobs

  @doc "Returns the numeric migration version (`2023031301`)."
  @spec version() :: pos_integer()
  def version(), do: 20_230_313_01

  @doc "Creates the table and its indices."
  def change do
    create table(@table, primary_key: false) do
      add(:uid, :string, primary_key: true)
      add(:service, :string, null: false)
      add(:type, :string)
      add(:partition, :integer, null: false, default: 0)
      add(:labels, :map, null: false, default: %{})
      add(:fire, :utc_datetime, null: false)
      add(:errors, :integer, null: false, default: 0)
      add(:last_error, :text)
      add(:payload, :binary, null: false)
    end

    create(index(@table, [:service, :partition, :fire, :uid]))
    create(index(@table, [:labels], using: "GIN"))
  end
end
