defmodule MallaJobs.Migrations.PendingJobs01 do
  @moduledoc """
  Adds `locked_until` and `locked_by` columns to `pending_jobs` for decoupled
  lease claims when `:concurrency` is greater than `1`.

  Optional if all services use the default `concurrency: 1` (in-transaction
  `FOR UPDATE SKIP LOCKED` mode). Applied automatically by `MallaJobs.migrate/2`.
  In a migration of your own, call `up/0` and `down/0`. A table that already has the
  columns is left as it is.
  """

  use Ecto.Migration

  @table :pending_jobs

  @doc "Returns the numeric migration version (`2026122901`)."
  @spec version() :: pos_integer()
  def version(), do: 20_261_229_01

  @doc "Adds the columns, unless the table has them."
  def up do
    alter table(@table) do
      add_if_not_exists(:locked_until, :utc_datetime)
      add_if_not_exists(:locked_by, :string)
    end
  end

  @doc "Removes the columns. No service may be running with `:concurrency` above `1`."
  def down do
    alter table(@table) do
      remove_if_exists(:locked_until)
      remove_if_exists(:locked_by)
    end
  end

  # for the migrations that call `change/0` on each of `MallaJobs.migrations/0`
  @doc false
  def change, do: up()
end
