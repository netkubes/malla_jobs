# Quick Start

`MallaJobs` is a `Malla.Plugin` that turns any `Malla.Service` backed by a PostgreSQL `Ecto.Repo` into a durable, partitioned, cluster-coordinated job queue.

## 1. Installation

Add `:malla_jobs` to your dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:malla_jobs, "~> 0.1.0"}
  ]
end
```

Ensure `MyApp.Repo` uses `Ecto.Adapters.Postgres` and is started in your supervision tree before any service using `MallaJobs`.

## 2. Database Migration

`MallaJobs` stores jobs in the `pending_jobs` table created by `MallaJobs.Migrations.PendingJobs00`.

You can run the migration programmatically during application startup or release tasks via `MallaJobs.migrate/2`:

```elixir
MallaJobs.migrate(MyApp.Repo)
```

Alternatively, delegate to `MallaJobs.Migrations.PendingJobs00` inside your own timestamped Ecto migration so `mix ecto.migrate` manages it alongside your application schema:

```elixir
defmodule MyApp.Repo.Migrations.CreatePendingJobs do
  use Ecto.Migration

  def up do
    MallaJobs.Migrations.PendingJobs00.change()
  end

  def down do
    drop table(:pending_jobs)
  end
end
```

If you need `MallaJobs`'s own `schema_migrations` tracking instead, use `MallaJobs.migrations/0` and `MallaJobs.migrate/2`.

## 3. Defining a Service

Mount `MallaJobs` in a `Malla.Service` module and implement `c:MallaJobs.jobs_process/1`:

```elixir
defmodule MyApp.EmailService do
  require Logger

  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: MyApp.Repo,
      partitions: 4,
      timeout: 30_000,
      timeouts: %{"digest" => 120_000},
      rates: %{"transactional" => {20, :second}}
    ]

  def send_welcome(user_id) do
    jobs_insert(%{
      service: __MODULE__,
      type: "welcome_email",
      payload: %{user_id: user_id},
      labels: %{"user_id" => user_id}
    })
  end

  @impl MallaJobs
  defcb jobs_process(%MallaJobs.Job{type: "welcome_email", payload: %{user_id: id}}) do
    case MyApp.Mailer.deliver_welcome(id) do
      :ok -> :done
      {:error, :rate_limited} -> {:snooze, 30}
      {:error, reason} -> {:retry_secs, 60, reason}
    end
  end

  @impl MallaJobs
  defcb jobs_on_error(job, error, next_delay) do
    Logger.error("Job #{job.uid} (#{job.type}) failed (#{inspect(next_delay)}): #{error}")
    :ok
  end
end
```

## 4. Inserting Jobs: Immediate vs. Transactional Outbox

### Standalone Insert (`jobs_insert/2` / `MallaJobs.Worker.insert/2`)

Calling `jobs_insert/2` inside a service callback (or `MallaJobs.Worker.insert/2` from any process with `service_id: MyService`):

1. Validates job requests using `MallaJobs.Job.make_jobs/2`.
2. Inserts all rows with `repo.insert_all/3`, all or none. Lists of more than 5,000 jobs take several statements in one transaction.
3. Emits `[:malla_jobs, :insert]` (`op: :insert`) telemetry.
4. Sends `:wake` to the `:global` master worker for each affected partition so due jobs run immediately without waiting for the 1-second poll tick.

If no `:partition` is specified, one random partition per target service is assigned to the whole batch, so the jobs of each service in the batch stay ordered by `fire_time` and `uid`.

### Transactional Outbox (`MallaJobs.Worker.insert_direct!/2`)

When a job must only exist if a domain database write succeeds (such as emitting an invoice or sending a webhook after creating an order), insert the job inside the same `Repo.transaction/1` using `MallaJobs.Worker.insert_direct!/2`:

```elixir
MyApp.Repo.transaction(fn ->
  order = MyApp.Repo.insert!(order_changeset)

  {:ok, [_uid]} =
    MallaJobs.Worker.insert_direct!(
      %{service: MyApp.OrderJobs, type: "confirm_order", payload: order.id},
      service_id: MyApp.OrderJobs
    )

  order
end)
```

`MallaJobs.Worker.insert_direct!/2` does not send `:wake` (the transaction has not committed yet), so the partition master picks up the row on its next 1-second tick once the transaction commits. If the transaction rolls back, no row is left in `pending_jobs`.

## 5. Multi-Service Shared Table

Multiple `Malla.Service` modules can share the same `pending_jobs` table and `Ecto.Repo`. Every worker scopes its queries with `WHERE service = ...`, so services never steal each other's jobs. Set `service:` to the target service module in every `t:MallaJobs.Job.job_req/0`.

When a job targets a service that also runs on the inserting node, `MallaJobs` uses the target's partition count and serializer, and wakes the target's masters. If the target runs only on other nodes of the cluster, `MallaJobs` asks one of them for its partition count, but encodes with the serializer of the inserting service, so both must share the same `:serializer` configuration. If the target runs nowhere in the cluster at that moment, the partition count of the inserting service is used too.
