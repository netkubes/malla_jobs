# Production Tuning & Testing

## Payload Serialization & Security

By default, `MallaJobs` stores payloads in PostgreSQL `bytea` using `:erlang.term_to_binary/1` and decodes them with `:erlang.binary_to_term/2` and the `[:safe]` option.

### Atoms in Payloads (`:safe_decode`)

With `safe_decode: true`, the default, a corrupt or untrusted payload cannot create atoms in the BEAM atom table, which is never garbage collected, nor references to unknown external functions.

> #### Atoms must exist on the node that runs the job {: .warning}
>
> Every atom in a payload (map keys, module names, struct names) must be known to the node that runs the job. This includes the case of a node that restarts and finds jobs inserted earlier. Atoms that appear in the code of a release are known, because releases load all their modules at start. Atoms that came from another node, or that were created at run time, may not be.

A job with an unknown atom is not lost: it fails with `Cannot decode the payload` in `last_error` and is retried with the normal backoff.

Set `safe_decode: false` for services that relay terms built by other releases, if only trusted code writes to the table.

### Custom Serializers (`MallaJobs.Serializer`)

For strict schema boundaries, rolling upgrades across incompatible structs, or cross-language inspection of `pending_jobs` rows, implement `MallaJobs.Serializer` and configure `:serializer`:

```elixir
defmodule MyApp.JsonJobSerializer do
  @behaviour MallaJobs.Serializer

  @impl true
  def encode(term), do: Jason.encode!(term)

  @impl true
  def decode(bin), do: Jason.decode!(bin)
end
```

```elixir
malla_jobs: [
  repo: MyApp.Repo,
  serializer: MyApp.JsonJobSerializer
]
```

## Rolling Upgrades & Graceful Shutdown

Each `MallaJobs.Worker` executes jobs synchronously inside a monitored process while holding a PostgreSQL row lock. During node shutdown or service stop:

- `MallaJobs` defaults each worker's supervisor `:shutdown` timeout to `max(timeout, timeouts...) + 2 * hook_timeout + 5_000` ms (overridable via `shutdown:`). This lets in-flight jobs finish and commit cleanly instead of being forcefully aborted at the default 5-second OTP limit.
- A worker that is asked to stop finishes the job it is running and starts no other. The jobs left in the queue stay in the table for another node, or for the next start.
- The supervisor stops the partitions one after another, so in the worst case a node takes the sum of the jobs its partitions are running. Allow for it in the grace period of your orchestrator.
- If a worker process is killed anyway (for instance by `:brutal_kill` or supervisor timeout expiry), the bidirectional watcher of the job process immediately kills the running job process and all linked child processes while PostgreSQL rolls back the uncommitted transaction. Another node can then safely re-acquire the row without duplicate concurrent execution.

## Changing the Number of Partitions

Raising `:partitions` is safe. After lowering it, the jobs already stored in the removed partitions have no worker, and they do not run. The master of partition 0 looks for them when it starts and every 5 minutes, and logs a warning with their number. Once every node runs the new configuration, move them:

```sql
UPDATE pending_jobs SET partition = partition % 2 -- the new number of partitions
WHERE service = 'MyApp.EmailService' AND partition >= 2;
```

## Database Connection Pools & Indexing

- **Pool sizing**: Each active partition holds at most one checkout connection while running a job, plus occasional short queries (`metric_held`, `insert`, `get_pending_stats`). A handler that uses the same repo needs a second connection, as it runs in another process. Give the pool at least `2 * partitions + 1` connections, adding up the partitions of every service that shares the repo. With `partitions` connections or fewer, the handlers wait for each other until they time out, and `MallaJobs` logs a warning when the service starts.
- **Transaction timeout**: `MallaJobs.Worker` automatically sets `timeout: max_job_timeout + hook_timeout + 15_000` on the job's `Repo.transaction/2` call so long-running job types (configured via `timeouts:`) do not hit Ecto's default 15-second transaction timeout.
- **Idle transactions**: the transaction of a job is idle while the job runs. If the `idle_in_transaction_session_timeout` of the database is shorter than that, `MallaJobs` extends it for those transactions only. It does not change the `transaction_timeout` of PostgreSQL 17, which must be longer than your slowest job.
- **Index coverage**: `MallaJobs.Migrations.PendingJobs00` creates:
  - A composite B-tree index on `(:service, :partition, :fire, :uid)` covering both worker polling (`ORDER BY fire, uid`) and service-scoped stats.
  - A GIN index on `:labels` for ad-hoc operational queries filtering by label keys.

## Testing

### Unit Tests (No Database)

Pure logic tests (`MallaJobs.Job`, rate limiting, `MallaJobs.Periodic`, `MallaJobs.Telemetry`, the isolation of the job process, and plugin validation) run without PostgreSQL:

```bash
mix test
```

### Integration Tests Against PostgreSQL (`:db`)

Tests tagged `:db` drop and recreate `pending_jobs` using `MallaJobs.migrate/2`. Point `MALLA_JOBS_TEST_DB_URL` at a throwaway database:

```bash
MALLA_JOBS_TEST_DB_URL=ecto://postgres@127.0.0.1:5432/malla_jobs_test mix test
```

### Testing Your Own Job Handlers

In application tests:

- To test handler logic synchronously without waiting for worker polling, construct `%MallaJobs.Job{}` structs directly (or via `MallaJobs.Job.make_jobs/2`) and invoke `MyService.jobs_process(job)`.
- To test transactional outbox insertion (`MallaJobs.Worker.insert_direct!/2`) inside an `Ecto.Adapters.SQL.Sandbox` checkout, start the service with the test repo or assert directly against `"pending_jobs"` rows in the sandboxed transaction.
