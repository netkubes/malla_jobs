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

During node shutdown or service stop:

- `MallaJobs` defaults each worker's supervisor `:shutdown` timeout to `max(timeout, timeouts...) + 2 * hook_timeout + 5_000` ms (overridable via `shutdown:`). This lets in-flight jobs finish and commit cleanly instead of being forcefully aborted at the default 5-second OTP limit.
- A worker that is asked to stop finishes the jobs it is running and starts no other. The jobs left in the queue stay in the table for another node, or for the next start. With `concurrency` above `1`, the other nodes go on with them meanwhile.
- The supervisor stops the partitions one after another, so in the worst case a node takes the sum of the jobs its partitions are running. Allow for it in the grace period of your orchestrator.
- If a worker process is killed anyway (for instance by `:brutal_kill` or supervisor timeout expiry), the bidirectional watcher of the job process immediately kills the running job process and all linked child processes. PostgreSQL rolls back the uncommitted transaction, or the leases are released, and another node can run the job without duplicate concurrent execution.

## Upgrading from 0.1

Nodes with 0.1.0 and 0.2.0 can run side by side during a rolling deploy, as long as `:concurrency` stays at `1`. The options of 0.1.0 have not changed.

1. **Table**: `MallaJobs.Migrations.PendingJobs01` adds two columns that are empty by default, which PostgreSQL does without rewriting the table. It is only needed for `concurrency` above `1`, but apply it anyway: nodes with 0.1.0 work with it. If you use `MallaJobs.migrate/2`, run it again. If you called `MallaJobs.Migrations.PendingJobs00` from a migration of your own, leave it as it is and add another:

   ```elixir
   defmodule MyApp.Repo.Migrations.AddLeasesToPendingJobs do
     use Ecto.Migration

     def up, do: MallaJobs.Migrations.PendingJobs01.up()
     def down, do: MallaJobs.Migrations.PendingJobs01.down()
   end
   ```

2. **Partitions move between nodes**: in 0.1.0 the first node to start kept all of them. Now they spread over the nodes that run 0.2.0. Those of a node with 0.1.0 stay on it until it stops. If a handler counts on running on the same node every time, set `rebalance: false`.
3. **`:concurrency` above `1`**: raise it in a later deploy, when no node runs 0.1.0. The order inside a partition is then lost, and a job whose node is lost waits for its lease to expire before it runs again.

## Unreachable Nodes

When a node dies, its connections close and another node takes its partitions at once. When a node only becomes unreachable (a network failure, a frozen host), nobody is told, and what it had waits until Erlang and PostgreSQL give up on it. With `concurrency: 1` that is every partition it was the master of. Above `1` only the jobs that it was running wait, until their leases expire, as the other nodes go on with the rest. In a cluster that needs a quick recovery, adjust both:

- **Erlang**: `net_ticktime` (`-kernel net_ticktime 60` by default) is how long it takes to consider a silent node down. With `concurrency: 1`, its partitions do not run until then. Above `1`, its part of `:concurrency` and `:rates` is not used until then. Low values may take a busy node for a dead one. All the nodes must have the same value.
- **PostgreSQL**: with `concurrency: 1`, the job that was running holds its row until the server closes the connection of the lost node, which can take hours with the default TCP settings of most systems. Set `tcp_keepalives_idle`, `tcp_keepalives_interval` and `tcp_keepalives_count` (for example `5`, `5` and `2`) in the server. Above `1`, the leases expire on their own.

The jobs that were running on the lost node run again on another one, and the first run may also have ended: handlers must be idempotent.

## Changing the Number of Partitions

Raising `:partitions` is safe. After lowering it, the jobs already stored in the removed partitions have no worker, and they do not run. The master of partition 0 looks for them when it starts and every 5 minutes, and logs a warning with their number. Once every node runs the new configuration, move them:

```sql
UPDATE pending_jobs SET partition = partition % 2 -- the new number of partitions
WHERE service = 'MyApp.EmailService' AND partition >= 2;
```

## Database Connection Pools & Indexing

- **Pool sizing (`concurrency: 1`, default)**: Each active partition holds one checkout connection while running a job, plus occasional short queries (`metric_held`, `insert`, `get_pending_stats`). A handler that uses the same repo needs a second connection, as it runs in another process. Give the pool at least `2 * partitions + 1` connections, adding up the partitions of every service that shares the repo. With `partitions` connections or fewer, the handlers wait for each other until they time out, and `MallaJobs` logs a warning when the service starts.
- **Pool sizing (`concurrency > 1`, decoupled leases)**: Jobs are claimed in a single short `UPDATE ... RETURNING` statement and **hold 0 DB connections while running**. A small pool (for example `pool_size: 10`) can comfortably serve `concurrency: 32` or higher for I/O-bound workloads. Requires `MallaJobs.Migrations.PendingJobs01` (applied by `MallaJobs.migrate/2`).
- **Changing `:concurrency` in a rolling deploy**: apply `MallaJobs.Migrations.PendingJobs01` first. From then on, nodes with `concurrency: 1` and nodes with more respect each other's running jobs. Nodes with `malla_jobs` 0.1.0 do not (see [Upgrading from 0.1](#upgrading-from-0-1)).
- **Transaction timeout (`concurrency: 1`)**: `MallaJobs.Worker` automatically sets `timeout: max_job_timeout + hook_timeout + 15_000` on the job's `Repo.transaction/2` call so long-running job types (configured via `timeouts:`) do not hit Ecto's default 15-second transaction timeout.
- **Idle transactions (`concurrency: 1`)**: the transaction of a job is idle while the job runs. If the `idle_in_transaction_session_timeout` of the database is shorter than that, `MallaJobs` extends it for those transactions only. It does not change the `transaction_timeout` of PostgreSQL 17, which must be longer than your slowest job.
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
