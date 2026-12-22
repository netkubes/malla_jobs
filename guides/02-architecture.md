# Architecture & Execution Guarantees

`MallaJobs` coordinates background work across an Erlang cluster using PostgreSQL for durable persistence and `:global` for per-partition single-master scheduling.

## Partitioned Workers and Master Election

Configuring `partitions: N` starts `N` `MallaJobs.Worker` `GenServer` processes (`0..(N - 1)`) on every node that runs the service.

- Each worker periodically checks `:global.whereis_name({MallaJobs.Worker, srv_id, partition})`.
- If no master exists, the worker attempts `:global.register_name/3` to become the partition master and monitors any competing winner immediately if registration loses.
- On startup, workers wait 1 second before attempting initial master election to avoid unnecessary thrashing during rolling restarts.
- If a network split heals and `:global` resolves a conflict by unregistering one master (`{:global_name_conflict, _}`), that worker immediately steps down (`is_master: false`) and monitors the surviving master.

Only the master worker for a partition polls and executes jobs for `(service, partition)`. Non-master workers sit idle until they detect the master process exited (`{:DOWN, ...}`) or `:global` clears.

## Execution Flow

```mermaid
sequenceDiagram
  participant Caller
  participant PG as PostgreSQL (pending_jobs)
  participant Master as Worker Master (:global)
  participant Proc as Isolated Job Process

  Caller->>PG: insert / insert_direct!
  opt Immediate insert
    Caller->>Master: send(:wake)
  end
  Master->>PG: SELECT uid, type WHERE service & partition & fire <= now LIMIT 100
  loop Each due job (rate limit permitting)
    Master->>PG: BEGIN TRANSACTION
    Master->>PG: SELECT ... WHERE uid = $1 AND fire <= now FOR UPDATE SKIP LOCKED
    Master->>Proc: run the job (spawn_monitor + watcher + timeout)
    Proc-->>Master: {:ok, reply} | {:exception, reason}
    Master->>PG: DELETE / UPDATE fire & errors / INSERT replacement jobs
    Master->>PG: COMMIT
    Master->>Master: Emit [:malla_jobs, :done] & [:malla_jobs, :run]
    opt {:jobs, new} or error hook
      Master-->>Caller: wake target masters / jobs_on_error/3
    end
  end
```

## Row Locking and At-Least-Once Delivery

Each job runs inside its own PostgreSQL transaction:

1. The master locks the row with `FOR UPDATE SKIP LOCKED` and re-verifies `fire <= now` (protecting against concurrent manual updates or clock/partition races).
2. If the row is missing, locked by another connection, or pushed into the future, it is skipped without spending a rate-limiter token.
3. Otherwise, the worker runs `c:MallaJobs.jobs_process/1` in a separate monitored process while the transaction holds the row lock.
4. Once `c:MallaJobs.jobs_process/1` returns (or fails/times out), the worker deletes, reschedules, or replaces the row and commits the transaction.
5. Telemetry (`[:malla_jobs, :done]`, `[:malla_jobs, :run]`), cross-partition `:wake` notifications, and `c:MallaJobs.jobs_on_error/3` callbacks execute **only after the transaction commits**, so alerts and woken workers always observe committed state and cannot accidentally roll back DB retries.

> #### At-Least-Once Semantics {: .warning}
>
> External side effects performed by `c:MallaJobs.jobs_process/1` (HTTP requests, emails, RPC calls, writes on other databases) are **not** rolled back if the locking transaction subsequently fails (for example due to a connection drop on commit). Design every job handler to be idempotent.

## Ordering and `fire_time` Precision

- `pending_jobs.fire` is stored as PostgreSQL `utc_datetime` (1-second precision) and truncated to `:second` on insert, snooze, and retry (avoiding PostgreSQL rounding `.5s` timestamps forward by 1 second).
- Workers fetch due jobs ordered by `[asc: e.fire, asc: e.uid]`, matching the composite index `[:service, :partition, :fire, :uid]`.
- When you insert a list of jobs with `jobs_insert/2` or `MallaJobs.Job.make_jobs/2` (with or without a shared `:fire_time`), generated UIDs encode `microsecond * 1_000_000 + offset + position`, so jobs sharing a second execute in the exact order of the input list.
- To enforce strict sequential execution across related jobs, assign them the same `:partition` (`0..(partitions - 1)`).
