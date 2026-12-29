# Architecture & Execution Guarantees

`MallaJobs` coordinates background work across an Erlang cluster using PostgreSQL for durable persistence and `:global` to elect one master per partition.

## Partitioned Workers and Master Election

Configuring `partitions: N` starts `N` `MallaJobs.Worker` `GenServer` processes (`0..(N - 1)`) on every node that runs the service.

- Each worker periodically checks `:global.whereis_name({MallaJobs.Worker, srv_id, partition})`.
- If no master exists, the worker attempts `:global.register_name/3` to become the partition master and monitors any competing winner immediately if registration loses.
- On startup, workers wait 1 second before attempting initial master election to avoid unnecessary thrashing during rolling restarts.
- If a network split heals and `:global` resolves a conflict by unregistering one master (`{:global_name_conflict, _}`), that worker immediately steps down (`is_master: false`) and monitors the surviving master.

With `concurrency: 1`, only the master worker of a partition polls and executes its jobs. The others sit idle until they detect that the master process exited (`{:DOWN, ...}`) or `:global` clears. Above `1`, all of them run jobs (see [Sharing a Partition](#sharing-a-partition)), and the master only does what must be done once: metrics, warnings, and releasing the leases of workers that end.

### Balance Between Nodes

The first node to start becomes the master of every partition, and a failover leaves them wherever they land. With `rebalance: true` (the default) the masters then spread by themselves:

- The workers of each partition join a `:pg` group, so every master knows which nodes can serve it. Each master compares the partitions of its node with its share, and only those above the share move. When the partitions do not divide evenly, the rest go by the names of the service and the node, so that services with a single partition do not all end up on the same node.
- Nothing moves until the nodes have been the same for 10 seconds (`rebalance: ms` for another time), so a rolling restart does not move partitions at every step. A failover does not wait: another node takes the partitions at once, and they spread later.
- A partition is never without a master: its `:global` name goes from one worker to the other, together with the state of its `:rates`. A `:wake` that reaches the old master is forwarded.
- A partition moves between two jobs, so the order is kept.
- Nothing moves while the nodes disagree on the number of partitions. Nodes with version 0.1.0, or with `rebalance: false`, neither give nor get partitions.

With `rebalance: false`, a partition stays on its node until its master ends.

## Execution Flow

With `concurrency: 1`, the default:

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
    Master->>Proc: run the job (own process + watcher + timeout)
    Proc-->>Master: {:ok, reply} | {:exception, reason}
    Master->>PG: DELETE / UPDATE fire & errors / INSERT replacement jobs
    Master->>PG: COMMIT
    Master->>Master: Emit [:malla_jobs, :done] & [:malla_jobs, :run]
    opt {:jobs, new} or error hook
      Master-->>Caller: wake target masters / jobs_on_error/3
    end
  end
```

## Execution Modes: `concurrency: 1` vs `concurrency: N`

### Default (`concurrency: 1`): In-Transaction Row Lock (Strict FIFO)

Each job runs inside its own PostgreSQL transaction:

1. On `:wake` with no rate limits configured, the master locks the next due row directly with `SELECT ... ORDER BY fire, uid LIMIT 1 FOR UPDATE SKIP LOCKED` (2 roundtrips before the handler). On idle 1-second ticks or when rate limits are active, it fetches up to 100 `(uid, type)` pairs first and then locks each eligible row individually with `FOR UPDATE SKIP LOCKED` and `fire <= now`.
2. If the row is missing, locked by another connection, or pushed into the future, it is skipped without spending a rate-limiter token.
3. Otherwise, the worker runs `c:MallaJobs.jobs_process/1` in a separate monitored process while the transaction holds the row lock (using a persistent watcher process per worker to kill the job and its linked children on worker exit or timeout).
4. Once `c:MallaJobs.jobs_process/1` returns (or fails/times out), the worker deletes, reschedules, or replaces the row and commits the transaction.
5. Telemetry (`[:malla_jobs, :done]`, `[:malla_jobs, :run]`), cross-partition `:wake` notifications, and `c:MallaJobs.jobs_on_error/3` callbacks execute **only after the transaction commits**, so alerts and woken workers always observe committed state and cannot accidentally roll back DB retries.

### High-Concurrency I/O Mode (`concurrency: N`, `N > 1`): Decoupled Leases

Requires `MallaJobs.Migrations.PendingJobs01` (applied automatically by `MallaJobs.migrate/2`), which adds nullable `locked_until` and `locked_by` columns to `pending_jobs`.

1. Each worker claims up to its part of `concurrency`, less the jobs it has running, of due rows in **one atomic CTE statement** (`UPDATE ... SET locked_until = ..., locked_by = ... FROM (SELECT ... FOR UPDATE SKIP LOCKED LIMIT $demand) RETURNING *`).
2. The database connection is returned to the pool immediately (**0 connections held** while handlers run).
3. Up to `N` isolated monitored job processes run in parallel per partition in the whole cluster, those of each node watched by the worker's persistent multi-PID watcher so timeouts or worker kills terminate each job and its linked children immediately.
4. When a job finishes, its outcome (`DELETE`, `UPDATE`, or atomic `{:jobs, jobs}` replacement) is **fenced**: it is written only while the row still has the `locked_until` and `locked_by` of the claim. If a lease expired or was reassigned/deleted externally, the stale completion is ignored with a warning.
5. The worker process only hands out work, so nothing slow holds back the partition. One writer process at a time takes all the outcomes that are waiting and writes them together, so a commit serves many jobs. `{:jobs, jobs}` replacements have a transaction each.
6. A job keeps its slot until `c:MallaJobs.jobs_on_done/2` or `c:MallaJobs.jobs_on_error/3` ends. Hooks of different jobs run in parallel.
7. If the database does not take an outcome, it is tried again while the lease lasts.
8. **Failover recovery**: a worker that restarts releases the leases of its node at once, and the master releases those of a worker that ends on another node that is still reachable. When the connection to the node is lost, there is no telling a dead node from an unreachable one whose jobs are still running, so those leases have to expire; the rest of the jobs do not wait. A lease lasts as long as the longest of `:timeout` and `:timeouts`, plus `:hook_timeout` and 15 seconds (about 36 seconds by default).
9. Leases use the clock of each node: keep them synchronized (NTP). A node whose clock is more than 15 seconds ahead of the others may take jobs that are still running.
10. Strict intra-partition FIFO ordering is relaxed when `concurrency > 1` (just like multi-worker queues in other job systems).

#### Sharing a Partition

With no strict order to keep, the workers of a partition on **all the nodes** take jobs from it, and the leases keep them apart. A node that is free takes the next job, and the loss of one does not stop any partition.

- `:concurrency` and `:rates` are still for the whole cluster: each node gets a part of them, and all the parts add up to the configured value. With `concurrency: 32` and three nodes, they run 11, 11 and 10 jobs of each partition. If there are fewer than nodes, some nodes get none for that partition; which ones changes from one partition to another.
- The parts change as nodes come and go. When a node joins, the others may have more jobs running than their new part until some of them end. While the cluster is split, each side takes the whole.
- An insert wakes one of the workers, any of them. If it has no room for all the jobs, it wakes the others. A wake that is lost costs at most the 1-second poll, which every worker does.

> #### At-Least-Once Semantics {: .warning}
>
> External side effects performed by `c:MallaJobs.jobs_process/1` (HTTP requests, emails, RPC calls, writes on other databases) are **not** rolled back if the locking transaction subsequently fails (for example due to a connection drop on commit). Design every job handler to be idempotent.

## Ordering and `fire_time` Precision

- `pending_jobs.fire` is stored as PostgreSQL `utc_datetime` (1-second precision) and truncated to `:second` on insert, snooze, and retry (avoiding PostgreSQL rounding `.5s` timestamps forward by 1 second).
- Workers fetch due jobs ordered by `[asc: e.fire, asc: e.uid]`, matching the composite index `[:service, :partition, :fire, :uid]`.
- When you insert a list of jobs with `jobs_insert/2` or `MallaJobs.Job.make_jobs/2` (with or without a shared `:fire_time`), generated UIDs encode `microsecond * 1_000_000 + offset + position`, so with `concurrency: 1` jobs sharing a second execute in the exact order of the input list.
- To enforce strict sequential execution across related jobs, keep `concurrency: 1` and assign them the same `:partition` (`0..(partitions - 1)`).
