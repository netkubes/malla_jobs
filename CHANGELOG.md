# Changelog

## 0.2.0 (2026-12-29)

To upgrade, see [Upgrading from 0.1](guides/05-production-and-testing.md#upgrading-from-0-1). Nodes with both versions can run side by side during a deploy, with `concurrency: 1`.

### Added

- `:concurrency` (default `1`), the number of jobs of a partition that run at a time. Above `1` jobs are leased instead of locked, which needs `MallaJobs.Migrations.PendingJobs01` (`locked_until` and `locked_by`), and their strict order is lost:
  - The workers of all the nodes take jobs from every partition. `:concurrency` and `:rates` are for the whole cluster: each node gets a part of them that changes as nodes come and go.
  - Due jobs are claimed in one statement, and no connection is held while handlers run.
  - Outcomes that are ready together are written together, so a commit serves many jobs.
  - Hooks run in the slot of their job and in parallel, so a slow one does not hold back the others.
  - Only the holder of the lease writes the outcome, and tries again while the lease lasts if the database does not take it.
  - A worker that restarts, or that ends while its node is reachable, has its leases released at once. When the connection to a node is lost, its leases have to expire, as its jobs may still be running.
- `:rebalance` (default `true`): partition masters spread evenly over the nodes running the service.
- With `PendingJobs01` applied, workers with `concurrency: 1` leave alone the jobs that another node has leased, so nodes with different `:concurrency` can run side by side during a deploy.
- Guides: how to upgrade, what happens with unreachable nodes, and benchmarks on durable storage and with three nodes.

### Changed

- **Partitions move between nodes by default.** Before, the first node to start kept them all until it stopped. Set `rebalance: false` for the former behaviour.
- `MallaJobs.migrations/0` returns two migrations, and `MallaJobs.migrate/2` runs both.

### Performance

- The process of a job starts with a heap of 12 KB instead of 2 KB, so handlers that make garbage spend less time collecting it (about 10% less CPU in the benchmark of 10 ms of CPU per job).
- Inserts of several jobs, also those of `{:jobs, jobs}`, take a single PostgreSQL `UNNEST` statement whatever their number, and single inserts validate faster.
- After a wake, with `concurrency: 1` and no `:rates`, the next job is locked directly: two roundtrips before the handler instead of three.
- Hooks that a service does not define cost nothing, and a single process per worker watches its jobs.

## 0.1.0 (2026-12-22)

- Initial open-source release.
- Partitioned cluster-wide PostgreSQL durable job queue (`pending_jobs`, `:global` master election, `FOR UPDATE SKIP LOCKED`, `MallaJobs.Migrations.PendingJobs00`, `MallaJobs.migrate/2`).
- Isolated monitored execution of each job with per-type timeouts, linked-process cleanup, and bidirectional caller/worker orphan prevention.
- Handler outcomes `:done`, `{:snooze, secs}`, `{:retry_secs, secs}`, `{:retry_secs, secs, reason}`, and atomic `{:jobs, jobs}` replacement, plus `c:MallaJobs.jobs_error_delay/2`, post-commit `c:MallaJobs.jobs_on_done/2` and `c:MallaJobs.jobs_on_error/3`, and pre-insert `c:MallaJobs.jobs_before_insert/2` + `c:MallaJobs.jobs_insert_direct!/2` `defcb` hooks for building stacked plugins.
- Jobs that no `c:MallaJobs.jobs_process/1` clause handles are recorded as errors and retried, never dropped.
- Payload values are kept out of logs, `last_error`, and `c:MallaJobs.jobs_on_error/3`: the values in the errors of Elixir and Erlang are replaced by their shape, and messages that may quote them are omitted.
- Graceful shutdown: a stopping worker finishes its running job and starts no other.
- Hooks around a job run isolated and bounded by `hook_timeout:`, so a slow one cannot block its partition.
- Inserts of any number of jobs, atomic even when they need several statements.
- A warning at start when the repo pool is too small for the partitions.
- Jobs may outlast the `idle_in_transaction_session_timeout` of the database.
- `MallaJobs.Worker.delete_job/2` answers `{:error, :job_running}` to the handler of that same job instead of blocking it.
- `MallaJobs.Worker.get_jobs/2` returns the readable jobs even when the payload of another cannot be decoded.
- Per-type token-bucket rate limiting (`:rates`) with 10,000-row scan window, sub-second refill wakes, and `[:malla_jobs, :held]` gauge.
- Pluggable payload serialization (`MallaJobs.Serializer`) and ETF payloads decoded without creating atoms (`safe_decode: true` by default).
- Service-scoped `MallaJobs.Worker.get_job/2`, `MallaJobs.Worker.get_jobs/2`, and `MallaJobs.Worker.delete_job/2` (`all_services: true` to reach every service).
- Cross-service inserts that use the target service's partition count (also when it runs on another node) and its serializer when it runs on this one, and wake its partition masters.
- A warning for due jobs left in partitions that no worker serves.
- Failures outside the handler (payload decoding, replacement jobs, database errors) recorded under the same row lock as normal executions.
- Telemetry event suite (including `:reinsert` on `[:malla_jobs, :insert]` for `{:jobs, jobs}` replacements) and optional `MallaJobs.Telemetry.metrics/1` (`extra_tags:`), `Malla.Tracer` spans, queue inspection APIs, and `MallaJobs.Periodic` task registry backed by a supervised table owner.
