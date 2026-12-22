# Changelog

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
