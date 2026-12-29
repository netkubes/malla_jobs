# Retries, Backoff, Timeouts, and Rate Limiting

## Handler Return Contract (`c:MallaJobs.jobs_process/1`)

Every invocation of `c:MallaJobs.jobs_process/1` receives a `%MallaJobs.Job{}` struct where `service` is resolved to a `module()` atom (falling back to `String.t()` if the module is not loaded on the node) and `fire_time` is a UTC `%DateTime{}`.

Supported return values:

| Return Value | Database Effect | `errors` & `last_error` | Telemetry `op` / `outcome` |
|---|---|---|---|
| `:done` | Deletes the row | — | `:ok` / `:ok` |
| `{:snooze, secs}` | Updates `fire = now + secs` | Unchanged | `:snooze` / `:snooze` |
| `{:retry_secs, secs}` | Updates `fire = now + secs` | `errors + 1`, `"retry"` | `:retry` / `:retry` |
| `{:retry_secs, secs, reason}` | Updates `fire = now + secs` | `errors + 1`, `reason` | `:retry` / `:retry` |
| `{:jobs, jobs}` | Deletes current row & inserts `jobs` | — | `:reinsert` / `:reinsert` |
| Not handled / anything else / exception / exit / throw / timeout | Handled by `c:MallaJobs.jobs_error_delay/2` | `errors + 1`, formatted error (or deleted on `:discard`) | `:error` / `:error` or `:timeout` |

### Jobs Nobody Handles

A job that no `c:MallaJobs.jobs_process/1` handles counts as a failure and is retried with the normal backoff, with `No jobs_process/1 handles this job` in `last_error`. This is the case when the service does not define the callback, or when every matching clause returned `:cont`. During a rolling upgrade, a node that does not know a new job type yet therefore leaves the job in the table instead of deleting it. To drop these jobs, return `:discard` from `c:MallaJobs.jobs_error_delay/2`.

### What `last_error` and the Logs Contain

Payloads may hold personal data, so `MallaJobs` never logs them, and it replaces the values that Elixir and Erlang put in their own errors with their shape. A `MatchError`, for example, is recorded as `no match of right hand side value: {:error, "..."}`, and stacktraces show arities instead of arguments. Other messages written by Elixir, Erlang, Malla, Ecto, Postgrex, Decimal, or Jason may quote the value (`Date.from_iso8601!/1` does), so they are replaced by `(message omitted, it may quote data)`. The exception and the stacktrace remain, and tell where the job failed. The same text goes to the log, to `last_error`, and to `c:MallaJobs.jobs_on_error/3`.

What your handler writes is stored as it is: the message of `raise "..."` and the `reason` of `{:retry_secs, secs, reason}`. The messages of any other library you use are also kept, as `MallaJobs` cannot tell them from yours. Do not put payload data in your messages, and rescue the errors of a library that quotes its input.

### Snooze vs. Retry

- Use `{:snooze, secs}` when waiting on external capacity, rate limits, or an upstream precondition that is **not** a failure (so `errors` stays `0`, `c:MallaJobs.jobs_on_error/3` is not triggered, and dead-letter/error monitors stay quiet).
- Use `{:retry_secs, secs}` or `{:retry_secs, secs, reason}` for controlled retries that should still increment the attempt counter (`job.errors`) and record a reason in `last_error` (sliced to `4_000` characters).

### Atomic Job Replacement (`{:jobs, jobs}`)

Returning `{:jobs, jobs}` replaces the current job with one or more replacement jobs inside the same transaction. Target partitions are validated before deleting or inserting (`ArgumentError` rolls back the transaction if any partition is out of `0..(partitions - 1)`). After the transaction commits, the target partitions are woken immediately.

## Error Handling and Custom Backoff

When a job raises, exits, throws, times out, fails payload decoding, or returns an unexpected value:

1. **Delay resolution (`c:MallaJobs.jobs_error_delay/2`)**:
   - `:default` (default callback): exponential backoff starting at `15` s and doubling with each failure up to `3_600` s (`15`, `30`, `60`, `120`, `240`, `480`, `960`, `1_920`, `3_600` s).
   - `{:retry, secs}` (`secs >= 0`): retries after `secs` seconds.
   - `:discard`: deletes the row from `pending_jobs`.
   If `c:MallaJobs.jobs_error_delay/2` raises, exits, or takes more than `:hook_timeout` ms, `MallaJobs` safely falls back to `:default`.

2. **Post-commit notifications (`c:MallaJobs.jobs_on_done/2` and `c:MallaJobs.jobs_on_error/3`)**:
   - After `:done`, `{:snooze, secs}`, `{:retry_secs, ...}`, or `{:jobs, jobs}` commits, `MallaJobs` calls `c:MallaJobs.jobs_on_done/2` with `(job, outcome)` (`:ok`, `:snooze`, `:retry`, or `:reinsert`).
   - After a failure or `:discard` commits, `MallaJobs` calls `c:MallaJobs.jobs_on_error/3` with `(job, error, next_delay)` where `next_delay` is either the integer delay in seconds or `:discard`.
   - All three hooks run in a process of their own that is killed after `:hook_timeout` ms (default `5_000`). The partition waits for them (above `concurrency: 1`, only the slot of their job does), so hand slow work (HTTP calls, alerts) to another process.
   - Both hooks execute **outside** the locking transaction; exceptions and exits raised inside them are caught and ignored so observer failures never affect queue progress or database state.

## Timeouts and Orphan Prevention

The worker isolates every job execution in a dedicated process:

- Default timeout is `15_000` ms (`:timeout`), overridable per job type via `:timeouts` (`%{"slow_import" => 300_000}`).
- On timeout, the worker kills the job process with `:kill`, which immediately kills any processes linked to it as well.
- A lightweight bidirectional watcher monitors both the worker and the job process: if the worker process dies or shuts down mid-job, the watcher immediately kills the job process so an orphaned job cannot continue executing in parallel while another node retries it.

## Per-Type Token-Bucket Rate Limiting

Configure per-type limits with `:rates` using `{count, :second | :minute | :hour | pos_integer}`:

```elixir
malla_jobs: [
  repo: MyApp.Repo,
  partitions: 4,
  rates: %{
    "email" => {10, :second},
    "webhook" => {2, 250},
    nil => {5, :minute}
  }
]
```

Key properties of the rate limits (`t:MallaJobs.RateLimiter.rates/0`):

- **Per-partition buckets**: Each partition holds an independent token bucket in memory. Cluster-wide steady throughput is `partitions * count` per period. With `concurrency` above `1`, the nodes share that bucket: each one gets a part of `count`, and all the parts add up to it.
- **Non-blocking starvation guard**: When a type's bucket is empty, `MallaJobs.Worker` excludes exhausted types within a `10_000`-row scan window (`ORDER BY fire, uid`) so jobs of other types or untyped (`nil`) jobs continue executing without waiting behind a throttled backlog. (Any unthrottled job queued strictly behind more than `10_000` due rows of an exhausted type waits until the backlog drains below `10_000`.)
- **Sub-second wake**: If a rate limit with an interval under 1 second (such as `{2, 250}`) throttles a batch, the worker schedules a coalesced `:wake` timer for the exact refill time instead of waiting for the 1-second poll tick.
- **Held gauge**: Once per second, the partition master counts due rows held back per limited type (up to `10_000`) and emits `[:malla_jobs, :held]`. With `concurrency` above `1`, a type counts as limited when the part of the master is used up. Non-master workers emit `0` so stale gauges clear on failover.
