defmodule MallaJobs.Telemetry do
  @moduledoc """
  `:telemetry` event reference and optional `Telemetry.Metrics` definitions for `MallaJobs`.

  Events are emitted via `Malla.metric/4`, which merges the service metadata
  (`:cluster`, `:node`, `:host`, `:service`) onto each event's metadata map.

  ## Events

  | Event | Measurements | Metadata | When |
  |---|---|---|---|
  | `[:malla_jobs, :insert]` | `%{value: 1}` | `:part`, `:type`, `:class`, `:op` (`:insert \| :direct \| :reinsert`), `:service`, ... | Each inserted or replaced job |
  | `[:malla_jobs, :done]` | `%{value: 1}` | `:part`, `:type`, `:class`, `:op` (`:ok \| :snooze \| :retry \| :reinsert \| :error`), `:service`, ... | Each processed job |
  | `[:malla_jobs, :run]` | `%{counter: 1, duration: ms}` | `:type`, `:outcome` (`:ok \| :snooze \| :retry \| :reinsert \| :error \| :timeout`), `:service`, ... | Each execution attempt |
  | `[:malla_jobs, :held]` | `%{value: count}` | `:part`, `:type`, `:class`, `:service`, ... | Every second per rate-limited type |

  ## Metrics

  When the optional `:telemetry_metrics` dependency is available, `metrics/1` returns
  `Telemetry.Metrics` definitions suitable for reporters such as Prometheus
  (`TelemetryMetricsPrometheus`) or `Phoenix.LiveDashboard`:

      children = [
        {TelemetryMetricsPrometheus, metrics: MallaJobs.Telemetry.metrics()}
      ]
  """

  if Code.ensure_loaded?(Telemetry.Metrics) do
    # not used when the dependency is missing
    alias Telemetry.Metrics, warn: false

    @buckets [5, 10, 50, 100, 250, 500, 1_000, 5_000, 15_000]

    @doc """
    Returns `Telemetry.Metrics` definitions for all `MallaJobs` telemetry events.

    Available when the optional `:telemetry_metrics` dependency is present.

    Options:
      * `:extra_tags` - additional tag atoms appended to each metric's `:tags` list.
    """
    @spec metrics(keyword()) :: [Telemetry.Metrics.t()]
    def metrics(opts \\ []) do
      extra_tags = Keyword.get(opts, :extra_tags, [])

      [
        Metrics.counter("malla_jobs.insert.value",
          description: "Durable jobs inserted",
          tags: [:service, :type, :class, :op] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.counter("malla_jobs.done.value",
          description: "Durable jobs completed or rescheduled",
          tags: [:service, :type, :class, :op] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.counter("malla_jobs.run.counter",
          description: "Durable job execution attempts",
          tags: [:service, :type, :outcome] ++ extra_tags,
          tag_values: &tag_values/1
        ),
        Metrics.distribution("malla_jobs.run.duration",
          description: "Durable job execution duration in milliseconds",
          tags: [:service, :type, :outcome] ++ extra_tags,
          tag_values: &tag_values/1,
          reporter_options: [buckets: @buckets]
        ),
        Metrics.last_value("malla_jobs.held.value",
          description: "Due jobs held back by per-type rate limits",
          tags: [:service, :part, :type, :class] ++ extra_tags,
          tag_values: &tag_values/1
        )
      ]
    end
  end

  @doc false
  @spec tag_values(map()) :: map()
  def tag_values(metadata) do
    Map.new(metadata, fn
      {:type, nil} -> {:type, "default"}
      {:type, type} -> {:type, to_string(type)}
      {:service, service} when is_atom(service) -> {:service, Malla.get_service_name(service)}
      {:class, class} when is_atom(class) -> {:class, Malla.get_service_name(class)}
      {:op, op} when is_atom(op) -> {:op, Atom.to_string(op)}
      {:outcome, outcome} when is_atom(outcome) -> {:outcome, Atom.to_string(outcome)}
      other -> other
    end)
  end
end
