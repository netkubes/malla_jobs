defmodule MallaJobs.TelemetryTest do
  use ExUnit.Case, async: true

  alias MallaJobs.Telemetry

  test "metrics/0 defines all MallaJobs metrics" do
    metrics = Telemetry.metrics()

    names = Enum.map(metrics, &Enum.join(&1.name, "."))

    assert names == [
             "malla_jobs.insert.value",
             "malla_jobs.done.value",
             "malla_jobs.run.counter",
             "malla_jobs.run.duration",
             "malla_jobs.held.value"
           ]
  end

  test "metrics/1 appends extra_tags" do
    metrics = Telemetry.metrics(extra_tags: [:cluster, :node, :host])

    assert Enum.all?(metrics, fn metric ->
             Enum.take(metric.tags, -3) == [:cluster, :node, :host]
           end)
  end

  test "tag_values/1 normalizes nil types, module names, and outcome/op atoms" do
    assert Telemetry.tag_values(%{
             type: nil,
             service: MallaJobs.SampleSvc,
             class: MallaJobs.SampleSvc,
             op: :insert,
             outcome: :timeout,
             part: 0
           }) == %{
             type: "default",
             service: "MallaJobs.SampleSvc",
             class: "MallaJobs.SampleSvc",
             op: "insert",
             outcome: "timeout",
             part: 0
           }

    assert Telemetry.tag_values(%{type: "email", service: "MySvc"}) == %{
             type: "email",
             service: "MySvc"
           }
  end
end
