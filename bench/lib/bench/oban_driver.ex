defmodule Bench.ObanWorker do
  @moduledoc false
  use Oban.Worker, queue: :default, max_attempts: 1

  @impl Oban.Worker
  def perform(%Oban.Job{}) do
    ctx = :persistent_term.get(:mj_bench_ctx)

    case ctx.mode do
      :drain ->
        if :atomics.add_get(ctx.started, 1, 1) == 1 do
          :atomics.put(ctx.started, 2, System.monotonic_time(:nanosecond))
        end

        if ctx.sleep_ms > 0, do: Process.sleep(ctx.sleep_ms)
        :ok

      :latency ->
        ts = System.monotonic_time(:nanosecond)
        send(ctx.notify, {:latency_entry, ctx.notify_ref, ts})
        :ok
    end
  end
end

defmodule Bench.ObanDriver do
  @moduledoc false

  def attach_telemetry(handler_id) do
    :telemetry.attach(
      handler_id,
      [:oban, :job, :stop],
      &__MODULE__.handle_stop/4,
      nil
    )
  end

  def detach_telemetry(handler_id), do: :telemetry.detach(handler_id)

  def handle_stop([:oban, :job, :stop], _meas, _meta, _config) do
    case :persistent_term.get(:mj_bench_ctx, nil) do
      %{mode: :drain, done: done_ref, target: target, notify: notify, notify_ref: ref} ->
        if :atomics.add_get(done_ref, 1, 1) == target do
          :atomics.put(done_ref, 2, System.monotonic_time(:nanosecond))
          send(notify, {:bench_done, ref})
        end

      _ ->
        :ok
    end
  end

  def start(opts) do
    base = [
      name: Bench.Oban,
      repo: Bench.Repo,
      engine: Oban.Engines.Basic,
      peer: Oban.Peers.Database,
      notifier: Keyword.get(opts, :notifier, Oban.Notifiers.PG),
      queues: Keyword.get(opts, :queues, false),
      dispatch_cooldown: Keyword.get(opts, :dispatch_cooldown, 5),
      insert_trigger: Keyword.get(opts, :insert_trigger, true),
      pruner: false,
      log: false
    ]

    {:ok, sup} = Supervisor.start_link([{Oban, base}], strategy: :one_for_one)
    Process.sleep(100)
    sup
  end

  def stop(sup) when is_pid(sup) do
    if Process.alive?(sup), do: Supervisor.stop(sup, :normal, 15_000)
    :ok
  end
end
