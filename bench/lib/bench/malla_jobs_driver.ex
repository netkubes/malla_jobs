defmodule Bench.MallaEtfSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: Bench.Repo,
      partitions: 1,
      timeout: 30_000
    ]

  defcb jobs_process(job), do: Bench.MallaJobsDriver.process(job)
end

defmodule Bench.MallaJsonSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: Bench.Repo,
      partitions: 1,
      timeout: 30_000,
      serializer: Bench.JsonSerializer
    ]

  defcb jobs_process(job), do: Bench.MallaJobsDriver.process(job)
end

defmodule Bench.MallaRateSvc do
  @moduledoc false
  use Malla.Service,
    plugins: [MallaJobs],
    malla_jobs: [
      repo: Bench.Repo,
      partitions: 1,
      timeout: 30_000,
      rates: %{"limited" => {50, :second}}
    ]

  defcb jobs_process(job), do: Bench.MallaJobsDriver.process(job)
end

defmodule Bench.MallaJobsDriver do
  @moduledoc false

  alias MallaJobs.Worker

  @ctx_key :mj_bench_ctx

  def set_ctx(ctx), do: :persistent_term.put(@ctx_key, ctx)

  def attach_telemetry(handler_id) do
    :telemetry.attach(
      handler_id,
      [:malla_jobs, :done],
      &__MODULE__.handle_done/4,
      nil
    )
  end

  def detach_telemetry(handler_id), do: :telemetry.detach(handler_id)

  def handle_done([:malla_jobs, :done], _meas, _meta, _config) do
    case :persistent_term.get(@ctx_key, nil) do
      %{mode: mode, done: done_ref, target: target, notify: notify, notify_ref: ref}
      when mode in [:drain, :fifo] ->
        if :atomics.add_get(done_ref, 1, 1) == target do
          :atomics.put(done_ref, 2, System.monotonic_time(:nanosecond))
          send(notify, {:bench_done, ref})
        end

      %{
        mode: :rate,
        done: done_ref,
        target: target,
        rate_fast: fast_ref,
        fast_target: fast_target,
        notify: notify,
        notify_ref: ref
      } ->
        if :atomics.add_get(done_ref, 1, 1) == target do
          :atomics.put(done_ref, 2, System.monotonic_time(:nanosecond))
          send(notify, {:bench_done, ref})
        end

        _ = fast_ref
        _ = fast_target

      _ ->
        :ok
    end
  end

  def process(%MallaJobs.Job{} = job) do
    case :persistent_term.get(@ctx_key, nil) do
      nil ->
        :done

      ctx ->
        do_process(ctx, job)
    end
  end

  defp do_process(ctx, job) do
    case ctx.mode do
      :drain ->
        if :atomics.add_get(ctx.started, 1, 1) == 1 do
          :atomics.put(ctx.started, 2, System.monotonic_time(:nanosecond))
        end

        if ctx.sleep_ms > 0, do: Process.sleep(ctx.sleep_ms)
        :done

      :latency ->
        ts = System.monotonic_time(:nanosecond)
        send(ctx.notify, {:latency_entry, ctx.notify_ref, ts})
        :done

      :fifo ->
        if :atomics.add_get(ctx.started, 1, 1) == 1 do
          :atomics.put(ctx.started, 2, System.monotonic_time(:nanosecond))
        end

        seq = job.payload["seq"] || job.payload[:seq]
        prev = :atomics.get(ctx.fifo, 1)
        if seq <= prev, do: :atomics.add(ctx.fifo, 2, 1)
        :atomics.put(ctx.fifo, 1, seq)
        :done

      :rate ->
        now = System.monotonic_time(:nanosecond)

        if :atomics.add_get(ctx.started, 1, 1) == 1 do
          :atomics.put(ctx.started, 2, now)
        end

        case job.type do
          "fast" ->
            if :atomics.add_get(ctx.rate_fast, 1, 1) == ctx.fast_target do
              :atomics.put(ctx.rate_fast, 2, now)
              send(ctx.notify, {:fast_done, ctx.notify_ref})
            end

          _other ->
            :ok
        end

        :done
    end
  end

  def start_service(svc, partitions, extra_opts \\ []) do
    opts =
      [repo: Bench.Repo, partitions: partitions, timeout: 30_000]
      |> Keyword.merge(extra_opts)

    {:ok, sup} = Supervisor.start_link([svc], strategy: :one_for_one)
    wait_running(svc, 400)

    if MallaJobs.get_partitions(svc) != partitions or extra_opts != [] do
      :ok = svc.reconfigure(malla_jobs: opts)
    end

    wait_masters(svc, partitions)
    sup
  end

  def reconfigure_service(svc, partitions, extra_opts \\ []) do
    opts =
      [repo: Bench.Repo, partitions: partitions, timeout: 30_000]
      |> Keyword.merge(extra_opts)

    :ok = svc.reconfigure(malla_jobs: opts)
    wait_masters(svc, partitions)
  end

  def stop_service(sup) when is_pid(sup) do
    if Process.alive?(sup), do: Supervisor.stop(sup, :normal, 15_000)
    :ok
  end

  def suspend_workers(svc) do
    pids = MallaJobs.get_worker_pids(svc)
    for {_p, pid} <- pids, do: :sys.suspend(pid)
    pids
  end

  def resume_workers(pids) do
    for {_p, pid} <- pids, do: :sys.resume(pid)
    :ok
  end

  def wait_masters(svc, partitions, timeout_ms \\ 15_000) do
    wait_until(
      fn ->
        try do
          MallaJobs.get_partitions(svc) == partitions and
            length(MallaJobs.get_worker_pids(svc)) == partitions and
            Enum.all?(0..(partitions - 1), fn p ->
              is_pid(Worker.get_master(svc, p))
            end)
        catch
          :exit, _ -> false
        end
      end,
      timeout_ms
    )
  end

  defp wait_running(_svc, 0), do: :ok

  defp wait_running(svc, tries) do
    if svc.get_status() == :running do
      :ok
    else
      Process.sleep(10)
      wait_running(svc, tries - 1)
    end
  end

  defp wait_until(fun, ms) do
    cond do
      fun.() ->
        :ok

      ms <= 0 ->
        raise "MallaJobs condition timed out"

      true ->
        Process.sleep(20)
        wait_until(fun, ms - 20)
    end
  end
end
