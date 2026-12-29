defmodule Bench.Runner do
  @moduledoc false

  alias Bench.{JsonSerializer, MallaEtfSvc, MallaJobsDriver, MallaJsonSvc, MallaRateSvc}
  alias Bench.{MonitorRepo, ObanDriver, ObanMigration, ObanWorker, Repo}
  alias MallaJobs.Worker

  @default_payload %{"id" => 1, "kind" => "event", "amount" => 42, "tags" => ["a", "b"]}

  def run(opts) do
    db_url = Keyword.fetch!(opts, :db_url)
    runs = Keyword.get(opts, :runs, 3)
    out_path = Keyword.get(opts, :out)

    # Populate Application env so Oban.Repo.config/1 (used by Oban.Notifiers.Postgres)
    # sees :database, :hostname, :port, and :username rather than only runtime start_link opts.
    repo_cfg = Ecto.Repo.Supervisor.parse_url(db_url)
    Application.put_env(:malla_jobs_bench, Repo, repo_cfg)
    Application.put_env(:malla_jobs_bench, MonitorRepo, repo_cfg)

    {:ok, _} = Application.ensure_all_started(:malla_jobs)
    {:ok, _} = Application.ensure_all_started(:oban)

    {:ok, mon_pid} = MonitorRepo.start_link(url: db_url, pool_size: 2, log: false)
    ensure_migrations!(db_url)

    IO.puts("Collecting environment info...")
    env = collect_env()
    print_env(env)

    # Pool 40 for Scenarios 1, 2, 3, 4A, 5; restarted with Pool 10 for Scenario 4B
    {:ok, repo_pid} = Repo.start_link(url: db_url, pool_size: 40, log: false)

    results = %{
      env: env,
      runs: runs,
      scenario_1_enqueue: run_scenario_1(runs),
      scenario_2_latency: run_scenario_2(runs),
      scenario_3_fast_drain: run_scenario_3(runs),
      scenario_4_io_bound: run_scenario_4_part_a(runs),
      scenario_5_guarantees: run_scenario_5(runs)
    }

    Supervisor.stop(repo_pid, :normal, 15_000)

    # Scenario 4B: Oban with concurrency 32 on a constrained pool_size: 10
    {:ok, small_repo_pid} = Repo.start_link(url: db_url, pool_size: 10, log: false)
    s4_b = run_scenario_4_part_b(runs)
    Supervisor.stop(small_repo_pid, :normal, 15_000)
    Supervisor.stop(mon_pid, :normal, 15_000)

    results = update_in(results.scenario_4_io_bound, &(&1 ++ s4_b))

    if out_path do
      out_path |> Path.dirname() |> File.mkdir_p!()
      File.write!(out_path, Jason.encode!(results, pretty: true))
      IO.puts("\nWrote benchmark JSON results to #{out_path}")
    end

    results
  end

  defp ensure_migrations!(db_url) do
    {:ok, pid} = Repo.start_link(url: db_url, pool_size: 4, log: false)

    Repo.query!(
      "CREATE TABLE IF NOT EXISTS schema_migrations (version bigint PRIMARY KEY, inserted_at timestamp(0))"
    )

    Repo.query!("DROP TABLE IF EXISTS pending_jobs CASCADE")
    Repo.query!("DROP TABLE IF EXISTS oban_jobs CASCADE")
    Repo.query!("DROP TABLE IF EXISTS oban_peers CASCADE")
    Repo.query!("DELETE FROM schema_migrations")

    :ok = MallaJobs.migrate(Repo, log: false)
    :ok = Ecto.Migrator.up(Repo, 1, ObanMigration, log: false)

    Supervisor.stop(pid, :normal, 15_000)
  end

  defp reset_tables! do
    Repo.query!("TRUNCATE TABLE pending_jobs, oban_jobs RESTART IDENTITY CASCADE")
    Repo.query!("VACUUM ANALYZE pending_jobs, oban_jobs")
    :ok
  end

  ## ===================================================================
  ## Scenario 1: Enqueue throughput (10,000 jobs)
  ## ===================================================================

  defp run_scenario_1(runs) do
    IO.puts("\n=== Scenario 1: Enqueue Throughput (10,000 jobs) ===")
    total = 10_000

    # Setup MallaJobs cached_config without leaving polling loops noisy (workers suspended)
    cases = [
      {:malla_etf_single,
       fn ->
         sup = MallaJobsDriver.start_service(MallaEtfSvc, 4)
         workers = MallaJobsDriver.suspend_workers(MallaEtfSvc)

         fn ->
           for i <- 1..total do
             req = %{service: MallaEtfSvc, type: "event", payload: payload(i)}
             {:ok, [_]} = Worker.insert(req, service_id: MallaEtfSvc)
           end
         end
         |> with_cleanup(fn ->
           Repo.query!("TRUNCATE TABLE pending_jobs")
           MallaJobsDriver.resume_workers(workers)
           MallaJobsDriver.stop_service(sup)
         end)
       end},
      {:malla_json_single,
       fn ->
         sup =
           MallaJobsDriver.start_service(MallaJsonSvc, 4, serializer: JsonSerializer)

         workers = MallaJobsDriver.suspend_workers(MallaJsonSvc)

         fn ->
           for i <- 1..total do
             req = %{service: MallaJsonSvc, type: "event", payload: payload(i)}
             {:ok, [_]} = Worker.insert(req, service_id: MallaJsonSvc)
           end
         end
         |> with_cleanup(fn ->
           Repo.query!("TRUNCATE TABLE pending_jobs")
           MallaJobsDriver.resume_workers(workers)
           MallaJobsDriver.stop_service(sup)
         end)
       end},
      {:oban_pg_notifier_single,
       fn ->
         sup = ObanDriver.start(notifier: Oban.Notifiers.PG, queues: false)

         fn ->
           for i <- 1..total do
             {:ok, _} = Oban.insert(Bench.Oban, ObanWorker.new(payload(i)))
           end
         end
         |> with_cleanup(fn -> ObanDriver.stop(sup) end)
       end},
      {:oban_postgres_notifier_single,
       fn ->
         sup = ObanDriver.start(notifier: Oban.Notifiers.Postgres, queues: false)

         fn ->
           for i <- 1..total do
             {:ok, _} = Oban.insert(Bench.Oban, ObanWorker.new(payload(i)))
           end
         end
         |> with_cleanup(fn -> ObanDriver.stop(sup) end)
       end},
      {:malla_etf_batch100,
       fn ->
         sup = MallaJobsDriver.start_service(MallaEtfSvc, 4)
         workers = MallaJobsDriver.suspend_workers(MallaEtfSvc)

         fn ->
           for b <- 0..99 do
             reqs =
               for j <- 1..100 do
                 %{service: MallaEtfSvc, type: "event", payload: payload(b * 100 + j)}
               end

             {:ok, _} = Worker.insert(reqs, service_id: MallaEtfSvc)
           end
         end
         |> with_cleanup(fn ->
           Repo.query!("TRUNCATE TABLE pending_jobs")
           MallaJobsDriver.resume_workers(workers)
           MallaJobsDriver.stop_service(sup)
         end)
       end},
      {:malla_json_batch100,
       fn ->
         sup =
           MallaJobsDriver.start_service(MallaJsonSvc, 4, serializer: JsonSerializer)

         workers = MallaJobsDriver.suspend_workers(MallaJsonSvc)

         fn ->
           for b <- 0..99 do
             reqs =
               for j <- 1..100 do
                 %{service: MallaJsonSvc, type: "event", payload: payload(b * 100 + j)}
               end

             {:ok, _} = Worker.insert(reqs, service_id: MallaJsonSvc)
           end
         end
         |> with_cleanup(fn ->
           Repo.query!("TRUNCATE TABLE pending_jobs")
           MallaJobsDriver.resume_workers(workers)
           MallaJobsDriver.stop_service(sup)
         end)
       end},
      {:oban_pg_notifier_batch100,
       fn ->
         sup = ObanDriver.start(notifier: Oban.Notifiers.PG, queues: false)

         fn ->
           for b <- 0..99 do
             changesets =
               for j <- 1..100 do
                 ObanWorker.new(payload(b * 100 + j))
               end

             jobs = Oban.insert_all(Bench.Oban, changesets)
             ^jobs = jobs
           end
         end
         |> with_cleanup(fn -> ObanDriver.stop(sup) end)
       end},
      {:oban_postgres_notifier_batch100,
       fn ->
         sup = ObanDriver.start(notifier: Oban.Notifiers.Postgres, queues: false)

         fn ->
           for b <- 0..99 do
             changesets =
               for j <- 1..100 do
                 ObanWorker.new(payload(b * 100 + j))
               end

             jobs = Oban.insert_all(Bench.Oban, changesets)
             ^jobs = jobs
           end
         end
         |> with_cleanup(fn -> ObanDriver.stop(sup) end)
       end}
    ]

    for {name, builder} <- cases do
      measure_runs(name, runs, fn ->
        reset_tables!()
        {run_fn, cleanup_fn} = builder.()

        try do
          {us, _} = :timer.tc(run_fn)
          wall_ms = us / 1_000.0
          jobs_per_sec = total / (us / 1_000_000.0)
          %{wall_ms: round2(wall_ms), jobs_per_sec: round1(jobs_per_sec)}
        after
          cleanup_fn.()
        end
      end)
    end
  end

  defp with_cleanup(run_fn, cleanup_fn), do: {run_fn, cleanup_fn}

  ## ===================================================================
  ## Scenario 2: Wake-to-start latency (idle queue, 100 sequential jobs)
  ## ===================================================================

  defp run_scenario_2(runs) do
    IO.puts("\n=== Scenario 2: Wake-to-Start Latency (100 sequential single jobs) ===")
    count = 100

    [
      measure_runs(:malla_direct_wake, runs, fn ->
        reset_tables!()
        sup = MallaJobsDriver.start_service(MallaEtfSvc, 1)

        try do
          measure_latency_loop(count, fn ref ->
            t0 = System.monotonic_time(:nanosecond)

            {:ok, [_]} =
              Worker.insert(%{service: MallaEtfSvc, payload: @default_payload},
                service_id: MallaEtfSvc,
                partition: 0
              )

            t1 = System.monotonic_time(:nanosecond)
            {ref, t0, t1}
          end)
        after
          MallaJobsDriver.stop_service(sup)
        end
      end),
      measure_runs(:oban_postgres_notifier, runs, fn ->
        reset_tables!()
        sup = ObanDriver.start(notifier: Oban.Notifiers.Postgres, queues: [default: 1])

        try do
          measure_latency_loop(count, fn ref ->
            t0 = System.monotonic_time(:nanosecond)
            {:ok, _} = Oban.insert(Bench.Oban, ObanWorker.new(@default_payload))
            t1 = System.monotonic_time(:nanosecond)
            {ref, t0, t1}
          end)
        after
          ObanDriver.stop(sup)
        end
      end),
      measure_runs(:oban_pg_notifier, runs, fn ->
        reset_tables!()
        sup = ObanDriver.start(notifier: Oban.Notifiers.PG, queues: [default: 1])

        try do
          measure_latency_loop(count, fn ref ->
            t0 = System.monotonic_time(:nanosecond)
            {:ok, _} = Oban.insert(Bench.Oban, ObanWorker.new(@default_payload))
            t1 = System.monotonic_time(:nanosecond)
            {ref, t0, t1}
          end)
        after
          ObanDriver.stop(sup)
        end
      end)
    ]
  end

  defp measure_latency_loop(count, insert_fn) do
    samples =
      for _ <- 1..count do
        ref = make_ref()

        MallaJobsDriver.set_ctx(%{
          mode: :latency,
          notify: self(),
          notify_ref: ref
        })

        {^ref, t_before, t_after} = insert_fn.(ref)

        t_entry =
          receive do
            {:latency_entry, ^ref, ts} -> ts
          after
            10_000 -> raise "Latency sample timed out"
          end

        # Let post-commit delete/update settle cleanly so the queue is truly idle
        Process.sleep(30)

        %{
          e2e_ms: max(0.0, (t_entry - t_before) / 1.0e6),
          dispatch_ms: max(0.0, (t_entry - t_after) / 1.0e6)
        }
      end

    e2e = Enum.map(samples, & &1.e2e_ms) |> Enum.sort()
    disp = Enum.map(samples, & &1.dispatch_ms) |> Enum.sort()

    %{
      e2e_p50_ms: round2(percentile(e2e, 50)),
      e2e_p95_ms: round2(percentile(e2e, 95)),
      e2e_p99_ms: round2(percentile(e2e, 99)),
      dispatch_p50_ms: round2(percentile(disp, 50)),
      dispatch_p95_ms: round2(percentile(disp, 95)),
      dispatch_p99_ms: round2(percentile(disp, 99))
    }
  end

  ## ===================================================================
  ## Scenario 3: Fast-job drain (10,000 jobs, 0 ms handler)
  ## ===================================================================

  defp run_scenario_3(runs) do
    IO.puts("\n=== Scenario 3: Fast-Job Drain (10,000 jobs, 0 ms handler) ===")
    total = 10_000

    for conc <- [1, 4, 8, 16], system <- [:malla_etf, :malla_json, :oban_pg] do
      label = :"#{system}_c#{conc}"

      measure_runs(label, runs, fn ->
        case system do
          :malla_etf ->
            run_malla_drain(MallaEtfSvc, [], conc, total, 0)

          :malla_json ->
            run_malla_drain(MallaJsonSvc, [serializer: JsonSerializer], conc, total, 0)

          :oban_pg ->
            run_oban_drain(Oban.Notifiers.PG, conc, total, 0)
        end
      end)
    end
  end

  ## ===================================================================
  ## Scenario 4: I/O-bound workload (2,000 jobs, 20 ms sleep)
  ## ===================================================================

  defp run_scenario_4_part_a(runs) do
    IO.puts("\n=== Scenario 4A: I/O-Bound Workload (2,000 jobs, 20 ms sleep, pool 40) ===")
    total = 2_000

    [
      measure_runs(:malla_etf_p8_pool40, runs, fn ->
        run_malla_drain(MallaEtfSvc, [], 8, total, 20, sample_db?: true)
      end),
      measure_runs(:oban_pg_c8_pool40, runs, fn ->
        run_oban_drain(Oban.Notifiers.PG, 8, total, 20, sample_db?: true)
      end)
    ]
  end

  defp run_scenario_4_part_b(runs) do
    IO.puts("\n=== Scenario 4B: I/O-Bound Workload (2,000 jobs, 20 ms sleep, c32, pool 10) ===")

    total = 2_000

    [
      measure_runs(:malla_etf_p1_c32_pool10, runs, fn ->
        run_malla_drain(MallaEtfSvc, [concurrency: 32], 1, total, 20, sample_db?: true)
      end),
      measure_runs(:oban_pg_c32_pool10, runs, fn ->
        run_oban_drain(Oban.Notifiers.PG, 32, total, 20, sample_db?: true)
      end)
    ]
  end

  defp run_malla_drain(svc, extra_opts, partitions, total, sleep_ms, opts \\ []) do
    reset_tables!()
    handler_id = "mj-bench-done-#{System.unique_integer([:positive])}"
    MallaJobsDriver.attach_telemetry(handler_id)
    sup = MallaJobsDriver.start_service(svc, partitions, extra_opts)

    try do
      workers = MallaJobsDriver.suspend_workers(svc)

      # Pre-populate 100% outside timer, split evenly across partitions
      chunk_size = 500

      for offset <- Stream.iterate(0, &(&1 + chunk_size)) |> Stream.take_while(&(&1 < total)) do
        hi = min(offset + chunk_size, total) - 1

        reqs =
          for i <- offset..hi do
            %{
              service: svc,
              partition: rem(i, partitions),
              type: "event",
              payload: payload(i + 1)
            }
          end

        {:ok, _} = Worker.insert(reqs, service_id: svc)
      end

      Process.sleep(30)

      ref = make_ref()
      started = :atomics.new(2, signed: true)
      done = :atomics.new(2, signed: true)

      MallaJobsDriver.set_ctx(%{
        mode: :drain,
        started: started,
        done: done,
        target: total,
        sleep_ms: sleep_ms,
        notify: self(),
        notify_ref: ref
      })

      sampler = maybe_start_db_sampler(Keyword.get(opts, :sample_db?, false))
      MallaJobsDriver.resume_workers(workers)

      receive do
        {:bench_done, ^ref} -> :ok
      after
        60_000 -> raise "MallaJobs drain timed out"
      end

      db_stats = stop_db_sampler(sampler)

      t0 = :atomics.get(started, 2)
      t1 = :atomics.get(done, 2)
      wall_ms = (t1 - t0) / 1.0e6
      jobs_per_sec = total / ((t1 - t0) / 1.0e9)

      wait_zero_pending("SELECT count(*) FROM pending_jobs")

      %{rows: [[remaining_rows, table_bytes]]} =
        Repo.query!(
          "SELECT count(*)::bigint, pg_total_relation_size('pending_jobs')::bigint FROM pending_jobs"
        )

      beam_mb = :erlang.memory(:total) / 1_048_576.0

      base = %{
        wall_ms: round2(wall_ms),
        jobs_per_sec: round1(jobs_per_sec),
        beam_memory_mb: round1(beam_mb),
        remaining_rows: remaining_rows,
        table_kb: round1(table_bytes / 1024.0)
      }

      Map.merge(base, db_stats)
    after
      MallaJobsDriver.detach_telemetry(handler_id)
      MallaJobsDriver.stop_service(sup)
    end
  end

  defp run_oban_drain(notifier, concurrency, total, sleep_ms, opts \\ []) do
    reset_tables!()
    handler_id = "oban-bench-stop-#{System.unique_integer([:positive])}"
    ObanDriver.attach_telemetry(handler_id)

    sup =
      ObanDriver.start(notifier: notifier, queues: [default: [limit: concurrency, paused: true]])

    try do
      chunk_size = 1_000

      for offset <- Stream.iterate(0, &(&1 + chunk_size)) |> Stream.take_while(&(&1 < total)) do
        hi = min(offset + chunk_size, total) - 1

        changesets =
          for i <- offset..hi do
            ObanWorker.new(payload(i + 1))
          end

        Oban.insert_all(Bench.Oban, changesets)
      end

      Process.sleep(50)

      ref = make_ref()
      started = :atomics.new(2, signed: true)
      done = :atomics.new(2, signed: true)

      MallaJobsDriver.set_ctx(%{
        mode: :drain,
        started: started,
        done: done,
        target: total,
        sleep_ms: sleep_ms,
        notify: self(),
        notify_ref: ref
      })

      sampler = maybe_start_db_sampler(Keyword.get(opts, :sample_db?, false))
      :ok = Oban.resume_queue(Bench.Oban, queue: :default)

      receive do
        {:bench_done, ^ref} -> :ok
      after
        180_000 -> raise "Oban drain timed out"
      end

      db_stats = stop_db_sampler(sampler)

      t0 = :atomics.get(started, 2)
      t1 = :atomics.get(done, 2)
      wall_ms = (t1 - t0) / 1.0e6
      jobs_per_sec = total / ((t1 - t0) / 1.0e9)

      wait_zero_pending("SELECT count(*) FROM oban_jobs WHERE state <> 'completed'")

      %{rows: [[remaining_rows, table_bytes]]} =
        Repo.query!(
          "SELECT count(*)::bigint, pg_total_relation_size('oban_jobs')::bigint FROM oban_jobs"
        )

      beam_mb = :erlang.memory(:total) / 1_048_576.0

      base = %{
        wall_ms: round2(wall_ms),
        jobs_per_sec: round1(jobs_per_sec),
        beam_memory_mb: round1(beam_mb),
        remaining_rows: remaining_rows,
        table_kb: round1(table_bytes / 1024.0)
      }

      Map.merge(base, db_stats)
    after
      ObanDriver.detach_telemetry(handler_id)
      ObanDriver.stop(sup)
    end
  end

  ## ===================================================================
  ## Scenario 5: Built-in Guarantees (FIFO Ordering + Rate Limiting)
  ## ===================================================================

  defp run_scenario_5(runs) do
    IO.puts(
      "\n=== Scenario 5: Built-in Guarantees (Strict FIFO & Token-Bucket Rate Limiting) ==="
    )

    fifo_res =
      measure_runs(:malla_strict_fifo_2000, runs, fn ->
        reset_tables!()
        handler_id = "mj-fifo-done-#{System.unique_integer([:positive])}"
        MallaJobsDriver.attach_telemetry(handler_id)
        sup = MallaJobsDriver.start_service(MallaEtfSvc, 1)

        try do
          workers = MallaJobsDriver.suspend_workers(MallaEtfSvc)
          total = 2_000

          for chunk <- Enum.chunk_every(1..total, 500) do
            reqs = for seq <- chunk, do: %{service: MallaEtfSvc, payload: %{seq: seq}}
            {:ok, _} = Worker.insert(reqs, service_id: MallaEtfSvc, partition: 0)
          end

          ref = make_ref()
          started = :atomics.new(2, signed: true)
          done = :atomics.new(2, signed: true)
          fifo = :atomics.new(2, signed: true)
          :atomics.put(fifo, 1, 0)
          :atomics.put(fifo, 2, 0)

          MallaJobsDriver.set_ctx(%{
            mode: :fifo,
            started: started,
            done: done,
            fifo: fifo,
            target: total,
            notify: self(),
            notify_ref: ref
          })

          MallaJobsDriver.resume_workers(workers)

          receive do
            {:bench_done, ^ref} -> :ok
          after
            30_000 -> raise "FIFO scenario timed out"
          end

          inversions = :atomics.get(fifo, 2)
          if inversions != 0, do: raise("FIFO invariant violated: #{inversions} inversions")

          t0 = :atomics.get(started, 2)
          t1 = :atomics.get(done, 2)
          wall_ms = (t1 - t0) / 1.0e6

          %{
            wall_ms: round2(wall_ms),
            jobs_per_sec: round1(total / ((t1 - t0) / 1.0e9)),
            inversions: inversions
          }
        after
          MallaJobsDriver.detach_telemetry(handler_id)
          MallaJobsDriver.stop_service(sup)
        end
      end)

    rate_res =
      measure_runs(:malla_rate_limited_50ps_no_hol, runs, fn ->
        reset_tables!()
        handler_id = "mj-rate-done-#{System.unique_integer([:positive])}"
        MallaJobsDriver.attach_telemetry(handler_id)
        sup = MallaJobsDriver.start_service(MallaRateSvc, 1, rates: %{"limited" => {50, :second}})

        try do
          workers = MallaJobsDriver.suspend_workers(MallaRateSvc)
          limited_n = 200
          fast_n = 200
          total = limited_n + fast_n

          limited_reqs =
            for i <- 1..limited_n do
              %{service: MallaRateSvc, type: "limited", payload: payload(i)}
            end

          fast_reqs =
            for i <- 1..fast_n do
              %{service: MallaRateSvc, type: "fast", payload: payload(i)}
            end

          {:ok, _} = Worker.insert(limited_reqs, service_id: MallaRateSvc, partition: 0)
          {:ok, _} = Worker.insert(fast_reqs, service_id: MallaRateSvc, partition: 0)

          ref = make_ref()
          started = :atomics.new(2, signed: true)
          done = :atomics.new(2, signed: true)
          rate_fast = :atomics.new(2, signed: true)

          MallaJobsDriver.set_ctx(%{
            mode: :rate,
            started: started,
            done: done,
            rate_fast: rate_fast,
            target: total,
            fast_target: fast_n,
            notify: self(),
            notify_ref: ref
          })

          MallaJobsDriver.resume_workers(workers)

          receive do
            {:fast_done, ^ref} -> :ok
          after
            10_000 -> raise "Fast unthrottled jobs timed out behind rate-limited jobs"
          end

          receive do
            {:bench_done, ^ref} -> :ok
          after
            20_000 -> raise "Rate scenario timed out"
          end

          t0 = :atomics.get(started, 2)
          t_fast = :atomics.get(rate_fast, 2)
          t1 = :atomics.get(done, 2)
          total_ms = (t1 - t0) / 1.0e6
          fast_ms = (t_fast - t0) / 1.0e6

          %{
            fast_200_wall_ms: round2(fast_ms),
            total_400_wall_ms: round2(total_ms),
            limited_effective_jobs_per_sec: round1(limited_n / (total_ms / 1_000.0))
          }
        after
          MallaJobsDriver.detach_telemetry(handler_id)
          MallaJobsDriver.stop_service(sup)
        end
      end)

    [fifo_res, rate_res]
  end

  ## ===================================================================
  ## Helpers: Warmup + Median Runner, DB Connection Sampler, Environment
  ## ===================================================================

  defp measure_runs(name, runs, fun) do
    IO.write("  #{name}: warmup... ")
    _warmup = fun.()

    samples =
      for r <- 1..runs do
        IO.write("#{r}/#{runs} ")
        fun.()
      end

    IO.puts("done")

    metrics = summarize_samples(samples)
    IO.puts("    median: #{inspect(metrics.median)}")

    %{name: Atom.to_string(name), median: metrics.median, min: metrics.min, max: metrics.max}
  end

  defp summarize_samples(samples) do
    keys = samples |> hd() |> Map.keys()

    Enum.reduce(keys, %{median: %{}, min: %{}, max: %{}}, fn k, acc ->
      vals = Enum.map(samples, &Map.fetch!(&1, k)) |> Enum.sort()
      med = Enum.at(vals, div(length(vals), 2))

      %{
        acc
        | median: Map.put(acc.median, k, med),
          min: Map.put(acc.min, k, hd(vals)),
          max: Map.put(acc.max, k, List.last(vals))
      }
    end)
  end

  defp maybe_start_db_sampler(false), do: nil

  defp maybe_start_db_sampler(true) do
    parent = self()
    ref = make_ref()

    pid =
      spawn(fn ->
        db_sample_loop(parent, ref, %{peak_idle_in_tx: 0, peak_active: 0, peak_total_conns: 0})
      end)

    {pid, ref}
  end

  defp db_sample_loop(parent, ref, acc) do
    receive do
      {:stop, ^ref} ->
        send(parent, {:db_stats, ref, acc})
    after
      25 ->
        acc =
          case MonitorRepo.query(
                 "SELECT count(*) FILTER (WHERE state = 'idle in transaction')::int, count(*) FILTER (WHERE state = 'active')::int, count(*)::int FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()"
               ) do
            {:ok, %{rows: [[itx, act, tot]]}} ->
              %{
                peak_idle_in_tx: max(acc.peak_idle_in_tx, itx || 0),
                peak_active: max(acc.peak_active, act || 0),
                peak_total_conns: max(acc.peak_total_conns, tot || 0)
              }

            _ ->
              acc
          end

        db_sample_loop(parent, ref, acc)
    end
  end

  defp stop_db_sampler(nil), do: %{}

  defp stop_db_sampler({pid, ref}) do
    send(pid, {:stop, ref})

    receive do
      {:db_stats, ^ref, stats} -> stats
    after
      2_000 -> %{}
    end
  end

  defp wait_zero_pending(sql, tries \\ 200) do
    case Repo.query!(sql) do
      %{rows: [[0]]} ->
        :ok

      _ when tries > 0 ->
        Process.sleep(5)
        wait_zero_pending(sql, tries - 1)

      other ->
        raise "Timed out waiting for #{sql}: #{inspect(other)}"
    end
  end

  defp payload(i), do: %{@default_payload | "id" => i}

  defp percentile(sorted, p) when is_list(sorted) and sorted != [] do
    idx = Float.ceil(p / 100.0 * length(sorted)) |> trunc() |> max(1) |> min(length(sorted))
    Enum.at(sorted, idx - 1)
  end

  defp round1(v) when is_number(v), do: Float.round(v * 1.0, 1)
  defp round2(v) when is_number(v), do: Float.round(v * 1.0, 2)

  defp collect_env do
    {cpu, cores, ram_gb} = host_hw()
    %{rows: [[pg_ver]]} = MonitorRepo.query!("SHOW server_version")

    {mj_files, mj_loc} = count_elixir_loc(Path.expand("../../../lib", __DIR__))
    {oban_files, oban_loc} = count_elixir_loc(Path.expand("../../deps/oban/lib", __DIR__))

    %{
      cpu: cpu,
      cores: cores,
      ram_gb: ram_gb,
      os: inspect(:os.type()),
      elixir: System.version(),
      otp: System.otp_release(),
      postgres: pg_ver,
      malla_jobs_version: Application.spec(:malla_jobs, :vsn) |> to_string(),
      oban_version: Application.spec(:oban, :vsn) |> to_string(),
      footprint: %{
        malla_jobs_files: mj_files,
        malla_jobs_loc: mj_loc,
        oban_files: oban_files,
        oban_loc: oban_loc
      }
    }
  end

  defp host_hw do
    case :os.type() do
      {:unix, :darwin} ->
        {cpu, _} =
          System.cmd("sysctl", ["-n", "machdep.cpu.brand_string"], stderr_to_stdout: true)

        {cores, _} = System.cmd("sysctl", ["-n", "hw.ncpu"], stderr_to_stdout: true)
        {mem, _} = System.cmd("sysctl", ["-n", "hw.memsize"], stderr_to_stdout: true)

        {
          String.trim(cpu),
          String.trim(cores) |> String.to_integer(),
          div(String.trim(mem) |> String.to_integer(), 1_073_741_824)
        }

      _ ->
        {"unknown", System.schedulers_online(), 0}
    end
  end

  defp count_elixir_loc(dir) do
    files = Path.wildcard(Path.join(dir, "**/*.ex"))

    loc =
      Enum.reduce(files, 0, fn f, acc ->
        acc + (f |> File.stream!() |> Enum.count())
      end)

    {length(files), loc}
  end

  defp print_env(env) do
    IO.puts("""
      CPU: #{env.cpu} (#{env.cores} cores, #{env.ram_gb} GB RAM)
      Elixir #{env.elixir} / OTP #{env.otp} / PostgreSQL #{env.postgres}
      MallaJobs #{env.malla_jobs_version} (#{env.footprint.malla_jobs_files} files, #{env.footprint.malla_jobs_loc} LOC)
      Oban      #{env.oban_version} (#{env.footprint.oban_files} files, #{env.footprint.oban_loc} LOC)
    """)
  end
end
