defmodule MallaJobs.WorkerUnitTest do
  use ExUnit.Case, async: true

  alias MallaJobs.Worker

  defmodule JsonSer do
    def encode(term), do: Jason.encode!(term)
    def decode(bin), do: Jason.decode!(bin)
  end

  defp to_sql(query, op) do
    {query, params, _key} = Ecto.Query.Planner.plan(query, op, Ecto.Adapters.Postgres)
    {query, _select} = Ecto.Query.Planner.normalize(query, op, Ecto.Adapters.Postgres, 0)

    sql =
      case op do
        :all -> Ecto.Adapters.Postgres.Connection.all(query)
        :delete_all -> Ecto.Adapters.Postgres.Connection.delete_all(query)
      end

    unwrapped =
      Enum.map(params, fn
        {v, _type} -> v
        v -> v
      end)

    {IO.iodata_to_binary(sql), unwrapped}
  end

  describe "query service scoping and locking" do
    test "get_jobs_query and delete_job_query filter by service by default and honor all_services: true" do
      {sql, params} = Worker.get_jobs_query("job-1", ServiceA) |> to_sql(:all)
      assert sql =~ ~s("service" = $1)
      assert params == ["ServiceA", "job-1"]

      {sql_all, params_all} =
        Worker.get_jobs_query("job-1", ServiceA, all_services: true) |> to_sql(:all)

      refute sql_all =~ ~s("service" =)
      assert params_all == ["job-1"]

      {del_sql, del_params} = Worker.delete_job_query("job-1", ServiceA) |> to_sql(:delete_all)
      assert del_sql =~ ~s("uid" = $1)
      assert del_sql =~ ~s("service" = $2)
      assert del_params == ["job-1", "ServiceA"]

      {del_all_sql, del_all_params} =
        Worker.delete_job_query("job-1", ServiceA, all_services: true) |> to_sql(:delete_all)

      refute del_all_sql =~ ~s("service" =)
      assert del_all_params == ["job-1"]
    end

    test "failed_lock_query scopes service, partition, fire <= now and locks FOR UPDATE SKIP LOCKED" do
      now = ~U[2026-12-12 10:00:00Z]
      state = %{service: "ServiceA", partition: 2}

      {sql, params} = Worker.failed_lock_query("uid-1", state, now) |> to_sql(:all)
      assert sql =~ "FOR UPDATE SKIP LOCKED"
      assert sql =~ ~s("service" = $2)
      assert sql =~ ~s("partition" = $3)
      assert sql =~ ~s("fire" <= $4)
      assert params == ["uid-1", "ServiceA", 2, now]
    end
  end

  describe "cross-service insertion helpers" do
    test "prepare_fields uses target service serializer and partition count" do
      cfg_fn = fn
        Elixir.TargetJsonSvc -> {2, [safe_decode: false, serializer: JsonSer]}
        _ -> nil
      end

      jobs = [
        %{service: CallerEtfSvc, payload: %{a: 1}, partition: 0},
        %{service: TargetJsonSvc, payload: %{"b" => 2}, partition: 1}
      ]

      assert {:ok, [etf_row, json_row]} =
               Worker.prepare_fields(
                 jobs,
                 [],
                 CallerEtfSvc,
                 {4, [safe_decode: false, serializer: nil]},
                 config_fn: cfg_fn
               )

      assert :erlang.binary_to_term(etf_row.payload) == %{a: 1}
      assert Jason.decode!(json_row.payload) == %{"b" => 2}

      # Partition 3 is valid for CallerEtfSvc (4 partitions) but invalid for TargetJsonSvc (2 partitions)
      bad_jobs = [%{service: TargetJsonSvc, payload: %{"b" => 2}, partition: 3}]

      assert {:error, {:invalid_partition, 3}} =
               Worker.prepare_fields(
                 bad_jobs,
                 [],
                 CallerEtfSvc,
                 {4, [safe_decode: false, serializer: nil]},
                 config_fn: cfg_fn
               )
    end

    test "prepare_fields asks for the configuration of each target service once per batch" do
      test = self()

      cfg_fn = fn srv ->
        send(test, {:config, srv})
        # what a service running on another node answers: no serializer
        {1, nil}
      end

      jobs = for n <- 1..50, do: %{service: TargetJsonSvc, payload: n}
      caller = {4, [safe_decode: false, serializer: JsonSer]}

      assert {:ok, rows} =
               Worker.prepare_fields(jobs, [], CallerEtfSvc, caller, config_fn: cfg_fn)

      # the caller has 4 partitions, the target only one
      assert Enum.all?(rows, &(&1.partition == 0))
      assert Jason.decode!(hd(rows).payload) == 1

      assert_received {:config, Elixir.TargetJsonSvc}
      refute_received {:config, _}
    end

    test "wake_targets resolves each job's target service module instead of caller service" do
      fields = [
        %{service: "MallaJobs.Job", partition: 0},
        %{service: "MallaJobs.Worker", partition: 2},
        %{service: "MallaJobs.Worker", partition: 2},
        %{service: "NonexistentModuleXYZ", partition: 1}
      ]

      assert Worker.wake_targets(FallbackSvc, fields) == [
               {MallaJobs.Job, 0},
               {MallaJobs.Worker, 2},
               {FallbackSvc, 1}
             ]
    end
  end
end
