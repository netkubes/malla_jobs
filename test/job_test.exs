defmodule MallaJobs.JobTest do
  use ExUnit.Case, async: true

  alias MallaJobs.Job

  defp req(n \\ 0), do: %{service: MallaJobs.JobTest, payload: n}

  test "uids are unique across sets made in parallel" do
    uids =
      1..50
      |> Task.async_stream(fn _ -> Job.make_jobs(Enum.map(1..100, &req/1)) end,
        max_concurrency: 50
      )
      |> Enum.flat_map(fn {:ok, jobs} -> Enum.map(jobs, & &1.uid) end)

    assert length(uids) == 5_000
    assert length(Enum.uniq(uids)) == 5_000
  end

  test "within a set, uids and fire times follow the order of the list" do
    jobs = Job.make_jobs(Enum.map(1..20, &req/1))
    assert Enum.map(jobs, & &1.payload) == Enum.to_list(1..20)

    # same length, so ordering as text is ordering as numbers
    uids = Enum.map(jobs, & &1.uid)
    assert uids == Enum.sort(uids)
    assert uids |> Enum.map(&String.length/1) |> Enum.uniq() |> length() == 1

    fires = Enum.map(jobs, & &1.fire_time)
    assert fires == Enum.sort(fires, DateTime)
    assert length(Enum.uniq(fires)) == 20
  end

  test "a shared fire_time is spread by a microsecond per position" do
    at = ~U[2030-01-01 00:00:00.000000Z]
    jobs = Job.make_jobs(Enum.map(0..2, &Map.put(req(&1), :fire_time, at)))
    assert Enum.map(jobs, & &1.fire_time) == Enum.map(0..2, &DateTime.add(at, &1, :microsecond))

    naive = ~N[2030-01-01 00:00:00.000000]
    [job] = Job.make_jobs(Map.put(req(), :fire_time, naive))
    assert job.fire_time == at
  end

  test "labels and partition options apply to every job" do
    jobs =
      Job.make_jobs([Map.put(req(), :labels, %{"a" => 1}), req()],
        labels: %{"b" => "x"},
        partition: 3
      )

    assert Enum.map(jobs, & &1.labels) == [%{"a" => 1, "b" => "x"}, %{"b" => "x"}]
    assert Enum.map(jobs, & &1.partition) == [3, 3]

    [job] = Job.make_jobs(Map.put(req(), :partition, 1))
    assert job.partition == 1
    [job] = Job.make_jobs(req())
    assert job.partition == nil
  end

  test "a given uid, type and the service name" do
    [job] = Job.make_jobs(%{req() | payload: :p} |> Map.merge(%{uid: "my-uid", type: "t"}))
    assert %Job{uid: "my-uid", type: "t", payload: :p, errors: 0, last_error: nil} = job
    assert job.service == "MallaJobs.JobTest"
  end

  test "Job structs with nil optional fields validate cleanly, including nil payload" do
    struct_job = %Job{service: MallaJobs.JobTest, payload: nil}
    [built] = Job.make_jobs(struct_job)
    assert built.service == "MallaJobs.JobTest"
    assert built.payload == nil
    assert built.partition == nil
    assert is_binary(built.uid)
    assert %DateTime{} = built.fire_time

    assert Job.make_jobs([]) == []
  end

  test "invalid jobs and make_jobs options raise NimbleOptions.ValidationError" do
    assert_raise NimbleOptions.ValidationError, fn -> Job.make_jobs(%{payload: 1}) end
    assert_raise NimbleOptions.ValidationError, fn -> Job.make_jobs(%{service: X}) end

    assert_raise NimbleOptions.ValidationError, fn ->
      Job.make_jobs(Map.put(req(), :partition, -1))
    end

    assert_raise NimbleOptions.ValidationError, fn ->
      Job.make_jobs(req(), partition: -1)
    end

    assert_raise NimbleOptions.ValidationError, fn ->
      Job.make_jobs(req(), labels: :invalid)
    end

    assert_raise NimbleOptions.ValidationError, fn ->
      Job.make_jobs(req(), unknown: true)
    end
  end

  test "rejects nil, boolean, and empty string :service values" do
    for bad <- [nil, "", true, false] do
      assert_raise NimbleOptions.ValidationError, fn ->
        Job.make_jobs(%{service: bad, payload: :x})
      end
    end

    assert_raise NimbleOptions.ValidationError, fn ->
      Job.make_jobs(%Job{payload: :x})
    end
  end

  test "normalizes non-UTC DateTime fire_time values to UTC" do
    madrid =
      DateTime.new!(~D[2026-12-22], ~T[12:00:00], "Etc/UTC")
      |> Map.put(:utc_offset, 3600)
      |> Map.put(:time_zone, "Europe/Madrid")
      |> Map.put(:zone_abbr, "CET")

    [job] = Job.make_jobs(Map.put(req(), :fire_time, madrid))
    assert job.fire_time == ~U[2026-12-22 11:00:00.000000Z]
    assert job.fire_time.time_zone == "Etc/UTC"
  end

  test "default fire_times in a batch share the same truncated second" do
    jobs = Job.make_jobs(Enum.map(1..50, &req/1))
    seconds = Enum.map(jobs, &DateTime.truncate(&1.fire_time, :second))
    assert Enum.uniq(seconds) |> length() == 1
  end

  test "fast path still rejects invalid keys, labels, fire_times, and structs with NimbleOptions.ValidationError" do
    assert_raise NimbleOptions.ValidationError, fn ->
      Job.make_jobs(Map.put(req(), :extra_key, 1))
    end

    assert_raise NimbleOptions.ValidationError, fn ->
      Job.make_jobs(Map.put(req(), :labels, %{1 => "bad_key"}))
    end

    assert_raise NimbleOptions.ValidationError, fn ->
      Job.make_jobs(Map.put(req(), :labels, %{"k" => [1, 2]}))
    end

    assert_raise NimbleOptions.ValidationError, fn ->
      Job.make_jobs(Map.put(req(), :fire_time, "2026-01-01"))
    end

    assert_raise NimbleOptions.ValidationError, fn ->
      Job.make_jobs(%Job{service: MallaJobs.JobTest, payload: 1, labels: %{"k" => %{}}})
    end

    assert_raise NimbleOptions.ValidationError, fn ->
      Job.make_jobs(req(), labels: %{"k" => {:bad, :val}})
    end
  end
end
