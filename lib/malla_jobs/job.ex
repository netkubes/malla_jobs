defmodule MallaJobs.Job do
  @moduledoc """
  Job struct, specification validation, and batch construction.

  Jobs are submitted as `t:job_req/0` maps (or existing `%MallaJobs.Job{}` structs)
  and validated via `NimbleOptions` before being persisted to `pending_jobs`.

  Within a batch created by `make_jobs/2`, generated UIDs and `fire_time` timestamps
  increase monotonically by one microsecond per element so jobs scheduled in the same
  second preserve their list order when picked up by a worker.
  """

  alias __MODULE__

  @typedoc "Specification map accepted by `make_jobs/2`, `parse!/1`, and insert helpers."
  @type job_req :: %{
          required(:service) => module() | String.t(),
          required(:payload) => any(),
          optional(:type) => String.t() | nil,
          optional(:uid) => String.t(),
          optional(:partition) => non_neg_integer(),
          optional(:labels) => %{
            (atom() | String.t()) => atom() | String.t() | integer() | float()
          },
          optional(:fire_time) => DateTime.t() | NaiveDateTime.t()
        }

  @typedoc "Job struct delivered to `c:MallaJobs.jobs_process/1` and returned by `MallaJobs.Worker.get_job/2`."
  @type t :: %Job{
          uid: String.t() | nil,
          service: module() | String.t() | nil,
          type: String.t() | nil,
          fire_time: DateTime.t() | nil,
          partition: non_neg_integer() | nil,
          labels: map(),
          payload: any(),
          errors: non_neg_integer(),
          last_error: String.t() | nil
        }

  defstruct uid: nil,
            service: nil,
            type: nil,
            fire_time: nil,
            partition: nil,
            labels: %{},
            payload: nil,
            errors: 0,
            last_error: nil

  @type make_jobs_opt :: {:labels, map() | nil} | {:partition, non_neg_integer() | nil}

  @job_schema [
                service: [type: {:custom, __MODULE__, :validate_service, []}, required: true],
                uid: [type: :string],
                payload: [type: :any, required: true],
                partition: [type: :non_neg_integer],
                type: [type: {:or, [:string, nil]}, default: nil],
                labels: [
                  type:
                    {:map, {:or, [:atom, :string]}, {:or, [:string, :integer, :atom, :float]}},
                  default: %{}
                ],
                fire_time: [type: {:or, [{:struct, DateTime}, {:struct, NaiveDateTime}]}]
              ]
              |> NimbleOptions.new!()

  @make_jobs_opts_schema [
                           labels: [
                             type:
                               {:or,
                                [
                                  nil,
                                  {:map, {:or, [:atom, :string]},
                                   {:or, [:string, :integer, :atom, :float]}}
                                ]}
                           ],
                           partition: [type: {:or, [nil, :non_neg_integer]}]
                         ]
                         |> NimbleOptions.new!()

  @optional_nils [:uid, :partition, :labels, :fire_time]

  @doc """
  Generates a list of `%MallaJobs.Job{}` structs from one or more job specifications.

    * If no `:uid` is provided, a unique monotonically sortable UID is generated for each job.
    * If no `:fire_time` is provided, it defaults to the start of the current UTC second plus `1`
      microsecond per element in the list so batches do not split across second boundaries when
      truncated for PostgreSQL. If provided, `%DateTime{}` values are normalized to UTC and `1`
      microsecond per element is added so jobs sharing a `:fire_time` execute in list order.
    * If `:labels` is given in `opts`, it is merged into each job's `:labels`.
    * If `:partition` is given in `opts`, it overrides each job's `:partition` (`nil` if neither is set).
  """
  @spec make_jobs(job_req() | t() | [job_req() | t()], [make_jobs_opt()]) :: [t()]
  def make_jobs(jobs, opts \\ [])

  def make_jobs(jobs, opts) when is_list(jobs) do
    {opt_labels, opt_partition} = validate_make_jobs_opts!(opts)
    time = System.os_time(:microsecond)
    # Start default fire_time at the current second so batches stay in the same
    # second after truncation to PostgreSQL utc_datetime (uid keeps the list order).
    fire_base = div(time, 1_000_000) * 1_000_000
    # Keep random offset within the microsecond's 1,000,000-slot window so large
    # batches do not carry into the next microsecond's UID space.
    max_rand = max(0, 999_999 - length(jobs))
    id = time * 1_000_000 + Enum.random(0..max_rand)
    build_jobs(jobs, id, fire_base, opt_labels, opt_partition, 0, [])
  end

  def make_jobs(job, opts), do: make_jobs([job], opts)

  defp validate_make_jobs_opts!([]), do: {nil, nil}

  defp validate_make_jobs_opts!(opts) do
    if is_list(opts) do
      do_validate_opts(opts, opts, nil, nil)
    else
      NimbleOptions.validate!(opts, @make_jobs_opts_schema)
    end
  end

  defp do_validate_opts([], _orig, labels, partition), do: {labels, partition}

  defp do_validate_opts([{:labels, nil} | rest], orig, _labels, partition),
    do: do_validate_opts(rest, orig, nil, partition)

  defp do_validate_opts([{:labels, labels} | rest], orig, _labels, partition)
       when is_map(labels) do
    if valid_labels?(labels) do
      do_validate_opts(rest, orig, labels, partition)
    else
      fallback_validate_opts!(orig)
    end
  end

  defp do_validate_opts([{:partition, nil} | rest], orig, labels, _partition),
    do: do_validate_opts(rest, orig, labels, nil)

  defp do_validate_opts([{:partition, partition} | rest], orig, labels, _partition)
       when is_integer(partition) and partition >= 0,
       do: do_validate_opts(rest, orig, labels, partition)

  defp do_validate_opts(_other, orig, _labels, _partition), do: fallback_validate_opts!(orig)

  defp fallback_validate_opts!(opts) do
    validated = NimbleOptions.validate!(opts, @make_jobs_opts_schema)
    {validated[:labels], validated[:partition]}
  end

  defp build_jobs([], _id, _fire_base, _opt_labels, _opt_partition, _pos, acc),
    do: Enum.reverse(acc)

  defp build_jobs([job | rest], id, fire_base, opt_labels, opt_partition, pos, acc) do
    built = build_one_job(job, id + pos, fire_base, opt_labels, opt_partition, pos)
    build_jobs(rest, id, fire_base, opt_labels, opt_partition, pos + 1, [built | acc])
  end

  defp build_one_job(%Job{} = job, default_uid, fire_base, opt_labels, opt_partition, pos) do
    service = job.service
    type = job.type
    uid = job.uid
    partition = job.partition
    labels = job.labels
    fire_time = job.fire_time

    if valid_service?(service) and
         (is_nil(type) or is_binary(type)) and
         (is_nil(uid) or is_binary(uid)) and
         (is_nil(partition) or (is_integer(partition) and partition >= 0)) and
         (is_nil(labels) or valid_labels?(labels)) and
         valid_fire_time?(fire_time) do
      final_labels = merge_labels(labels || %{}, opt_labels)
      final_partition = if opt_partition == nil, do: partition, else: opt_partition
      final_uid = if uid == nil, do: Integer.to_string(default_uid), else: uid
      final_fire = resolve_fire_time(fire_time, fire_base, pos)

      %Job{
        uid: final_uid,
        service: Malla.get_service_name(service),
        type: type,
        fire_time: final_fire,
        partition: final_partition,
        labels: final_labels,
        payload: job.payload,
        errors: 0,
        last_error: nil
      }
    else
      build_from_parsed(parse!([job]), default_uid, fire_base, opt_labels, opt_partition, pos)
    end
  end

  defp build_one_job(job, default_uid, fire_base, opt_labels, opt_partition, pos)
       when is_map(job) and not is_struct(job) do
    case job do
      %{service: service, payload: payload} ->
        if valid_service?(service) and valid_job_map?(job) do
          type = Map.get(job, :type)
          uid = Map.get(job, :uid)
          partition = Map.get(job, :partition)
          labels = Map.get(job, :labels, %{})
          fire_time = Map.get(job, :fire_time)

          final_labels = merge_labels(labels, opt_labels)
          final_partition = if opt_partition == nil, do: partition, else: opt_partition
          final_uid = if uid == nil, do: Integer.to_string(default_uid), else: uid
          final_fire = resolve_fire_time(fire_time, fire_base, pos)

          %Job{
            uid: final_uid,
            service: Malla.get_service_name(service),
            type: type,
            fire_time: final_fire,
            partition: final_partition,
            labels: final_labels,
            payload: payload,
            errors: 0,
            last_error: nil
          }
        else
          build_from_parsed(parse!([job]), default_uid, fire_base, opt_labels, opt_partition, pos)
        end

      _ ->
        build_from_parsed(parse!([job]), default_uid, fire_base, opt_labels, opt_partition, pos)
    end
  end

  defp build_one_job(job, default_uid, fire_base, opt_labels, opt_partition, pos) do
    build_from_parsed(parse!([job]), default_uid, fire_base, opt_labels, opt_partition, pos)
  end

  defp build_from_parsed([job], default_uid, fire_base, opt_labels, opt_partition, pos) do
    %Job{
      uid: Keyword.get(job, :uid, default_uid) |> to_string(),
      service: Malla.get_service_name(job[:service]),
      type: job[:type],
      fire_time: resolve_fire_time(job[:fire_time], fire_base, pos),
      partition: if(opt_partition == nil, do: job[:partition], else: opt_partition),
      labels: merge_labels(job[:labels], opt_labels),
      payload: job[:payload],
      errors: 0,
      last_error: nil
    }
  end

  defp valid_job_map?(map) do
    Enum.all?(map, fn
      {:service, v} -> valid_service?(v)
      {:payload, _v} -> true
      {:type, v} -> is_nil(v) or is_binary(v)
      {:uid, v} -> is_binary(v)
      {:partition, v} -> is_integer(v) and v >= 0
      {:labels, v} -> valid_labels?(v)
      {:fire_time, v} -> is_struct(v, DateTime) or is_struct(v, NaiveDateTime)
      _ -> false
    end)
  end

  defp valid_service?(val) when is_atom(val) and val not in [nil, true, false], do: true
  defp valid_service?(val) when is_binary(val) and byte_size(val) > 0, do: true
  defp valid_service?(_), do: false

  defp valid_fire_time?(nil), do: true
  defp valid_fire_time?(%DateTime{}), do: true
  defp valid_fire_time?(%NaiveDateTime{}), do: true
  defp valid_fire_time?(_), do: false

  defp valid_labels?(map) when is_map(map) and map_size(map) == 0 and not is_struct(map),
    do: true

  defp valid_labels?(map) when is_map(map) and not is_struct(map) do
    Enum.all?(map, fn {k, v} ->
      (is_atom(k) or is_binary(k)) and
        (is_binary(v) or is_integer(v) or is_atom(v) or is_float(v))
    end)
  end

  defp valid_labels?(_), do: false

  defp merge_labels(labels, nil), do: labels
  defp merge_labels(labels, opts_labels), do: Map.merge(labels, opts_labels)

  defp resolve_fire_time(nil, fire_base, pos),
    do: DateTime.from_unix!(fire_base + pos, :microsecond)

  defp resolve_fire_time(%DateTime{} = fire_time, _fire_base, pos),
    do: fire_time |> DateTime.shift_zone!("Etc/UTC") |> DateTime.add(pos, :microsecond)

  defp resolve_fire_time(%NaiveDateTime{} = fire_time, _fire_base, pos),
    do: NaiveDateTime.add(fire_time, pos, :microsecond) |> DateTime.from_naive!("Etc/UTC")

  @doc false
  def validate_service(val) when is_atom(val) and val not in [nil, true, false], do: {:ok, val}
  def validate_service(val) when is_binary(val) and byte_size(val) > 0, do: {:ok, val}

  def validate_service(val),
    do:
      {:error, "expected :service to be a module atom or non-empty string, got: #{inspect(val)}"}

  @doc """
  Validates one or more job specifications (`t:job_req/0` or `%MallaJobs.Job{}`).

  Returns a list of validated keyword lists or raises `NimbleOptions.ValidationError`.
  """
  @spec parse!(job_req() | t() | [job_req() | t()]) :: [keyword()]
  def parse!(jobs) when is_list(jobs) do
    for job <- jobs do
      job =
        if is_struct(job, Job) do
          job
          |> Map.take([:service, :uid, :payload, :type, :partition, :labels, :fire_time])
          |> drop_nil_optionals()
        else
          job
        end

      job
      |> Map.to_list()
      |> NimbleOptions.validate!(@job_schema)
    end
  end

  def parse!(job), do: parse!([job])

  defp drop_nil_optionals(map) do
    Enum.reduce(@optional_nils, map, fn key, acc ->
      if Map.get(acc, key) == nil, do: Map.delete(acc, key), else: acc
    end)
  end
end
