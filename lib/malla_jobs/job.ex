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
    opts = NimbleOptions.validate!(opts, @make_jobs_opts_schema)
    jobs = parse!(jobs)
    time = System.os_time(:microsecond)
    # Start default fire_time at the current second so batches stay in the same
    # second after truncation to PostgreSQL utc_datetime (uid keeps the list order).
    fire_base = div(time, 1_000_000) * 1_000_000
    # Keep random offset within the microsecond's 1,000,000-slot window so large
    # batches do not carry into the next microsecond's UID space.
    max_rand = max(0, 999_999 - length(jobs))
    id = time * 1_000_000 + Enum.random(0..max_rand)
    do_make_jobs(jobs, id, fire_base, opts, 0, [])
  end

  def make_jobs(job, opts), do: make_jobs([job], opts)

  defp do_make_jobs([], _id, _fire_base, _opts, _pos, acc), do: Enum.reverse(acc)

  defp do_make_jobs([job | rest], id, fire_base, opts, pos, acc) do
    fire =
      case job[:fire_time] do
        nil ->
          DateTime.from_unix!(fire_base + pos, :microsecond)

        fire_time when is_struct(fire_time, DateTime) ->
          fire_time |> DateTime.shift_zone!("Etc/UTC") |> DateTime.add(pos, :microsecond)

        fire_time when is_struct(fire_time, NaiveDateTime) ->
          NaiveDateTime.add(fire_time, pos, :microsecond) |> DateTime.from_naive!("Etc/UTC")
      end

    labels =
      case opts[:labels] do
        opts_labels when is_map(opts_labels) -> Map.merge(job[:labels], opts_labels)
        nil -> job[:labels]
      end

    partition =
      case opts[:partition] do
        nil -> job[:partition]
        partition -> partition
      end

    built = %Job{
      uid: Keyword.get(job, :uid, id + pos) |> to_string(),
      service: Malla.get_service_name(job[:service]),
      type: job[:type],
      fire_time: fire,
      partition: partition,
      labels: labels,
      payload: job[:payload],
      errors: 0,
      last_error: nil
    }

    do_make_jobs(rest, id, fire_base, opts, pos + 1, [built | acc])
  end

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
