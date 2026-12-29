defmodule MallaJobs.RateLimiter do
  @moduledoc """
  Token buckets, one per job type, consulted by each partition worker before
  running a job (`:rates` configuration of `MallaJobs`).

  A type configured as `{count, per}` holds at most `count` tokens and refills them
  evenly over `per`: it can burst `count` jobs after a quiet period and then run one
  every `per / count` milliseconds. Types without an entry are unlimited.

  `per` may be `:second`, `:minute`, `:hour`, or a positive integer in milliseconds.
  Buckets are pure and stored in the partition worker's state, so cluster-wide
  throughput is `partitions * count` per period.
  """

  defstruct rates: %{}, buckets: %{}

  @typedoc "Period of a rate: a unit, or milliseconds"
  @type per :: :second | :minute | :hour | pos_integer()
  @typedoc "Limits by job type (`nil` for the jobs without one): at most `count` jobs per `per`"
  @type rates :: %{optional(String.t() | nil) => {pos_integer(), per()}}
  @typedoc false
  @type t :: %__MODULE__{
          rates: %{optional(String.t() | nil) => {pos_integer(), pos_integer()}},
          buckets: map()
        }

  # Builds a rate limiter for `rates` with every bucket initially full.
  @doc false
  @spec new(rates()) :: t()
  def new(rates \\ %{}) do
    rates = Map.new(rates, fn {type, {count, per}} -> {type, {count, per_ms(per)}} end)
    %__MODULE__{rates: rates}
  end

  # Validates a `rates` map specification.
  @doc false
  @spec validate(term()) :: :ok | {:error, String.t()}
  def validate(rates) when is_map(rates) do
    Enum.find_value(rates, :ok, fn
      {type, {count, per}}
      when (is_binary(type) or is_nil(type)) and is_integer(count) and count > 0 ->
        if valid_per?(per), do: nil, else: {:error, "invalid period for #{inspect(type)}"}

      {type, _} ->
        {:error, "invalid rate for #{inspect(type)}"}
    end)
  end

  def validate(_), do: {:error, "rates must be a map"}

  # Returns `true` if `type` has a configured rate limit.
  @doc false
  @spec limited?(t(), String.t() | nil) :: boolean()
  def limited?(%__MODULE__{rates: rates}, type), do: Map.has_key?(rates, type)

  # Takes a token for `type` at `now` (monotonic milliseconds).
  #
  # Returns `{:ok, limiter}` when a token is available or `type` is unlimited, or
  # `:wait` when the bucket currently has fewer than `1` token.
  @doc false
  @spec take(t(), String.t() | nil, integer()) :: {:ok, t()} | :wait
  def take(%__MODULE__{rates: rates, buckets: buckets} = limiter, type, now) do
    case Map.fetch(rates, type) do
      :error ->
        {:ok, limiter}

      {:ok, rate} ->
        tokens = tokens(limiter, type, rate, now)

        if tokens >= 1 do
          at =
            case Map.fetch(buckets, type) do
              {:ok, {_, prev_at}} -> max(now, prev_at)
              :error -> now
            end

          {:ok, put_in(limiter.buckets[type], {tokens - 1, at})}
        else
          :wait
        end
    end
  end

  # Returns all rate-limited job types.
  @doc false
  @spec types(t()) :: [String.t() | nil]
  def types(%__MODULE__{rates: rates}), do: Map.keys(rates)

  # Returns all rate-limited types whose bucket is empty at `now`.
  @doc false
  @spec exhausted(t(), integer()) :: [String.t() | nil]
  def exhausted(%__MODULE__{rates: rates} = limiter, now) do
    for {type, rate} <- rates, tokens(limiter, type, rate, now) < 1, do: type
  end

  # Returns the minimum delay in milliseconds until any currently exhausted bucket
  # accumulates at least one token, or `nil` if no bucket is exhausted.
  @doc false
  @spec next_available_in(t(), integer()) :: pos_integer() | nil
  def next_available_in(%__MODULE__{rates: rates} = limiter, now) do
    # a type that is left to other nodes never has a token here
    rates = for {_type, {count, _per}} = rate <- rates, count > 0, do: rate

    Enum.reduce(rates, nil, fn {type, {count, per_ms} = rate}, best ->
      toks = tokens(limiter, type, rate, now)

      if toks < 1 do
        wait_ms = max(1, ceil(Float.round((1 - toks) * per_ms / count, 6)))
        if best == nil or wait_ms < best, do: wait_ms, else: best
      else
        best
      end
    end)
  end

  # Changes the count of every rate, when a partition is shared by more or fewer nodes. The
  # tokens at hand stay, up to the new count; a type that had no part starts with a full one.
  @doc false
  @spec resize(t(), %{optional(String.t() | nil) => non_neg_integer()}, integer()) :: t()
  def resize(%__MODULE__{rates: rates, buckets: buckets} = limiter, counts, now) do
    buckets =
      for {type, _} <- buckets, {count, _} = rate = rates[type], count > 0, into: %{} do
        {type, {min(tokens(limiter, type, rate, now), counts[type]), now}}
      end

    rates = Map.new(rates, fn {type, {_, per}} -> {type, {Map.fetch!(counts, type), per}} end)
    %__MODULE__{limiter | rates: rates, buckets: buckets}
  end

  # The buckets, for a worker on another node: its monotonic clock is not this one, so the
  # time of each bucket goes as its age.
  @doc false
  @spec dump(t(), integer()) :: map()
  def dump(%__MODULE__{buckets: buckets}, now),
    do: Map.new(buckets, fn {type, {tokens, at}} -> {type, {tokens, max(now - at, 0)}} end)

  @doc false
  @spec restore(t(), map(), integer()) :: t()
  def restore(%__MODULE__{rates: rates} = limiter, dumped, now) do
    buckets =
      for {type, {tokens, age}} <- dumped, is_map_key(rates, type), into: %{} do
        {type, {tokens, now - age}}
      end

    %__MODULE__{limiter | buckets: buckets}
  end

  defp tokens(%__MODULE__{buckets: buckets}, type, {count, per_ms}, now) do
    case Map.fetch(buckets, type) do
      :error -> count
      {:ok, {tokens, at}} -> min(count, tokens + max(now - at, 0) * count / per_ms)
    end
  end

  defp valid_per?(per) when per in [:second, :minute, :hour], do: true
  defp valid_per?(per) when is_integer(per) and per > 0, do: true
  defp valid_per?(_), do: false

  defp per_ms(:second), do: 1_000
  defp per_ms(:minute), do: 60_000
  defp per_ms(:hour), do: 3_600_000
  defp per_ms(ms) when is_integer(ms) and ms > 0, do: ms
end
