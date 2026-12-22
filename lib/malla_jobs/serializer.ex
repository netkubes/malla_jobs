defmodule MallaJobs.Serializer do
  @moduledoc """
  Behaviour for custom job payload serialization.

  By default, `MallaJobs` serializes any Elixir term using `:erlang.term_to_binary/1`
  and deserializes it with `:erlang.binary_to_term/2` and `[:safe]` (or without it when
  `safe_decode: false` is configured).

  To restrict stored payloads to a JSON or schema-driven format instead of ETF,
  implement this behaviour and configure `serializer: MyApp.JsonSerializer` under
  `:malla_jobs`:

      defmodule MyApp.JsonSerializer do
        @behaviour MallaJobs.Serializer

        @impl true
        def encode(term), do: Jason.encode!(term)

        @impl true
        def decode(bin), do: Jason.decode!(bin)
      end

  Exceptions raised in `encode/1` propagate from `MallaJobs.Worker.insert/2` (or fail
  a `{:jobs, ...}` transition); exceptions raised in `decode/1` are recorded on the
  job (`errors`, `last_error`) and handled with the normal error policy.
  """

  @doc "Encodes a job payload term into a binary for PostgreSQL `bytea` storage."
  @callback encode(term()) :: binary()

  @doc "Decodes a stored `bytea` binary back into an Elixir payload term."
  @callback decode(binary()) :: term()
end
