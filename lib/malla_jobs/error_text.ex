defmodule MallaJobs.ErrorText do
  @moduledoc false
  # Text of a failed job for logs, `last_error`, and `jobs_on_error/3`.
  #
  # Job payloads may hold personal data, and the runtime puts values into its own errors:
  # the arguments of the call in a `FunctionClauseError` stacktrace, the value in a
  # `MatchError`, the request in the exit of a `GenServer.call/3`. Those are replaced by
  # their shape. Any other message is kept only if the code of the application wrote it
  # (`raise "..."` in a handler): the ones of the runtime and of the libraries below may
  # quote data, as `Date.from_iso8601!/1` or a failed `<>` do.

  @max_depth 3
  @max_tuple 8

  @omitted "(message omitted, it may quote data)"

  # applications whose messages are not kept, besides any Erlang module
  @elixir_apps [:elixir, :eex, :ex_unit, :iex, :logger, :mix]
  @library_apps [
    :db_connection,
    :decimal,
    :ecto,
    :ecto_sql,
    :jason,
    :malla,
    :nimble_options,
    :postgrex
  ]

  @doc "Like `Exception.format/3`, without values."
  @spec format(Exception.kind(), term(), Exception.stacktrace()) :: String.t()
  def format(kind, reason, stacktrace) do
    case Exception.format_stacktrace(strip_args(stacktrace)) do
      "" -> banner(kind, reason, stacktrace)
      text -> banner(kind, reason, stacktrace) <> "\n" <> text
    end
  end

  @doc "Like `Exception.format_banner/3`, without values."
  @spec banner(Exception.kind(), term(), Exception.stacktrace()) :: String.t()
  def banner(kind, reason, stacktrace \\ [])

  def banner(:error, reason, stacktrace) do
    exception = Exception.normalize(:error, reason, stacktrace)
    own? = is_exception(reason) and written_by_app?(exception, stacktrace)
    "** (#{inspect(exception.__struct__)}) #{message(exception, own?)}"
  end

  def banner(:throw, value, _stacktrace), do: "** (throw) #{shape(value)}"
  def banner(:exit, reason, _stacktrace), do: "** (exit) #{exit_reason(reason)}"
  def banner({:EXIT, _pid}, reason, _stacktrace), do: "** (EXIT) #{exit_reason(reason)}"

  # An error that is not an exception yet comes from the runtime, whatever the module: a
  # failed `<>` is reported in the function that has it. An exception was raised by the
  # module on top of the stacktrace; without one, nobody knows.
  defp written_by_app?(%struct{}, [entry | _]) do
    raised_in = entry_module(entry)

    match?("Elixir." <> _, Atom.to_string(raised_in)) and
      app(raised_in) not in @elixir_apps and app(raised_in) not in @library_apps and
      app(struct) not in @library_apps
  end

  defp written_by_app?(_exception, _stacktrace), do: false

  defp entry_module({mod, _fun, _args, _loc}), do: mod
  defp entry_module({fun, _args, _loc}), do: fun |> Function.info(:module) |> elem(1)

  # `nil` for a module of no application, as those of scripts and tests
  defp app(mod) do
    case :application.get_application(mod) do
      {:ok, app} -> app
      :undefined -> nil
    end
  end

  @doc "Text of an exit reason, without values."
  @spec exit_reason(term()) :: String.t()
  def exit_reason({%{__exception__: true} = exception, stack}) when is_list(stack),
    do: banner(:error, exception, stack)

  def exit_reason({reason, {mod, fun, args}})
      when is_atom(mod) and is_atom(fun) and is_list(args),
      do: "#{exit_reason(reason)} in #{Exception.format_mfa(mod, fun, length(args))}"

  def exit_reason({reason, [{mod, fun, _args, loc} | _] = stack})
      when is_atom(mod) and is_atom(fun) and is_list(loc),
      do: banner(:error, reason, stack)

  def exit_reason({reason, [{fun, _args, loc} | _] = stack})
      when is_function(fun) and is_list(loc),
      do: banner(:error, reason, stack)

  def exit_reason(reason), do: shape(reason)

  @doc "Describes a term keeping its atoms and structure, but no strings, numbers, or contents."
  @spec shape(term()) :: String.t()
  def shape(term), do: shape(term, @max_depth)

  defp shape(term, _depth) when is_atom(term), do: inspect(term)
  defp shape(term, _depth) when is_binary(term), do: "\"...\""
  defp shape(term, _depth) when is_bitstring(term), do: "<<...>>"
  defp shape(term, _depth) when is_number(term), do: "<number>"
  defp shape([], _depth), do: "[]"
  defp shape(term, _depth) when is_list(term), do: "[...]"
  defp shape(%{__struct__: mod}, _depth) when is_atom(mod), do: "%#{inspect(mod)}{...}"
  defp shape(term, _depth) when is_map(term), do: "%{...}"

  defp shape(term, depth) when is_tuple(term) and depth > 0 and tuple_size(term) <= @max_tuple do
    "{" <> (term |> Tuple.to_list() |> Enum.map_join(", ", &shape(&1, depth - 1))) <> "}"
  end

  defp shape(term, _depth) when is_tuple(term), do: "{...}"
  # pids, references, ports, and functions
  defp shape(term, _depth), do: inspect(term)

  # built here from the safe fields of the exception, or its own message if it is `own?`
  defp message(exception, own?) do
    cond do
      text = message(exception) -> text
      own? -> Exception.message(exception)
      true -> @omitted
    end
  end

  defp message(%MatchError{term: term}), do: "no match of right hand side value: #{shape(term)}"
  defp message(%CaseClauseError{term: term}), do: "no case clause matching: #{shape(term)}"
  defp message(%WithClauseError{term: term}), do: "no with clause matching: #{shape(term)}"
  defp message(%TryClauseError{term: term}), do: "no try clause matching: #{shape(term)}"
  defp message(%BadMapError{term: term}), do: "expected a map, got: #{shape(term)}"
  defp message(%BadFunctionError{term: term}), do: "expected a function, got: #{shape(term)}"
  defp message(%ErlangError{original: original}), do: "Erlang error: #{shape(original)}"

  defp message(%BadBooleanError{operator: operator, term: term}),
    do: "expected a boolean on left-side of \"#{operator}\", got: #{shape(term)}"

  defp message(%BadArityError{function: function, args: args}) when is_list(args),
    do: "#{shape(function)} called with #{length(args)} arguments"

  defp message(%KeyError{key: key, term: term}),
    do: "key #{shape(key)} not found in: #{shape(term)}"

  defp message(%FunctionClauseError{} = exception),
    do: Exception.message(%FunctionClauseError{exception | args: nil, clauses: nil})

  defp message(%Protocol.UndefinedError{protocol: protocol, value: value}),
    do: "protocol #{inspect(protocol)} not implemented for #{shape(value)}"

  defp message(%NimbleOptions.ValidationError{key: key, value: nil} = exception) when key != nil,
    do: Exception.message(exception)

  defp message(%NimbleOptions.ValidationError{key: key}),
    do: "invalid value for option #{shape(key)}"

  defp message(%Ecto.InvalidChangesetError{action: action, changeset: %{errors: errors}}) do
    fields = errors |> Keyword.keys() |> Enum.uniq()
    "could not perform #{inspect(action)} because changeset is invalid: #{inspect(fields)}"
  end

  # the message and the detail of PostgreSQL quote column values
  defp message(%Postgrex.Error{postgres: %{} = info}) do
    where = for key <- [:table, :column, :constraint], v = info[key], do: " #{key}: #{v}"
    "PostgreSQL error #{info[:pg_code]} (#{info[:code]})#{where}"
  end

  defp message(%UndefinedFunctionError{module: mod, function: fun, arity: arity})
       when is_atom(mod) and is_atom(fun) and is_integer(arity),
       do: "function #{Exception.format_mfa(mod, fun, arity)} is undefined"

  defp message(%ArithmeticError{message: "bad argument in arithmetic expression" = text}),
    do: text

  # the repo is not running; the text only has its name
  defp message(%RuntimeError{message: "could not lookup Ecto repo " <> _ = text}), do: text

  # about the connection, not about the data
  defp message(%DBConnection.ConnectionError{} = exception), do: Exception.message(exception)

  defp message(_exception), do: nil

  defp strip_args(stacktrace) do
    Enum.map(stacktrace, fn
      {mod, fun, args, loc} when is_list(args) -> {mod, fun, length(args), loc}
      {fun, args, loc} when is_list(args) -> {fun, length(args), loc}
      entry -> entry
    end)
  end
end
