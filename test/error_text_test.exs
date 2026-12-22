defmodule MallaJobs.ErrorTextTest do
  use ExUnit.Case, async: true

  alias MallaJobs.{ErrorText, Job, Worker}

  @secret "123-45-6789"

  defmodule Leaky do
    def jobs_process(%Job{type: type, payload: payload}), do: act(type, payload)

    defp act("clause", payload), do: only_integer(payload)
    defp act("match", payload), do: :ok = Function.identity(payload)
    defp act("key", payload), do: Map.fetch!(payload, :missing)

    defp act("case", payload),
      do:
        (case(payload) do
           :never -> :done
         end)

    defp act("protocol", payload), do: Enum.count({payload})
    defp act("throw", payload), do: throw({:bad, payload})
    defp act("exit", payload), do: exit({:bad, payload})
    defp act("died", payload), do: Process.exit(self(), {:bad, payload}) && Process.sleep(1_000)

    defp act("call", payload) do
      pid = spawn(fn -> Process.sleep(:infinity) end)
      GenServer.call(pid, {:store, payload}, 10)
    end

    defp only_integer(n) when is_integer(n), do: :done
  end

  for type <- ~w(clause match key case protocol throw exit died call) do
    test "safe_call/3 leaves the payload out of the text of a failure: #{type}" do
      job = %Job{uid: "u", type: unquote(type), payload: %{ssn: @secret}}
      assert {:exception, text} = Worker.safe_call(Leaky, job, 2_000)
      refute text =~ @secret
      assert text =~ "jobs_process"
    end
  end

  test "keeps what helps to find the failure" do
    job = %Job{uid: "u", type: "clause", payload: @secret}
    assert {:exception, text} = Worker.safe_call(Leaky, job, 2_000)
    assert text =~ "FunctionClauseError"
    assert text =~ "only_integer/1"

    assert ErrorText.exit_reason({:timeout, {GenServer, :call, [self(), @secret, 10]}}) ==
             ":timeout in GenServer.call/3"

    assert ErrorText.exit_reason({{:badmatch, @secret}, [{Mod, :fun, [@secret], []}]}) ==
             ~s[** (MatchError) no match of right hand side value: "..."]

    anon = fn -> :ok end
    anon_exit = ErrorText.exit_reason({{:badmatch, @secret}, [{anon, [@secret], []}]})
    assert anon_exit == ~s[** (MatchError) no match of right hand side value: "..."]
    refute anon_exit =~ @secret
  end

  # what Elixir, Erlang, and the libraries write in their own messages
  for {name, fun} <- [
        date: quote(do: &Date.from_iso8601!/1),
        duration: quote(do: &Duration.new!([{Function.identity(:day), &1}])),
        keyword: quote(do: &Keyword.validate!([a: &1], [:b])),
        access: quote(do: &Access.get([1], &1)),
        list: quote(do: &List.to_string([&1, {&1}])),
        concat: quote(do: &("a" <> Function.identity({&1}))),
        binary: quote(do: &<<Function.identity(&1)::integer>>),
        arithmetic: quote(do: &(1 + Function.identity(&1))),
        apply: quote(do: &apply(Function.identity(&1), :foo, [])),
        integer: quote(do: &String.to_integer/1),
        decimal: quote(do: &Decimal.new/1),
        uuid_cast: quote(do: &Ecto.UUID.cast!/1),
        uuid_dump: quote(do: &Ecto.UUID.dump!/1),
        json: quote(do: &Jason.decode!/1)
      ] do
    test "leaves the value out of an error of the runtime or a library: #{name}" do
      fun = unquote(fun)

      # not a date, a number, nor anything else these functions take
      result =
        try do
          {:no_error, fun.(Function.identity("1950-13-01"))}
        catch
          :error, reason -> {:failed, ErrorText.format(:error, reason, __STACKTRACE__)}
        end

      assert {:failed, text} = result
      refute text =~ "1950"
      assert text =~ "Error)"
    end
  end

  defmodule Own do
    defexception [:message]

    def jobs_process(%Job{type: "runtime"}), do: raise("own message")
    def jobs_process(%Job{type: "argument"}), do: raise(ArgumentError, "own message")
    def jobs_process(%Job{type: "exception"}), do: raise(__MODULE__, message: "own message")
    def jobs_process(%Job{type: "nested"}), do: Enum.each([1], fn _ -> raise "own message" end)
  end

  for type <- ~w(runtime argument exception nested) do
    test "keeps the message that the application writes: #{type}" do
      job = %Job{uid: "u", type: unquote(type), payload: @secret}
      assert {:exception, text} = Worker.safe_call(Own, job, 2_000)
      assert text =~ "own message"
    end
  end

  test "tells that the repo is not running" do
    text =
      try do
        Ecto.Adapter.lookup_meta(MyApp.StoppedRepo)
      rescue
        e -> ErrorText.banner(:error, e, __STACKTRACE__)
      end

    assert text =~ "could not lookup Ecto repo MyApp.StoppedRepo because it was not started"
  end

  test "keeps the fixed text of an arithmetic error" do
    assert ErrorText.banner(:error, :badarith) ==
             "** (ArithmeticError) bad argument in arithmetic expression"
  end

  test "leaves out a message whose origin is not known" do
    assert ErrorText.banner(:error, %RuntimeError{message: @secret}) ==
             "** (RuntimeError) (message omitted, it may quote data)"
  end

  test "shape/1 keeps atoms and structure only" do
    assert ErrorText.shape(:whatever) == ":whatever"
    assert ErrorText.shape({:error, @secret}) == ~s({:error, "..."})

    assert ErrorText.shape({:error, {:http, 500, %{a: 1}}}) ==
             "{:error, {:http, <number>, %{...}}}"

    assert ErrorText.shape([@secret]) == "[...]"
    assert ErrorText.shape(%Job{payload: @secret}) == "%MallaJobs.Job{...}"
  end

  test "database errors keep the code and names but not the values" do
    error = %Postgrex.Error{
      postgres: %{
        code: :unique_violation,
        pg_code: "23505",
        message: "duplicate key value violates unique constraint",
        detail: "Key (ssn)=(#{@secret}) already exists.",
        table: "people",
        constraint: "people_ssn_index"
      }
    }

    assert ErrorText.banner(:error, error) ==
             "** (Postgrex.Error) PostgreSQL error 23505 (unique_violation) table: people constraint: people_ssn_index"
  end
end
