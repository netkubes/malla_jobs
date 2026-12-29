defmodule MallaJobs.BalanceTest do
  use ExUnit.Case, async: true

  alias MallaJobs.{Balance, RateLimiter}

  @nodes [:a@h, :b@h, :c@h]

  defp apply_moves(masters, moves), do: Map.merge(masters, moves)

  defp counts(masters, nodes) do
    freqs = masters |> Map.values() |> Enum.frequencies()
    Enum.map(nodes, &Map.get(freqs, &1, 0))
  end

  test "spreads the partitions that one node took" do
    masters = Map.new(0..11, &{&1, :a@h})
    moves = Balance.moves("svc", @nodes, masters)
    assert map_size(moves) == 8
    assert counts(apply_moves(masters, moves), @nodes) == [4, 4, 4]
  end

  test "any starting point ends balanced, in one step, moving only what is left over" do
    for partitions <- 1..13, count <- 1..5, seed <- 1..10 do
      :rand.seed(:exsss, {partitions, count, seed})
      nodes = Enum.take([:a@h, :b@h, :c@h, :d@h, :e@h], count)
      masters = Map.new(0..(partitions - 1), &{&1, Enum.random(nodes)})
      moves = Balance.moves("svc", nodes, masters)
      moved = apply_moves(masters, moves)

      assert Enum.max(counts(moved, nodes)) - Enum.min(counts(moved, nodes)) <= 1
      assert Balance.moves("svc", nodes, moved) == %{}
      # nobody gives a partition and gets another
      givers = moves |> Map.keys() |> Enum.map(&masters[&1])
      assert givers -- Map.values(moves) == givers
    end
  end

  test "the answer is the same after some of the moves were made" do
    masters = Map.new(0..11, &{&1, :a@h})
    moves = Balance.moves("svc", @nodes, masters)

    for {partition, _} = move <- moves do
      left = Balance.moves("svc", @nodes, apply_moves(masters, Map.new([move])))
      assert Map.keys(left) == Map.keys(moves) -- [partition]
    end
  end

  test "services with one partition do not all go to the same node" do
    owners =
      for i <- 1..60 do
        masters = %{0 => :a@h}
        apply_moves(masters, Balance.moves("svc#{i}", @nodes, masters))[0]
      end

    assert owners |> Enum.uniq() |> Enum.sort() == @nodes
  end

  test "partitions on nodes that do not take part stay there" do
    masters = %{0 => :old@h, 1 => :a@h, 2 => :a@h, 3 => :old@h}
    moves = Balance.moves("svc", [:a@h, :b@h], masters)
    assert [{p, :b@h}] = Map.to_list(moves)
    assert p in [1, 2]
    assert Balance.moves("svc", [], masters) == %{}
  end

  test "the parts of all the nodes add up to the whole" do
    for count <- 1..10, nodes <- [[:a@h], [:a@h, :b@h], @nodes], partition <- 0..5 do
      key = {"svc", partition, :concurrency}
      parts = for node <- nodes, do: Balance.share(key, Enum.shuffle(nodes), count, node)
      assert Enum.sum(parts) == count
      assert Enum.max(parts) - Enum.min(parts) <= 1
    end

    # what does not divide evenly is not always for the same node
    lucky =
      for p <- 0..40, node <- @nodes, Balance.share({"svc", p}, @nodes, 1, node) == 1, do: node

    assert lucky |> Enum.uniq() |> Enum.sort() == @nodes
  end

  test "a rate that is shared keeps its tokens, up to the new count" do
    limiter = RateLimiter.new(%{"a" => {4, 1_000}, nil => {1, 1_000}})
    {:ok, limiter} = RateLimiter.take(limiter, "a", 0)

    shared = RateLimiter.resize(limiter, %{"a" => 2, nil => 0}, 0)
    {:ok, one} = RateLimiter.take(shared, "a", 0)
    {:ok, none} = RateLimiter.take(one, "a", 0)
    assert RateLimiter.take(none, "a", 0) == :wait
    assert RateLimiter.exhausted(none, 0) |> Enum.sort() == Enum.sort(["a", nil])
    # the type left to other nodes never has a token here
    assert RateLimiter.next_available_in(none, 0) == 500
    assert RateLimiter.take(none, nil, 1_000_000) == :wait
    only_nil = RateLimiter.resize(RateLimiter.new(%{nil => {1, 1_000}}), %{nil => 0}, 0)
    assert RateLimiter.next_available_in(only_nil, 0) == nil

    # alone again: no tokens come from nowhere for "a"
    whole = RateLimiter.resize(none, %{"a" => 4, nil => 1}, 0)
    assert RateLimiter.take(whole, "a", 0) == :wait
    assert {:ok, _} = RateLimiter.take(whole, "a", 250)
    assert {:ok, _} = RateLimiter.take(whole, nil, 0)
  end

  test "the buckets of a rate limiter survive the change of clock" do
    limiter = RateLimiter.new(%{"a" => {2, 1_000}})
    {:ok, limiter} = RateLimiter.take(limiter, "a", 5_000)
    {:ok, limiter} = RateLimiter.take(limiter, "a", 5_000)
    dumped = RateLimiter.dump(limiter, 5_100)

    # a clock far behind the first one
    other = RateLimiter.restore(RateLimiter.new(%{"a" => {2, 1_000}}), dumped, -900_000)
    assert RateLimiter.take(other, "a", -900_000) == :wait
    assert {:ok, _} = RateLimiter.take(other, "a", -899_600)
    assert RateLimiter.restore(RateLimiter.new(%{}), dumped, 0).buckets == %{}
  end
end
