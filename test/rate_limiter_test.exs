defmodule MallaJobs.RateLimiterTest do
  use ExUnit.Case, async: true

  alias MallaJobs.RateLimiter

  test "a type without an entry is never limited" do
    l = RateLimiter.new(%{"a" => {1, :second}})
    refute RateLimiter.limited?(l, "b")
    refute RateLimiter.limited?(l, nil)

    l =
      Enum.reduce(1..1000, l, fn _, l ->
        {:ok, l} = RateLimiter.take(l, "b", 0)
        l
      end)

    assert RateLimiter.exhausted(l, 0) == []
  end

  test "a full bucket gives count tokens at once, then waits" do
    l = RateLimiter.new(%{"a" => {5, :minute}})
    assert RateLimiter.limited?(l, "a")

    l =
      Enum.reduce(1..5, l, fn _, l ->
        assert {:ok, l} = RateLimiter.take(l, "a", 1_000)
        l
      end)

    assert RateLimiter.take(l, "a", 1_000) == :wait
    assert RateLimiter.exhausted(l, 1_000) == ["a"]
  end

  test "tokens come back evenly over the period, never above count" do
    l = RateLimiter.new(%{"a" => {2, 1_000}})
    {:ok, l} = RateLimiter.take(l, "a", 0)
    {:ok, l} = RateLimiter.take(l, "a", 0)
    assert RateLimiter.take(l, "a", 499) == :wait
    assert {:ok, l} = RateLimiter.take(l, "a", 500)
    assert RateLimiter.take(l, "a", 500) == :wait

    # a long quiet period refills only up to count
    l = Enum.reduce(1..2, l, fn _, l -> elem(RateLimiter.take(l, "a", 100_000), 1) end)
    assert RateLimiter.take(l, "a", 100_000) == :wait
  end

  test "nil (untyped jobs) can be limited too" do
    l = RateLimiter.new(%{nil => {1, :hour}})
    assert {:ok, l} = RateLimiter.take(l, nil, 0)
    assert RateLimiter.take(l, nil, 1) == :wait
    assert RateLimiter.exhausted(l, 1) == [nil]
    assert {:ok, _} = RateLimiter.take(l, nil, 3_600_000)
  end

  test "periods" do
    for {per, ms} <- [{:second, 1_000}, {:minute, 60_000}, {:hour, 3_600_000}, {250, 250}] do
      {:ok, l} = RateLimiter.new(%{"a" => {1, per}}) |> RateLimiter.take("a", 0)
      assert RateLimiter.take(l, "a", ms - 1) == :wait
      assert {:ok, _} = RateLimiter.take(l, "a", ms)
    end
  end

  test "a clock going backwards neither takes tokens nor rewinds last timestamp" do
    l = RateLimiter.new(%{"a" => {2, 1_000}})
    {:ok, l} = RateLimiter.take(l, "a", 10_000)
    {:ok, l} = RateLimiter.take(l, "a", 5_000)
    # both tokens spent at 10_000; at 10_250 only 0.5 tokens have refilled
    assert RateLimiter.take(l, "a", 10_250) == :wait
    assert {:ok, _} = RateLimiter.take(l, "a", 10_500)
  end

  test "next_available_in returns minimum wait across exhausted buckets" do
    l = RateLimiter.new(%{"fast" => {1, 200}, "slow" => {1, 1_000}})
    assert RateLimiter.next_available_in(l, 0) == nil

    {:ok, l} = RateLimiter.take(l, "slow", 0)
    assert RateLimiter.next_available_in(l, 0) == 1_000
    assert RateLimiter.next_available_in(l, 250) == 750

    {:ok, l} = RateLimiter.take(l, "fast", 250)
    assert RateLimiter.next_available_in(l, 250) == 200
    assert RateLimiter.next_available_in(l, 449) == 1
    assert RateLimiter.next_available_in(l, 450) == 550
  end

  test "validate" do
    assert RateLimiter.validate(%{}) == :ok
    assert RateLimiter.validate(%{"a" => {1, :second}, nil => {3, 500}}) == :ok
    assert {:error, _} = RateLimiter.validate(%{"a" => {0, :second}})
    assert {:error, _} = RateLimiter.validate(%{"a" => {1, :day}})
    assert {:error, _} = RateLimiter.validate(%{"a" => {1, 0}})
    assert {:error, _} = RateLimiter.validate(%{a: {1, :second}})
    assert {:error, _} = RateLimiter.validate(%{"a" => 5})
    assert {:error, _} = RateLimiter.validate([{"a", {1, :second}}])
  end
end
