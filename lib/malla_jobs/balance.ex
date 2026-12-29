defmodule MallaJobs.Balance do
  @moduledoc false
  # How the nodes of a service divide its work: which partitions should change node, so that every node masters its share.
  #
  # `moves/3`: every master works it out on its own and only acts on its own partition, so all of them
  # must reach the same answer from the same data: nothing here depends on the order of the
  # arguments or on the node that asks.

  @doc false
  # `nodes` are the ones that can serve every partition, and `masters` says where each
  # partition is now. Returns the partitions to move and their new node; the others stay.
  #
  # Partitions on other nodes (an older version, `rebalance: false`) do not count.
  @spec moves(term(), [node()], %{non_neg_integer() => node()}) ::
          %{non_neg_integer() => node()}
  def moves(_service, [], _masters), do: %{}

  def moves(service, nodes, masters) do
    nodes = nodes |> Enum.uniq() |> Enum.sort()
    owned = Map.new(nodes, &{&1, []})

    owned =
      masters
      |> Enum.sort(:desc)
      |> Enum.reduce(owned, fn {partition, node}, owned ->
        if is_map_key(owned, node),
          do: Map.update!(owned, node, &[partition | &1]),
          else: owned
      end)

    total = owned |> Map.values() |> Enum.map(&length/1) |> Enum.sum()
    shares = shares(service, nodes, total)

    surplus = Enum.flat_map(nodes, fn node -> Enum.drop(owned[node], shares[node]) end)

    room =
      Enum.flat_map(nodes, fn node ->
        List.duplicate(node, max(shares[node] - length(owned[node]), 0))
      end)

    surplus |> Enum.zip(room) |> Map.new()
  end

  @doc false
  # The part of `count` for this node. Every node works out its own, and all add up to `count`.
  @spec share(term(), [node()], non_neg_integer(), node()) :: non_neg_integer()
  def share(key, nodes, count, node \\ node()),
    do: key |> shares(Enum.uniq(nodes), count) |> Map.fetch!(node)

  # What does not divide evenly goes by the names of the service and the node, so the
  # services with a single partition do not all end up on the same node.
  defp shares(key, nodes, total) do
    count = length(nodes)
    base = div(total, count)
    extra = rem(total, count)

    nodes
    |> Enum.sort_by(&{:erlang.phash2({key, &1}), &1})
    |> Enum.with_index()
    |> Map.new(fn {node, pos} -> {node, if(pos < extra, do: base + 1, else: base)} end)
  end
end
