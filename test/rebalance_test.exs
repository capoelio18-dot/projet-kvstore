defmodule KVStore.RebalanceTest do
  @moduledoc """
  Rebalancing on a single node.  **Version 3.**

  With one node in both views there is nobody to copy *to*, which is what
  makes the local half of the rule easy to test on its own: the node is the
  owner of everything it holds, so it must keep the keys it is still a replica
  of and forget the others.

  The other half -- copying to the new replicas -- needs a real cluster; use
  `./scripts/demo.sh` and the recipes in chapter 5 for that.
  """

  use ExUnit.Case, async: false

  alias KVStore.{HashRing, Rebalance, Server}

  setup do
    Application.put_env(:kvstore, :replication_factor, 3)
    start_supervised!({Task.Supervisor, name: KVStore.TaskSupervisor})
    start_supervised!(Server)
    :ok
  end

  test "a node that stays the only member keeps everything" do
    :ok = Server.merge(node(), for(i <- 1..50, do: {"k#{i}", i}))
    :ok = Rebalance.run([node()], [node()])
    assert length(Server.local_keys()) == 50
  end

  test "a node drops the keys it is no longer a replica of" do
    others = [:a@host, :b@host, :c@host, :d@host]
    keys = for i <- 1..200, do: "k#{i}"
    :ok = Server.merge(node(), Enum.map(keys, &{&1, &1}))

    # Pretend the cluster grew from "just me" to five nodes.  Only the keys
    # whose preference list still contains me may stay.
    :ok = Rebalance.run([node()], Enum.sort([node() | others]))

    expected =
      Enum.filter(keys, fn key ->
        node() in HashRing.preference_list(key, Enum.sort([node() | others]), 3)
      end)

    assert Enum.sort(Server.local_keys()) == Enum.sort(expected)

    # ... and that is a real reduction, not a no-op.
    assert length(expected) < length(keys)
    assert length(expected) > 0
  end

  test "keys are untouched when the membership does not really change" do
    :ok = Server.merge(node(), [{"a", 1}, {"b", 2}])
    :ok = Rebalance.run([node()], [node()])
    assert Enum.sort(Server.local_entries()) == [{"a", 1}, {"b", 2}]
  end
end
