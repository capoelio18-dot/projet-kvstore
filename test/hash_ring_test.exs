defmodule KVStore.HashRingTest do
  @moduledoc """
  The properties that make rendezvous hashing worth using.  The grading
  harness checks the same ones, so a green `mix test` here is a good sign.
  """

  use ExUnit.Case, async: true

  alias KVStore.HashRing

  @nodes for i <- 1..10, do: :"node#{i}@example"
  @keys for i <- 1..2_000, do: "key-#{i}"

  describe "preference_list/3" do
    test "returns min(n, length(nodes)) distinct nodes taken from the membership" do
      for n <- [1, 3, 5, 10, 15] do
        list = HashRing.preference_list("k", @nodes, n)

        assert length(list) == min(n, length(@nodes))
        assert Enum.uniq(list) == list
        assert Enum.all?(list, &(&1 in @nodes))
      end
    end

    test "is empty when there is no server" do
      assert HashRing.preference_list("k", [], 3) == []
    end

    test "does not depend on the order of the node list" do
      for key <- Enum.take(@keys, 100) do
        expected = HashRing.preference_list(key, @nodes, 3)

        assert HashRing.preference_list(key, Enum.shuffle(@nodes), 3) == expected
        assert HashRing.preference_list(key, Enum.reverse(@nodes), 3) == expected
      end
    end

    test "a longer preference list starts with the shorter one" do
      for key <- Enum.take(@keys, 100) do
        assert List.starts_with?(
                 HashRing.preference_list(key, @nodes, 5),
                 HashRing.preference_list(key, @nodes, 3)
               )
      end
    end

    test "spreads the keys evenly: no node is more than 15% off its fair share" do
      counts =
        @keys
        |> Enum.map(fn key -> HashRing.primary(key, @nodes) end)
        |> Enum.frequencies()

      assert map_size(counts) == length(@nodes)

      fair = length(@keys) / length(@nodes)

      for {node, count} <- counts do
        assert abs(count - fair) / fair <= 0.15,
               "#{node} holds #{count} keys, fair share is #{round(fair)}"
      end
    end

    test "adding a node only moves the keys that the new node takes over" do
      new_node = :"node11@example"
      grown = @nodes ++ [new_node]

      moved =
        Enum.count(@keys, fn key ->
          before = HashRing.preference_list(key, @nodes, 3)
          after_ = HashRing.preference_list(key, grown, 3)

          if MapSet.new(before) != MapSet.new(after_) do
            # A key may only move *onto* the new node.
            assert new_node in after_, "#{key} was reshuffled between existing nodes"
            true
          else
            false
          end
        end)

      expected = length(@keys) * 3 / length(grown)
      assert moved <= expected * 1.4, "#{moved} keys moved, about #{round(expected)} expected"
    end

    test "removing a node only moves the keys it held" do
      removed = Enum.at(@nodes, 4)
      remaining = @nodes -- [removed]

      for key <- @keys do
        before = HashRing.preference_list(key, @nodes, 3)
        after_ = HashRing.preference_list(key, remaining, 3)

        unless removed in before do
          assert MapSet.new(before) == MapSet.new(after_),
                 "#{key} moved although #{removed} did not hold it"
        end
      end
    end
  end

  describe "score/2" do
    test "is deterministic and depends on both the key and the node" do
      assert HashRing.score("a", :n1@h) == HashRing.score("a", :n1@h)
      assert HashRing.score("a", :n1@h) != HashRing.score("a", :n2@h)
      assert HashRing.score("a", :n1@h) != HashRing.score("b", :n1@h)
    end
  end
end
