defmodule KVStore.ServerTest do
  @moduledoc "The storage server on its own, without any cluster."

  use ExUnit.Case, async: false

  alias KVStore.Server

  setup do
    start_supervised!(Server)
    :ok
  end

  describe "version 1" do
    test "a key that was never written is not found" do
      assert Server.local_fetch("nope") == :error
      assert Server.get(node(), "nope") == {:error, :not_found}
    end

    test "put then get" do
      assert :ok = Server.put(node(), "a", "alpha")
      assert Server.local_fetch("a") == {:ok, "alpha"}
      assert Server.get(node(), "a") == {:ok, "alpha"}
    end

    test "put overwrites" do
      assert :ok = Server.put(node(), "a", 1)
      assert :ok = Server.put(node(), "a", 2)
      assert Server.get(node(), "a") == {:ok, 2}
    end

    test "delete removes the key and is idempotent" do
      assert :ok = Server.put(node(), "a", 1)
      assert :ok = Server.delete(node(), "a")
      assert Server.get(node(), "a") == {:error, :not_found}
      assert :ok = Server.delete(node(), "a")
    end

    test "local_keys lists what is stored here" do
      for i <- 1..10, do: :ok = Server.put(node(), "k#{i}", i)
      assert Enum.sort(Server.local_keys()) == Enum.sort(for i <- 1..10, do: "k#{i}")
    end

    test "values may be arbitrary terms" do
      value = %{list: [1, 2, 3], tuple: {:a, "b"}, binary: <<1, 2, 3>>}
      assert :ok = Server.put(node(), {:composite, "key"}, value)
      assert Server.get(node(), {:composite, "key"}) == {:ok, value}
    end
  end

  describe "version 3" do
    test "merge stores a batch of entries" do
      assert :ok = Server.merge(node(), [{"a", 1}, {"b", 2}])
      assert Server.local_fetch("a") == {:ok, 1}
      assert Server.local_fetch("b") == {:ok, 2}
    end

    test "drop forgets a batch of keys" do
      :ok = Server.merge(node(), [{"a", 1}, {"b", 2}, {"c", 3}])
      assert :ok = Server.drop(node(), ["a", "c"])
      assert Enum.sort(Server.local_keys()) == ["b"]
    end

    test "local_entries returns everything stored here" do
      :ok = Server.merge(node(), [{"a", 1}, {"b", 2}])
      assert Enum.sort(Server.local_entries()) == [{"a", 1}, {"b", 2}]
    end

    test "handoff_all pushes every key to its new owners" do
      # With a single node left, every key must be handed to it -- here that
      # node is us, so the data simply stays.
      :ok = Server.merge(node(), [{"a", 1}, {"b", 2}])
      assert :ok = Server.handoff_all([node()])
      assert Enum.sort(Server.local_keys()) == ["a", "b"]
    end
  end
end
