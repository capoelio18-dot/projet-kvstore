defmodule KVStore.HashRing do
  @moduledoc """
  Rendezvous hashing (a.k.a. Highest Random Weight, HRW).

  For a key `k` and a set of nodes `S`, give every node `n` in `S` a *score*
  `w(k, n)` computed from a hash of the pair `{k, n}`, then rank the nodes by
  decreasing score.  The first `N` nodes of that ranking are the *preference
  list* of `k`: the nodes that must hold a copy of it.

  Everything the rest of the system does follows from this one idea, so make
  sure you get it right -- `mix test test/hash_ring_test.exs` checks the
  properties that matter.

  ## TODO (version 1)

  Implement `score/2` and `preference_list/3`.
  """

  @type key :: term()
  @type score :: non_neg_integer()

  @doc """
  The weight of `node` for `key`.

  Requirements:

    * it must depend on **both** the key and the node;
    * it must be identical on every node of the cluster and across restarts,
      so no `:erlang.unique_integer/0`, no timestamps, no process state;
    * it must be well spread over its output range, otherwise the keys will
      not be balanced.

  Hint: `:crypto.hash(:sha256, :erlang.term_to_binary({key, node}))` gives you
  32 well mixed bytes; turn the first 8 of them into an integer with a binary
  pattern match such as `<<weight::unsigned-integer-size(64), _::binary>> = ...`.
  """
  @spec score(key(), node()) :: score()
  def score(_key, _node) do
    # TODO: implement me.  Giving every node the same score is what makes the
    # placeholder below put every key on the same node.
    0
  end

  @doc """
  The `n` highest scoring nodes for `key`, in decreasing score order.

  Requirements:

    * returns at most `n` nodes, and exactly `min(n, length(nodes))` of them;
    * the result must not depend on the order of `nodes`;
    * `preference_list(k, nodes, 5)` must start with `preference_list(k, nodes, 3)`;
    * ties must be broken deterministically (by node name, for instance).

  Hint: `Enum.sort_by/2` with `{-score(key, node), node}` sorts by decreasing
  score with a deterministic tie-break, and `Enum.take/2` finishes the job.
  """
  @spec preference_list(key(), [node()], pos_integer()) :: [node()]
  def preference_list(_key, nodes, n) do
    # TODO: implement me.
    #
    # This placeholder is a *correct* placement -- it always returns the same
    # nodes for the same membership -- but a useless one: it ignores the key,
    # so every key lands on the same node, and changing the membership moves
    # everything.  Replace it with the ranking described above.
    nodes |> Enum.sort() |> Enum.take(n)
  end

  @doc """
  The node responsible for `key`: the head of its preference list.

  This node is the *primary* (or coordinator) of the key.  In version 1 it is
  the only node that stores it.
  """
  @spec primary(key(), [node()]) :: node() | nil
  def primary(key, nodes) do
    case preference_list(key, nodes, 1) do
      [node] -> node
      [] -> nil
    end
  end

  @doc "True when `node` must hold a copy of `key`."
  @spec replica?(node(), key(), [node()], pos_integer()) :: boolean()
  def replica?(node, key, nodes, n), do: node in preference_list(key, nodes, n)
end
