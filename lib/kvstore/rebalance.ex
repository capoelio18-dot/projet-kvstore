defmodule KVStore.Rebalance do
  @moduledoc """
  Repairs the placement of the data after a membership change.  **Version 3.**

  `KVStore.Server` runs `run/2` in a task every time
  `KVStore.Membership` reports a change, on every node, with the same `old`
  and `new` views everywhere.  Each node looks only at the keys it stores
  locally and decides what to do with each of them.

  ## The rule

  For a local key `k`:

      old_pref = preference_list(k, old, N)   # everybody in it held k
      new_pref = preference_list(k, new, N)   # everybody in it must hold k
      owner    = the first node of old_pref that is still alive

  `owner` is guaranteed to *have* the key, which is what makes it the right
  node to do the copying -- the new primary may be a node that has just joined
  and has nothing to copy.  If I am `owner`, I

    1. copy the entry to the replicas that are new (`new_pref -- old_pref`),
    2. tell the replicas that are out (`old_pref -- new_pref`) to drop it,
    3. drop it myself if I am no longer a replica.

  If I am not `owner`, I do nothing: `owner` is taking care of it.

  ## Two rules to respect

  * **Copy before you delete.**  A key must never be in flight and absent
    everywhere at the same time.  Step 1 before steps 2 and 3, and wait for
    the copy to be acknowledged.
  * **Batch per target node.**  Build a map `%{node => [entries]}` first and
    send one message per node.  One message per key works for the few hundred
    keys of a demo and falls over at a million.

  ## TODO

  Implement `run/2`.
  """

  alias KVStore.{HashRing, Server}

  @doc "Runs one rebalancing pass.  `old` and `new` are sorted node lists."
  @spec run([node()], [node()]) :: :ok
  def run(old, new) do
    # TODO (version 3)
    #
    # Start from `Server.local_entries()`, work out the three lists above for
    # each entry, and end with `Server.merge/2` and `Server.drop/2` calls.
    _ = {old, new, HashRing, Server}
    :ok
  end
end
