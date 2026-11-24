defmodule KVStore do
  @moduledoc """
  A distributed key-value store built on rendezvous hashing.

  This is the project template.  The scaffolding is in place; the interesting
  functions are marked `TODO` and are yours to write.

      client ---> router node ---> server nodes
                  (KVStore.Router)  (KVStore.Server)

  * `KVStore.HashRing` -- rendezvous hashing: which nodes should hold a key.
    **[version 1]**
  * `KVStore.Server` -- stores the data of one node, and moves it around when
    the membership changes. **[versions 1 and 3]**
  * `KVStore.Router` -- the client-facing dispatcher. **[versions 1 and 2]**
  * `KVStore.Rebalance` -- what to copy and what to drop after a membership
    change. **[version 3]**
  * `KVStore.Membership` -- who is in the cluster. **[given to you, complete]**
  * `KVStore.Client` -- client library and functional smoke test. **[given]**

  Start with `instructions/03-version-1.md`.
  """

  alias KVStore.Router

  @doc "Replication factor N (number of copies of each key).  1 in version 1."
  @spec rf() :: pos_integer()
  def rf, do: Application.get_env(:kvstore, :replication_factor, 1)

  @doc "Timeout of a single remote request, in milliseconds."
  @spec request_timeout() :: timeout()
  def request_timeout, do: Application.get_env(:kvstore, :request_timeout, 5_000)

  defdelegate put(key, value), to: Router
  defdelegate get(key), to: Router
  defdelegate delete(key), to: Router
  defdelegate keys(), to: Router
end
