defmodule KVStore.Router do
  @moduledoc """
  The entry point for clients, running on the router node.

  The router owns no data.  For every request it

    1. asks `KVStore.Membership` which servers are alive,
    2. asks `KVStore.HashRing` which of them should hold the key,
    3. forwards the request to those nodes and combines the answers.

  ## TODO

  * **version 1** -- `put/2`, `get/1`, `delete/1` and `keys/0`.  With
    `replication_factor: 1` there is a single copy of each key, so every
    request goes to exactly one server: the primary.
  * **version 2** -- the same four functions, now that `replicas/1` returns
    three nodes instead of one.  Where does a write go?  Where does a read go
    when a replica is down?
  """

  alias KVStore.{HashRing, Membership, Server}

  @type key :: term()
  @type value :: term()

  @doc "Stores `value` under `key`."
  @spec put(key(), value()) :: :ok | {:error, term()}
  def put(_key, _value) do
    # TODO (version 1): send the value to the node responsible for the key.
    # TODO (version 2): send it to all N replicas.
    {:error, :not_implemented}
  end

  @doc "Reads `key`."
  @spec get(key()) :: {:ok, value()} | {:error, :not_found | term()}
  def get(_key) do
    # TODO (version 1): read from the node responsible for the key.
    # TODO (version 2): if that node does not answer, try the next replica.
    {:error, :not_implemented}
  end

  @doc "Removes `key`.  Succeeds whether or not the key existed."
  @spec delete(key()) :: :ok | {:error, term()}
  def delete(_key) do
    # TODO (version 1), then version 2 like put/2.
    {:error, :not_implemented}
  end

  @doc """
  Every key currently stored in the cluster, each one once, sorted.

  Hint: `:erpc.multicall(nodes, module, function, args, timeout)` runs the same
  call on many nodes in parallel and returns one `{:ok, result}` or
  `{:error, reason}` per node.  It never raises, which is what you want when
  talking to a cluster where a node might be missing.
  """
  @spec keys() :: {:ok, [key()]} | {:error, term()}
  def keys do
    # TODO (version 1)
    {:error, :not_implemented}
  end

  @doc "The nodes that should hold `key`, most preferred first."
  @spec replicas(key()) :: [node()]
  def replicas(key), do: HashRing.preference_list(key, Membership.servers(), KVStore.rf())

  @doc "The live server nodes, as seen by this router."
  @spec servers() :: [node()]
  defdelegate servers(), to: Membership

  @doc "Per-node summary of the cluster; handy from a remote shell."
  @spec info() :: map()
  def info do
    nodes = Membership.servers()

    per_node =
      nodes
      |> :erpc.multicall(Server, :info, [], KVStore.request_timeout())
      |> Enum.zip(nodes)
      |> Map.new(fn
        {{:ok, info}, node} -> {node, info}
        {other, node} -> {node, other}
      end)

    %{router: node(), servers: nodes, replication_factor: KVStore.rf(), nodes: per_node}
  end
end
