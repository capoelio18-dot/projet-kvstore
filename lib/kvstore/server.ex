defmodule KVStore.Server do
  @moduledoc """
  The storage server of one node: a `GenServer` whose state is a map from key
  to value, plus the operations that move that data around when the membership
  changes.

  Every function that talks to *another* node takes the target node as its
  first argument: the router and the rebalancer decide **who**, this module
  decides **what**.

  ## TODO

  * **version 1** -- the three `handle_call/3` clauses for `put`, `get` and
    `delete`, and the node-addressed helpers that the router calls.
  * **version 3** -- `merge/2`, `drop/2` and `handoff_all/1`, plus their
    `handle_call/3` clauses.
  """

  use GenServer
  require Logger

  alias KVStore.{Membership, Rebalance}

  @name __MODULE__

  # ------------------------------------------------------------------
  # Node-addressed API -- used by the router and by rebalancing
  # ------------------------------------------------------------------

  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: @name)

  @doc """
  Stores `value` under `key` on `node`.

  Hint: `GenServer.call({KVStore.Server, node}, message, timeout)` sends a
  request to a named process on *another* node -- that is the whole of
  distribution in Erlang.  A remote node may be down, so go through
  `safe_call/2` at the bottom of this file rather than calling directly.
  """
  @spec put(node(), term(), term()) :: :ok | {:error, term()}
  def put(node, key, value) do
    # TODO (version 1)
    _ = {node, key, value}
    {:error, :not_implemented}
  end

  @doc "Reads `key` from `node`."
  @spec get(node(), term()) :: {:ok, term()} | {:error, :not_found | term()}
  def get(node, key) do
    # TODO (version 1)
    _ = {node, key}
    {:error, :not_implemented}
  end

  @doc "Deletes `key` from `node`."
  @spec delete(node(), term()) :: :ok | {:error, term()}
  def delete(node, key) do
    # TODO (version 1)
    _ = {node, key}
    {:error, :not_implemented}
  end

  @doc """
  Stores a batch of `{key, value}` entries on `node`.

  Used by rebalancing and by the hand-off of a node that leaves.  Send one
  message with a thousand entries, never a thousand messages.
  """
  @spec merge(node(), [{term(), term()}]) :: :ok | {:error, term()}
  def merge(node, entries) do
    # TODO (version 3)
    _ = {node, entries}
    {:error, :not_implemented}
  end

  @doc "Makes `node` forget `keys` -- it is no longer one of their replicas."
  @spec drop(node(), [term()]) :: :ok | {:error, term()}
  def drop(node, keys) do
    # TODO (version 3)
    _ = {node, keys}
    {:error, :not_implemented}
  end

  # ------------------------------------------------------------------
  # Local API -- the grading harness calls the first two, do not rename them
  # ------------------------------------------------------------------

  @doc "Every key stored **on this node**.  Never forwards the question."
  @spec local_keys() :: [term()]
  def local_keys, do: GenServer.call(@name, :local_keys)

  @doc "Reads `key` **on this node only**.  Never forwards the request."
  @spec local_fetch(term()) :: {:ok, term()} | :error
  def local_fetch(key), do: GenServer.call(@name, {:local_fetch, key})

  @doc "A snapshot of everything this node stores, used by rebalancing."
  @spec local_entries() :: [{term(), term()}]
  def local_entries, do: GenServer.call(@name, :local_entries)

  @doc "A summary of this node; handy from a remote shell."
  @spec info() :: map()
  def info do
    %{
      node: node(),
      role: Membership.role(),
      servers: Membership.servers(),
      replication_factor: KVStore.rf(),
      keys: length(local_keys())
    }
  end

  @doc """
  Pushes every local key to the nodes that own it once this node is gone.

  `KVStore.Membership.leave/0` calls this *before* announcing the departure,
  so that the data is safe on the other nodes by the time anybody stops
  routing requests here.  Group the entries per target node
  (`KVStore.HashRing.preference_list(key, remaining, KVStore.rf())` tells you
  who they are) and send one `merge/2` per node.
  """
  @spec handoff_all([node()]) :: :ok
  def handoff_all(remaining) do
    # TODO (version 3)
    _ = remaining
    :ok
  end

  # ------------------------------------------------------------------
  # GenServer callbacks
  # ------------------------------------------------------------------

  @impl true
  def init(_opts) do
    Logger.info("storage server ready on #{node()}")
    # The state is simply a map from key to value.
    {:ok, %{data: %{}}}
  end

  @impl true
  def handle_call({:put, _key, _value}, _from, state) do
    # TODO (version 1): store the value, reply :ok
    {:reply, {:error, :not_implemented}, state}
  end

  def handle_call({:get, _key}, _from, state) do
    # TODO (version 1): reply {:ok, value} or {:error, :not_found}
    {:reply, {:error, :not_implemented}, state}
  end

  def handle_call({:delete, _key}, _from, state) do
    # TODO (version 1): remove the key, reply :ok
    # Deleting a key that is not there is :ok, not an error.
    {:reply, {:error, :not_implemented}, state}
  end

  def handle_call({:merge, _entries}, _from, state) do
    # TODO (version 3): add every entry to the local data
    {:reply, {:error, :not_implemented}, state}
  end

  def handle_call({:drop, _keys}, _from, state) do
    # TODO (version 3): remove every key from the local data
    {:reply, {:error, :not_implemented}, state}
  end

  def handle_call(:local_keys, _from, state), do: {:reply, Map.keys(state.data), state}
  def handle_call(:local_entries, _from, state), do: {:reply, Map.to_list(state.data), state}

  def handle_call({:local_fetch, key}, _from, state) do
    {:reply, Map.fetch(state.data, key), state}
  end

  @impl true
  def handle_info({:membership_changed, old, new}, state) do
    Logger.info("membership changed #{inspect(old)} -> #{inspect(new)}, rebalancing")

    # In a task, not here: rebalancing does remote calls, and two servers
    # rebalancing at the same time would call each other and deadlock if each
    # one did it from inside its own `handle_info/2`.  Try it, once, to see.
    Task.Supervisor.start_child(KVStore.TaskSupervisor, fn -> Rebalance.run(old, new) end)

    {:noreply, state}
  end

  def handle_info(_message, state), do: {:noreply, state}

  # ------------------------------------------------------------------
  # Helpers
  # ------------------------------------------------------------------

  @doc """
  A `GenServer.call/3` to a possibly dead node, turned into a tagged tuple
  instead of an exit signal -- a call to a node that is gone does not return
  an error, it kills the calling process.
  """
  @spec safe_call(node(), term()) :: {:ok, term()} | {:error, term()}
  def safe_call(node, message) do
    {:ok, GenServer.call({@name, node}, message, KVStore.request_timeout())}
  catch
    :exit, reason -> {:error, {:node_unavailable, node, reason}}
  end

  # Unwraps what safe_call/2 returns: the server's own reply, or the error.
  @doc false
  def unwrap({:ok, reply}), do: reply
  def unwrap({:error, _} = error), do: error
end
