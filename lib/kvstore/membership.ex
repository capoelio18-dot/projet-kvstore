defmodule KVStore.Membership do
  @moduledoc """
  Who is in the cluster.  **This module is given to you, complete.**

  Every node of the system -- routers included -- runs one membership process,
  and they all end up with the same set of live server nodes.  That shared
  view is the only thing the cluster has to agree on: once two nodes have the
  same list, `KVStore.HashRing` makes them agree on where every key lives,
  without exchanging another message.

  ## The protocol

  A single message, `{:hello, node, role, reply?}`, plus `{:bye, node}`.

    * `:net_kernel.monitor_nodes/2` delivers `{:nodeup, node, _}` and
      `{:nodedown, node, _}` to this process.  The project assumes accurate
      failure detection, so `:nodedown` means the node really is gone -- there
      are no heartbeats and no suspicion here.
    * On `:nodeup` we send `{:hello, …, reply? = true}` to the new node.  It
      records us and answers with its own hello (`reply? = false`, so the
      exchange stops there).  Two nodes that connect therefore always learn
      about each other, whichever of them opened the connection.
    * Nodes that do not run a membership process at all -- a client, an
      `iex` shell, the grading harness -- simply never answer, and a cast to a
      name that does not exist is silently dropped.  They are connected to the
      cluster without being part of it.
    * `leave/0` hands the local data over first (it calls
      `KVStore.Server.handoff_all/1`), then broadcasts `{:bye, node}`.

  Every change is reported to the local storage server as
  `{:membership_changed, old_servers, new_servers}` -- that message is where
  your version 3 work starts.

  ## Joining is one step, on purpose

  A node that starts up is `:joining`: it says hello to everybody it is
  connected to, collects the answers, and only when it has heard from all of
  them (or after `:join_timeout`) does it declare itself `:ready` and report a
  membership for the first time.

  This matters more than it looks.  Peers answer one at a time, so a node that
  reported every answer as it arrived would walk through `[me]`, `[me, A]`,
  `[me, A, B]`, ... -- and would run a rebalancing pass on each of those
  *half-discovered* views.  Meanwhile the nodes that already know about it are
  copying its share of the data to it.  A rebalance that runs on a partial view
  computes a different preference list than the real one, so the newcomer
  cheerfully copies keys to nodes that the rightful owner has just told to drop
  them -- and the cluster ends up with four copies of those keys instead of
  three.  Collecting the answers first makes that impossible.

  When the node does become ready it reports `old = []`: it has placed no data
  under any earlier view, so it has nothing to move.

  ## What is deliberately missing

  A joining node is announced immediately and receives its data afterwards, so
  there is a short window in which it is the primary for keys it does not hold
  yet.  Reads survive it because `KVStore.Router` falls back to the other
  replicas; writes would not, which is why this project assumes that the
  cluster does not change shape while writes are in flight.
  """

  use GenServer
  require Logger

  @name __MODULE__
  @connect_interval 1_000

  # Local processes told about every membership change, if they are running.
  @listeners [KVStore.Server]

  defmodule State do
    @moduledoc false
    defstruct role: :server,
              status: :joining,
              servers: MapSet.new(),
              pending: MapSet.new(),
              seeds: []
  end

  # ------------------------------------------------------------------
  # Public API
  # ------------------------------------------------------------------

  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: @name)

  @doc """
  The role of this node, `:server` or `:router`.

  A plain function reading the application environment, on purpose: other
  nodes call it while this node is still booting, and a `GenServer.call/2` to
  a process that is still in `init/1` would time out.
  """
  @spec role() :: :server | :router
  def role, do: Application.get_env(:kvstore, :role, :server)

  @doc "The sorted list of live server nodes, as this node sees them."
  @spec servers() :: [node()]
  def servers, do: :persistent_term.get({__MODULE__, :servers}, [])

  @doc "Everything this node knows about the cluster; for humans and tests."
  @spec view() :: map()
  def view, do: GenServer.call(@name, :view)

  @doc """
  Leaves the cluster gracefully.

  Hands every local key over to the nodes that own it once we are gone -- see
  `KVStore.Server.handoff_all/1` -- and only then announces the departure.
  Blocks until the hand-off is finished, so that `leave/0` followed by
  `Application.stop(:kvstore)` never loses data.
  """
  @spec leave(timeout()) :: :ok
  def leave(timeout \\ 60_000), do: GenServer.call(@name, :leave, timeout)

  # ------------------------------------------------------------------
  # GenServer callbacks
  # ------------------------------------------------------------------

  @impl true
  def init(_opts) do
    :net_kernel.monitor_nodes(true, node_type: :visible)

    seeds = Enum.reject(Application.get_env(:kvstore, :servers, []), &(&1 == node()))
    role = role()

    servers = if role == :server, do: MapSet.new([node()]), else: MapSet.new()
    state = %State{role: role, seeds: seeds, servers: servers, status: :joining}
    publish(servers)

    connect_seeds(seeds)
    Process.send_after(self(), :connect, @connect_interval)

    # Nodes we are already connected to will not produce a :nodeup.  We wait
    # for an answer from those of them that actually run a membership process
    # -- a client or the grading harness never answers, and waiting for one
    # would cost us the whole join timeout.
    peers = Enum.filter(Node.list(), &member_node?/1)
    Enum.each(Node.list(), &hello(&1, state, true))

    Process.send_after(self(), :join_timeout, Application.get_env(:kvstore, :join_timeout, 2_000))
    state = %{state | pending: MapSet.new(peers)}
    if MapSet.size(state.pending) == 0, do: send(self(), :ready)

    Logger.info(
      "membership started on #{node()} (#{role}), seeds #{inspect(seeds)}, " <>
        "waiting for #{inspect(Enum.sort(state.pending))}"
    )

    {:ok, state}
  end

  @impl true
  def handle_call(:view, _from, state) do
    view = %{
      node: node(),
      role: state.role,
      status: state.status,
      servers: Enum.sort(state.servers),
      pending: Enum.sort(state.pending)
    }

    {:reply, view, state}
  end

  def handle_call(:leave, _from, %State{role: :server} = state) do
    remaining = state.servers |> MapSet.delete(node()) |> Enum.sort()
    Logger.info("leaving the cluster, handing the data over to #{inspect(remaining)}")

    KVStore.Server.handoff_all(remaining)

    servers = MapSet.delete(state.servers, node())
    state = %{state | servers: servers}

    Enum.each(Node.list(), fn peer -> GenServer.cast({@name, peer}, {:bye, node()}) end)
    publish(servers)
    notify(MapSet.put(servers, node()), servers)

    {:reply, :ok, state}
  end

  def handle_call(:leave, _from, state), do: {:reply, :ok, state}

  @impl true
  def handle_cast({:hello, peer, peer_role, reply?}, state) do
    if reply?, do: hello(peer, state, false)

    state = %{state | pending: MapSet.delete(state.pending, peer)}
    state = if peer_role == :server, do: add(state, peer), else: state

    {:noreply, maybe_ready(state)}
  end

  def handle_cast({:bye, peer}, state), do: {:noreply, remove(state, peer, "left")}

  @impl true
  def handle_info(:connect, state) do
    connect_seeds(state.seeds)
    Process.send_after(self(), :connect, @connect_interval)
    {:noreply, state}
  end

  def handle_info({:nodeup, peer, _info}, state) do
    hello(peer, state, true)
    {:noreply, state}
  end

  def handle_info({:nodedown, peer, _info}, state) do
    state = %{state | pending: MapSet.delete(state.pending, peer)}
    {:noreply, state |> remove(peer, "went down") |> maybe_ready()}
  end

  def handle_info(:ready, state), do: {:noreply, maybe_ready(state)}

  def handle_info(:join_timeout, %State{status: :joining} = state) do
    Logger.warning("join timeout, never heard from #{inspect(Enum.sort(state.pending))}")
    {:noreply, become_ready(%{state | pending: MapSet.new()})}
  end

  def handle_info(:join_timeout, state), do: {:noreply, state}

  def handle_info(_message, state), do: {:noreply, state}

  # ------------------------------------------------------------------
  # Internals
  # ------------------------------------------------------------------

  defp add(state, peer), do: change(state, MapSet.put(state.servers, peer), "#{peer} joined")

  defp remove(state, peer, why) do
    change(state, MapSet.delete(state.servers, peer), "#{peer} #{why}")
  end

  # The one place the view changes.  While we are still joining we keep the
  # new view to ourselves: reporting a half-discovered cluster would make the
  # storage server rebalance against a preference list that is not the real
  # one.  See the note at the top of this module.
  defp change(state, servers, message) do
    if servers == state.servers do
      state
    else
      old = state.servers
      state = %{state | servers: servers}
      publish(servers)

      if state.status == :ready do
        Logger.info("#{message}; servers=#{inspect(Enum.sort(servers))}")
        notify(old, servers)
      end

      state
    end
  end

  defp maybe_ready(%State{status: :joining} = state) do
    if MapSet.size(state.pending) == 0, do: become_ready(state), else: state
  end

  defp maybe_ready(state), do: state

  defp become_ready(state) do
    state = %{state | status: :ready}
    publish(state.servers)
    Logger.info("node ready; servers=#{inspect(Enum.sort(state.servers))}")

    # `old = []`: a node that has just started placed no data under any
    # earlier view, so there is nothing for it to move.
    notify(MapSet.new(), state.servers)
    state
  end

  # Is there a membership process on that node?  Answered by the *kernel* of
  # the remote node (`:erlang.whereis/1` runs in a fresh process there), so
  # this cannot deadlock against a peer that is itself booting.
  defp member_node?(peer) do
    case :erpc.call(peer, :erlang, :whereis, [@name], 1_000) do
      pid when is_pid(pid) -> true
      _ -> false
    end
  catch
    _kind, _reason -> false
  end

  defp hello(peer, state, reply?) do
    GenServer.cast({@name, peer}, {:hello, node(), state.role, reply?})
  end

  defp connect_seeds(seeds) do
    connected = Node.list()
    Enum.each(seeds -- connected, &Node.connect/1)
  end

  # The view is published in :persistent_term so that the hot path can read it
  # without a message round trip, from any process, even before this process
  # has started.
  defp publish(servers), do: :persistent_term.put({__MODULE__, :servers}, Enum.sort(servers))

  defp notify(old, new) do
    old_list = Enum.sort(old)
    new_list = Enum.sort(new)

    Enum.each(@listeners, fn name ->
      case Process.whereis(name) do
        nil -> :ok
        pid -> send(pid, {:membership_changed, old_list, new_list})
      end
    end)
  end
end
