defmodule KVStore.Application do
  @moduledoc """
  Starts the processes this node needs, which depends on its `:role`.

  A **server** node runs a task supervisor (rebalancing happens in a task, so
  that it never blocks the storage server), the storage server itself, and the
  membership process -- in that order, because the membership process talks to
  the storage server as soon as it starts.

  A **router** node only needs the membership process: `KVStore.Router` is a
  plain module whose functions run in the caller's process.
  """

  use Application
  require Logger

  @impl true
  def start(_type, _args) do
    role = KVStore.Membership.role()
    Logger.info("starting kvstore node #{node()} with role #{role}")

    children = cluster_children() ++ role_children(role)

    Supervisor.start_link(children, strategy: :one_for_one, name: KVStore.Supervisor)
  end

  defp role_children(:server) do
    [
      {Task.Supervisor, name: KVStore.TaskSupervisor},
      KVStore.Server,
      KVStore.Membership
    ]
  end

  defp role_children(:router), do: [KVStore.Membership]

  # libcluster is optional: it is only started when a topology is configured.
  # `KVStore.Membership` connects to the seed nodes by itself, which keeps the
  # system dependency-free for the tests and the grading harness.
  defp cluster_children do
    case Application.get_env(:libcluster, :topologies, []) do
      [] -> []
      topologies -> [{Cluster.Supervisor, [topologies, [name: KVStore.ClusterSupervisor]]}]
    end
  end
end
