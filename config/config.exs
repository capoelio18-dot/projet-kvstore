import Config

config :kvstore,
  # :server | :router -- what this node runs.
  role: :server,
  # The server nodes.  A static list in version 1; a list of seeds to join
  # through from version 3 on.
  servers: [],
  # N: number of copies of every key.  Version 1 stores one copy; from
  # version 2 on it must be at least 3.
  replication_factor: 1,
  # Timeout of a single remote request, in milliseconds.
  request_timeout: 5_000,
  # How long a starting node waits for its peers to answer before it declares
  # itself a member of the cluster.  Used by the given KVStore.Membership.
  join_timeout: 2_000

config :logger, level: :info

import_config "#{config_env()}.exs"
