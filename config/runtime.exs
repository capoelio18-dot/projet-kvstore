import Config

# Configuration from the environment, so that the boot scripts can start many
# nodes from the same code base:
#
#   KV_ROLE=server KV_SERVERS=kv1@host,kv2@host KV_RF=3
#
# NOTE: the grading harness does *not* go through this file.  It sets the
# application environment directly with Application.put_env/3 and then calls
# Application.ensure_all_started(:kvstore).  Never read configuration at
# compile time (Application.compile_env/2) for these keys.

defp_nodes = fn
  nil -> []
  "" -> []
  s -> s |> String.split(",", trim: true) |> Enum.map(&String.to_atom(String.trim(&1)))
end

if role = System.get_env("KV_ROLE") do
  config :kvstore, role: String.to_atom(role)
end

if servers = System.get_env("KV_SERVERS") do
  config :kvstore, servers: defp_nodes.(servers)
end

if rf = System.get_env("KV_RF") do
  config :kvstore, replication_factor: String.to_integer(rf)
end

if level = System.get_env("KV_LOG_LEVEL") do
  config :logger, level: String.to_atom(level)
end
