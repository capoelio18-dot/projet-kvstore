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

  # on définit le type key pour représenter une clé et value pour représenter une valeur
  # term() signifie qu'on accepte n'importe quel type de donnée en Elixir
  @type key :: term()
  @type value :: term()

  @doc "Stores `value` under `key`."
  # TODO (version 1): send the value to the node responsible for the key.
  # TODO (version 2): send it to all N replicas.
  # on définit une fonction qui permet d'enregistrer une valeur associée à une clé
  def put(key, value) do
    # on cherche les serveurs responsables de cette clé
    case replicas(key) do
      # si aucun serveur n'est disponible, on renvoie une erreur
      [] -> {:error, :no_servers}
      # sinon, on récupère le serveur principal et on lui transmet la demande d'enregistrement
      [primary | _] -> Server.put(primary, key, value)
    end
  end

  @doc "Reads `key`."
  # TODO (version 1): read from the node responsible for the key.
  # TODO (version 2): if that node does not answer, try the next replica.
  # on définit une fonction qui permet de récupérer la valeur associée à une clé
  def get(key) do
    # on cherche les serveurs responsables de cette clé
    case replicas(key) do
      # si aucun serveur n'est disponible, on renvoie une erreur
      [] -> {:error, :no_servers}
       # sinon, on récupère le serveur principal et on lui demande la valeur associée à la clé
      [primary | _] -> Server.get(primary, key)
    end
  end

  @doc "Removes `key`.  Succeeds whether or not the key existed."
  # TODO (version 1), then version 2 like put/2.
  # on définit une fonction qui permet de supprimer une clé
  def delete(key) do
    # on cherche les serveurs responsables de cette clé
    case replicas(key) do
      # si aucun serveur n'est disponible, on renvoie une erreur
      [] -> {:error, :no_servers}
      # sinon, on récupère le serveur principal et on lui demande de supprimer la clé
      [primary | _] -> Server.delete(primary, key)
    end
  end

  @doc """
  Every key currently stored in the cluster, each one once, sorted.

  Hint: `:erpc.multicall(nodes, module, function, args, timeout)` runs the same
  call on many nodes in parallel and returns one `{:ok, result}` or
  `{:error, reason}` per node.  It never raises, which is what you want when
  talking to a cluster where a node might be missing.
  """
  # TODO (version 1)
  # on définit une fonction qui permet de récupérer toutes les clés stockées sur l'ensemble des serveurs du cluster
  @spec keys() :: {:ok, [key()]} | {:error, term()}
  def keys do
    # on récupère la liste des serveurs actuellement actifs
    case Membership.servers() do
      # si aucun serveur n'est disponible, on renvoie une erreur
      [] ->
        {:error, :no_servers}
      # sinon, on récupère la liste des serveurs actifs
      servers ->
        keys =
          servers
          # on demande à chaque serveur d'exécuter local_keys/0 en parallèle
          # on utilise erpc.multicall pour appeler une même fonction sur plusieurs noeuds en parallèle et récupérer leurs résultats
          # Server indique le module et :local_keys indique le nom de la fonction à exécuter sur chaque noeud
          |> :erpc.multicall(Server, :local_keys, [], KVStore.request_timeout())
          # on rassemble les clés reçues de chaque serveur dans une seule liste
          # on utilise Enum.flat_map pour parcourir les résultats et rassembler toutes les listes de clés en une seule liste
          |> Enum.flat_map(fn
            # si l'appel a réussi et que le résultat est une liste, on récupère ses clés
            {:ok, keys} when is_list(keys) -> keys
            # si l'appel a échoué ou que le résultat n'est pas une liste, on ignore ce résultat
            _ -> []
          end)
          # on supprime les éventuels doublons pour ne garder chaque clé qu'une seule fois
          |> Enum.uniq()
          # on trie les clés par ordre croissant
          |> Enum.sort()
        # on renvoie la liste finale des clés dans un tuple :ok
        {:ok, keys}
    end
  end

  @doc "The nodes that should hold `key`, most preferred first."
  # on définit une fonction qui détermine les serveurs responsables du stockage d'une clé
  @spec replicas(key()) :: [node()]
  # on utilise preference_list pour déterminer quels serveurs vont stocker cette clé

  # la clé pour laquelle on cherche les serveurs responsables
  # on récupère la liste des serveurs actuellement actifs, car seuls ceux-ci peuvent stocker la clé
  # on récupère le nombre de copies souhaitées pour cette clé afin de savoir combien de serveurs choisir
  def replicas(key), do: HashRing.preference_list(key, Membership.servers(), KVStore.rf())

  # on définit une fonction qui permet de récupérer la liste des serveurs actuellement actifs dans le cluster
  @doc "The live server nodes, as seen by this router."
  @spec servers() :: [node()]
  # on délègue l'exécution de servers() au module Membership, qui s'occupe de gérer la liste des serveurs actifs
  defdelegate servers(), to: Membership

  # on définit une fonction qui permet de récupérer un résumé de l'état du cluster depuis chaque noeud
  @doc "Per-node summary of the cluster; handy from a remote shell."
  @spec info() :: map()
  def info do
    # on récupère la liste des serveurs actuellement actifs dans le cluster
    nodes = Membership.servers()
    # on demande à chaque serveur actif de fournir ses informations
    per_node =
      nodes
      # on appelle Server.info() sur chaque noeud en parallèle, avec un délai maximal d'attente
      |> :erpc.multicall(Server, :info, [], KVStore.request_timeout())
      # on associe chaque résultat au noeud correspondant
      |> Enum.zip(nodes)
      # on transforme les résultats en une map où chaque noeud est associé à ses informations
      |> Map.new(fn
        # si l'appel a réussi, on associe le noeud aux informations reçues
        {{:ok, info}, node} -> {node, info}
        # si l'appel a échoué, on associe le noeud au résultat de l'erreur
        {other, node} -> {node, other}
      end)
    # on renvoie un résumé contenant le noeud actuel, les serveurs actifs, le facteur de réplication et les informations de chaque noeud
    %{router: node(), servers: nodes, replication_factor: KVStore.rf(), nodes: per_node}
  end
end
