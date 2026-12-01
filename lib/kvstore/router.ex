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
    case replicas(key) do
      # si aucun serveur n'est disponible, on renvoie une erreur
      [] -> {:error, :no_servers}
      nodes ->
        # on parcourt chaque serveur de la liste nodes pour lui envoyer la valeur à enregistrer
        # on crée une tâche qui appelle Server.put avec le serveur actuel, la clé et la valeur
        # Task.async permet de lancer cette écriture sans attendre que les autres serveurs aient terminé
        tasks =
          Enum.map(nodes, fn node ->
            Task.async(fn -> Server.put(node, key, value) end)
          end)
        # on récupère le résultat de chaque écriture
        # on attend le résultat de chaque tâche avec 1 seconde supplémentaire pour laisser le temps à la tâche de renvoyer son résultat
        results =
          Enum.map(tasks, fn task ->
            Task.await(task, KVStore.request_timeout() + 1_000)
          end)
        # on vérifie qu'au moins un serveur a accepté l'écriture
        if Enum.any?(results, fn result -> result == :ok end) do
          :ok
        else
          {:error, :write_failed}
        end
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

      # sinon, on commence par interroger le premier serveur
      nodes -> search_servers(nodes, key, false)
    end
  end

# on gère les cas où tous les serveurs ont été interrogés sans trouver la clé
# true et false permettent de savoir si au moins un serveur a été indisponible
# si la liste est vide et que la valeur est true, au moins un serveur était indisponible
defp search_servers([], _key, true), do: {:error, :replicas_unavailable}
# si la liste est vide et que la valeur est false, aucun serveur n'était indisponible, mais aucun ne possède la clé
defp search_servers([], _key, false), do: {:error, :not_found}

# node est le serveur actuel, rest contient les serveurs suivants, key est la clé recherchée et unavailable? indique si un serveur était déjà indisponible
defp search_servers([node | rest], key, unavailable?) do
  # on demande au serveur actuel de rechercher la clé
  case Server.get(node, key) do
    # si le serveur possède la clé, on renvoie sa valeur
    {:ok, value} ->
      {:ok, value}
    # si la clé est absente, on continue avec le serveur suivant
    {:error, :not_found} ->
      search_servers(rest, key, unavailable?)
    # si le serveur est indisponible, on continue avec le serveur suivant et on indique avec true que le serveur est indisponible
    {:error, _reason} ->
      search_servers(rest, key, true)
  end
end


  @doc "Removes `key`.  Succeeds whether or not the key existed."
  # TODO (version 1), then version 2 like put/2.
  # on définit une fonction qui permet de supprimer une clé
  def delete(key) do
    case replicas(key) do
      # si aucun serveur n'est disponible, on renvoie une erreur
      [] -> {:error, :no_servers}
      nodes ->
        # on parcourt chaque serveur pour lancer la suppression de la clé en parallèle
        tasks =
          Enum.map(nodes, fn node ->
            # on lance une tâche qui supprime la clé sur le serveur actuel sans attendre les autres
            Task.async(fn -> Server.delete(node, key) end)
          end)
        # on attend la fin de chaque tâche et on récupère son résultat
        results =
          Enum.map(tasks, fn task ->
            # on ajoute une seconde au délai pour laisser le temps à la tâche de renvoyer son résultat
            Task.await(task, KVStore.request_timeout() + 1_000)
          end)
        # on vérifie que tous les serveurs ont bien effectué la suppression
        if Enum.all?(results, fn result -> result == :ok end) do
          :ok
        else
          {:error, :delete_failed}
        end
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
