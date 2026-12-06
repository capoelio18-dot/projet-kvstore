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

  # on regroupe ici les fonctions qui permettent de contacter un noeud précis
  # elles sont utilisées par le router pour envoyer les opérations au bon serveur et par le rebalancing pour déplacer les données

  # on démarre le GenServer sur le noeud actuel
  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: @name)

  @doc """
  Stores `value` under `key` on `node`.

  Hint: `GenServer.call({KVStore.Server, node}, message, timeout)` sends a
  request to a named process on *another* node -- that is the whole of
  distribution in Erlang.  A remote node may be down, so go through
  `safe_call/2` at the bottom of this file rather than calling directly.
  """

  # TODO (version 1)
  # on envoie une demande au GenServer du noeud indiqué pour stocker la valeur associée à la clé
  # safe_call gère les erreurs de communication et unwrap récupère la réponse
  @spec put(node(), term(), term()) :: :ok | {:error, term()}
  def put(node, key, value), do: unwrap(safe_call(node, {:put, key, value}))


    @doc "Reads `key` from `node`."
  # TODO (version 1)
  # on envoie une demande au GenServer du noeud indiqué pour récupérer la valeur associée à la clé
  # safe_call gère les erreurs de communication et unwrap simplifie la réponse reçue
  @spec get(node(), term()) :: {:ok, term()} | {:error, :not_found | term()}
  def get(node, key), do: unwrap(safe_call(node, {:get, key}))


  @doc "Deletes `key` from `node`."
  # TODO (version 1)
  # on envoie une demande au GenServer du noeud indiqué pour supprimer la clé
  # safe_call gère les erreurs de communication et unwrap simplifie la réponse reçue
  @spec delete(node(), term()) :: :ok | {:error, term()}
  def delete(node, key), do: unwrap(safe_call(node, {:delete, key}))


  @doc """
  Stores a batch of `{key, value}` entries on `node`.

  Used by rebalancing and by the hand-off of a node that leaves.  Send one
  message with a thousand entries, never a thousand messages.
  """
  @spec merge(node(), [{term(), term()}]) :: :ok | {:error, term()}
  # TODO (version 3)
  def merge(node, entries) do
    # on envoie les nouvelles entrées au serveur node pour qu'il les ajoute à ses données
    safe_call(node, {:merge, entries})
    # on récupère la réponse du serveur ou l'erreur si la communication échoue
    |> unwrap()
  end

  @doc "Makes `node` forget `keys` -- it is no longer one of their replicas."
  # TODO (version 3)
  @spec drop(node(), [term()]) :: :ok | {:error, term()}
  def drop(node, keys) do
    # on demande au serveur node de supprimer les clés indiquées
    safe_call(node, {:drop, keys})
    # on récupère la réponse du serveur ou l'erreur si la communication échoue
    |> unwrap()
  end

  # ------------------------------------------------------------------
  # Local API -- the grading harness calls the first two, do not rename them
  # ------------------------------------------------------------------

  # on regroupe ici les fonctions qui permettent d'accéder directement aux données stockées sur le serveur actuel

  @doc "Every key stored **on this node**.  Never forwards the question."
  # on demande au GenServer local de renvoyer toutes les clés qu'il stocke sans contacter les autres noeuds
  @spec local_keys() :: [term()]
  def local_keys, do: GenServer.call(@name, :local_keys)

  @doc "Reads `key` **on this node only**.  Never forwards the request."
  # on envoie une demande au GenServer local pour récupérer la valeur associée à une clé précise
  # on utilise @name pour contacter le bon processus et on lui transmet la clé recherchée
  @spec local_fetch(term()) :: {:ok, term()} | :error
  def local_fetch(key), do: GenServer.call(@name, {:local_fetch, key})

  @doc "A snapshot of everything this node stores, used by rebalancing."
  # on envoie une demande au GenServer local pour récupérer toutes les paires clé-valeur qu'il stocke
  # cette fonction est notamment utilisée lors du rebalancing pour redistribuer les données entre les noeuds
  @spec local_entries() :: [{term(), term()}]
  def local_entries, do: GenServer.call(@name, :local_entries)

  @doc "A summary of this node; handy from a remote shell."
  # on crée une map qui rassemble les informations principales du noeud actuel
  # node contient le nom du noeud et role indique son rôle dans le système
  # servers contient la liste des serveurs actifs et replication_factor indique combien de serveurs stockent chaque donnée
  # keys contient le nombre de clés stockées localement sur ce noeud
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
  # TODO (version 3)
  def handoff_all(remaining) do
    # on récupère toutes les paires clé-valeur stockées sur le serveur actuel
    entries = local_entries()
    # on parcourt les entrées pour déterminer quels serveurs doivent les recevoir
    # on construit une map associant chaque serveur à la liste des entrées à lui envoyer
    grouped = Enum.reduce(entries, %{}, fn {key, value}, resultat ->
      # on cherche les serveurs qui devront stocker cette clé après notre départ
      targets = KVStore.HashRing.preference_list(key, remaining, KVStore.rf())
      # on ajoute la paire clé-valeur à la liste de chaque serveur destinataire
      Enum.reduce(targets, resultat, fn node, resultat ->
        # si le serveur n'est pas encore dans la map, on crée sa liste
        # sinon, on ajoute la paire à sa liste existante
        Map.update(resultat, node, [{key, value}], fn entries ->
          [{key, value} | entries]
        end)
      end)
    end)
    # on parcourt les serveurs destinataires pour leur envoyer leurs entrées
    # Enum.each attend la fin de chaque appel avant de passer au suivant
    Enum.each(grouped, fn {node, entries} ->
      # on envoie les entrées au serveur node et on vérifie le résultat du transfert
      case merge(node, entries) do
        :ok ->
          # on continue si le transfert a réussi
          :ok
        {:error, reason} ->
          # on interrompt le départ si le transfert échoue pour éviter de perdre des données
          raise "Échec du transfert vers #{node}: #{inspect(reason)}"
      end
    end)
  end

  # ------------------------------------------------------------------
  # GenServer callbacks
  # ------------------------------------------------------------------

  # on regroupe ici les fonctions appelées automatiquement par le GenServer pour gérer les demandes et les événements

  # on indique qu'on implémente le callback init prévu par le comportement GenServer
  @impl true
  # on initialise le GenServer en définissant son état de départ
  def init(_opts) do
    # on affiche un message pour indiquer que le serveur est prêt sur ce noeud
    Logger.info("storage server ready on #{node()}")
    # The state is simply a map from key to value.
    # on initialise l'état du serveur avec une map vide qui contiendra les paires clé-valeur
    {:ok, %{data: %{}}}
  end

  # TODO (version 1): store the value, reply :ok
  @impl true
  # on traite une demande put pour enregistrer une valeur dans les données du serveur
  def handle_call({:put, key, value}, _from, state) do
    # on ajoute la paire clé-valeur dans la map data de l'état actuel
    # on renvoie :ok à celui qui a envoyé la demande et on transmet le nouvel état au GenServer
    {:reply, :ok, %{state | data: Map.put(state.data, key, value)}}
  end

  # TODO (version 1): reply {:ok, value} or {:error, :not_found}
  # on traite une demande get pour récupérer la valeur associée à une clé
  def handle_call({:get, key}, _from, state) do
    # on vérifie si la clé existe dans la map data de l'état actuel
    case Map.fetch(state.data, key) do
      # si la clé existe, on renvoie sa valeur à celui qui a envoyé le call
      {:ok, value} -> {:reply, {:ok, value}, state}
      # si la clé n'existe pas, on renvoie une erreur indiquant qu'elle est introuvable
      :error -> {:reply, {:error, :not_found}, state}
    end
  end

  # TODO (version 1): remove the key, reply :ok
  # Deleting a key that is not there is :ok, not an error.
  # on traite une demande delete pour supprimer une clé des données du serveur
  def handle_call({:delete, key}, _from, state) do
    # on supprime la clé de la map data, même si elle n'existe pas
    # on renvoie :ok à celui qui a envoyé le call et on transmet le nouvel état au GenServer
    {:reply, :ok, %{state | data: Map.delete(state.data, key)}}
  end

  # TODO (version 3): add every entry to the local data
  # on ajoute toutes les entrées reçues aux données locales du serveur
  def handle_call({:merge, entries}, _from, state) do
    # on ajoute chaque entrée reçue dans les données locales sans supprimer les anciennes
    # Enum.reduce parcourt la liste et accumule un résultat en appliquant une fonction à chaque élément
    data = Enum.reduce(entries, state.data, fn {key, value}, resultat ->
      Map.put(resultat, key, value)
    end)
    # on confirme que les entrées ont été ajoutées et on renvoie le nouvel état
    {:reply, :ok, %{state | data: data}}
  end

  # TODO (version 3): remove every key from the local data
  def handle_call({:drop, keys}, _from, state) do
    # on parcourt les clés et on les supprime progressivement de la map
    data = Enum.reduce(keys, state.data, fn key, resultat ->
      Map.delete(resultat, key)
    end)
    # on confirme la suppression et on met à jour l'état du serveur
    {:reply, :ok, %{state | data: data}}
  end

  # on traite une demande local_keys pour récupérer toutes les clés stockées sur le serveur actuel
  # on renvoie la liste des clés au demandeur et on conserve l'état actuel puisque aucune donnée n'est modifiée
  def handle_call(:local_keys, _from, state), do: {:reply, Map.keys(state.data), state}
  # on traite une demande local_entries pour récupérer toutes les paires clé-valeur stockées sur le serveur actuel
  # on transforme la map en liste de tuples et on renvoie le résultat sans modifier l'état actuel
  def handle_call(:local_entries, _from, state), do: {:reply, Map.to_list(state.data), state}

  # on traite une demande local_fetch pour récupérer la valeur associée à une clé précise
  # on utilise Map.fetch pour chercher la clé et on renvoie le résultat sans modifier l'état actuel
  def handle_call({:local_fetch, key}, _from, state) do
    {:reply, Map.fetch(state.data, key), state}
  end

  @impl true
  # on traite une notification indiquant que la liste des noeuds actifs a changé
  def handle_info({:membership_changed, old, new}, state) do
    # on affiche l'ancienne et la nouvelle liste des noeuds pour suivre le changement
    Logger.info("membership changed #{inspect(old)} -> #{inspect(new)}, rebalancing")
    # In a task, not here: rebalancing does remote calls, and two servers
    # rebalancing at the same time would call each other and deadlock if each
    # one did it from inside its own `handle_info/2`.  Try it, once, to see.
    # on lance le rebalancing dans une tâche séparée pour ne pas bloquer le GenServer
    # cela évite que deux serveurs qui se redistribuent leurs données attendent chacun une réponse de l'autre
    Task.Supervisor.start_child(KVStore.TaskSupervisor, fn -> Rebalance.run(old, new) end)
    # on indique qu'on ne renvoie aucune réponse directe et qu'on conserve l'état actuel
    {:noreply, state}
  end

  # on traite les messages qui ne correspondent à aucun cas particulier
  # on ne renvoie aucune réponse et on conserve l'état actuel du serveur
  def handle_info(_message, state), do: {:noreply, state}

  # ------------------------------------------------------------------
  # Helpers
  # ------------------------------------------------------------------

  # on regroupe ici les fonctions auxiliaires qui facilitent le fonctionnement des autres fonctions du module

  @doc """
  A `GenServer.call/3` to a possibly dead node, turned into a tagged tuple
  instead of an exit signal -- a call to a node that is gone does not return
  an error, it kills the calling process.
  """
  # on définit une fonction qui permet d'envoyer une demande à un GenServer situé sur un noeud précis
  # on indique que la fonction peut renvoyer soit une réponse dans un tuple :ok, soit une erreur dans un tuple :error
  @spec safe_call(node(), term()) :: {:ok, term()} | {:error, term()}
  def safe_call(node, message) do
    # on contacte le GenServer du noeud indiqué et on attend sa réponse pendant le délai maximal autorisé
    # on place la réponse dans un tuple :ok pour distinguer les appels réussis des appels en erreur
    {:ok, GenServer.call({@name, node}, message, KVStore.request_timeout())}
  catch
    # si l'appel provoque un exit, on l'intercepte pour éviter que le processus appelant s'arrête
    # on transforme cet exit en tuple :error qui indique que le noeud n'est pas disponible
    :exit, reason -> {:error, {:node_unavailable, node, reason}}
  end

  # Unwraps what safe_call/2 returns: the server's own reply, or the error.
  @doc false
  # on récupère directement la réponse du serveur ou on conserve l'erreur renvoyée par safe_call/2
  def unwrap({:ok, reply}), do: reply
  def unwrap({:error, _} = error), do: error
end
