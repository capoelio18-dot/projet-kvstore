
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
  # on définit les processus locaux qui doivent être informés lorsqu'un changement se produit dans le cluster
  @listeners [KVStore.Server]

  # on regroupe les informations que Membership doit garder en mémoire pendant son fonctionnement
  defmodule State do
    @moduledoc false
    defstruct role: :server,          # on indique le rôle du noeud, serveur par défaut
              status: :joining,       # on indique que le noeud est en train de rejoindre le cluster
              servers: MapSet.new(),  # on conserve les serveurs actifs actuellement connus
              pending: MapSet.new(),  # on conserve les noeuds dont on attend encore une réponse
              seeds: []               # on conserve les noeuds de départ auxquels se connecter pour découvrir le cluster
  end

  # ------------------------------------------------------------------
  # Public API
  # ------------------------------------------------------------------

  # on définit la fonction qui permet de démarrer le processus Membership sur chaque noeud du cluster
  # on démarre un GenServer, c'est-à-dire un processus qui reste actif en arrière-plan et qui peut recevoir et traiter des messages
  # on lui indique d'utiliser le module Membership, on lui transmet les options de démarrage et on lui donne le nom KVStore.Membership pour pouvoir le retrouver facilement
  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: @name)

  @doc """
  The role of this node, `:server` or `:router`.

  A plain function reading the application environment, on purpose: other
  nodes call it while this node is still booting, and a `GenServer.call/2` to
  a process that is still in `init/1` would time out.
  """
  # on définit une fonction qui permet de connaître le rôle du noeud actuel, soit serveur, soit routeur
  # on précise que cette fonction ne prend aucun argument et renvoie le rôle du noeud : serveur ou routeur
  @spec role() :: :server | :router
  # on utilise Application.get_env pour aller lire une information dans la configuration de notre application :kvstore
  # :role correspond au nom du paramètre qu'on cherche dans la configuration
  # si aucun rôle n'a été défini, on utilise :server par défaut
  def role, do: Application.get_env(:kvstore, :role, :server)

  @doc "The sorted list of live server nodes, as this node sees them."
  # on définit une fonction qui permet de connaître les serveurs actifs que ce noeud connaît actuellement
  # on indique que cette fonction ne prend aucun argument et renvoie la liste des noeuds serveurs connus
  @spec servers() :: [node()]
  # on définit une fonction qui permet de connaître les serveurs actifs que ce noeud connaît actuellement
  # on utilise :persistent_term.get pour lire une information enregistrée en mémoire et la conserver tant qu'elle n'est pas modifiée ou supprimée
  # on utilise {__MODULE__, :servers} comme clé pour retrouver précisément la liste des serveurs enregistrée par Membership
  # si aucune liste n'a encore été enregistrée, on renvoie [] car aucun serveur n'est encore connu
  def servers, do: :persistent_term.get({__MODULE__, :servers}, [])

  @doc "Everything this node knows about the cluster; for humans and tests."
  # on définit une fonction qui permet de récupérer toutes les informations que ce noeud possède sur le cluster
  # on indique que la fonction ne prend aucun argument et renvoie une map contenant les différentes informations
  @spec view() :: map()
  # on envoie le message :view au processus Membership pour lui demander de nous transmettre son état actuel
  # on utilise GenServer.call pour envoyer la demande et attendre la réponse du processus
  # @name permet de retrouver le processus Membership grâce au nom qui lui a été attribué lors de son démarrage
  def view, do: GenServer.call(@name, :view)

  @doc """
  Leaves the cluster gracefully.

  Hands every local key over to the nodes that own it once we are gone -- see
  `KVStore.Server.handoff_all/1` -- and only then announces the departure.
  Blocks until the hand-off is finished, so that `leave/0` followed by
  `Application.stop(:kvstore)` never loses data.
  """
  # on définit une fonction qui permet à un noeud de quitter proprement le cluster, après avoir transféré les données dont il est responsable
  # on indique que la fonction reçoit un délai d'attente et renvoie :ok lorsque le départ est terminé
  @spec leave(timeout()) :: :ok
  # on utilise un délai de 60 secondes par défaut pour laisser le temps de transférer les données avant de quitter le cluster
  # on envoie le message :leave au processus Membership pour lui demander de gérer le départ du noeud
  # on utilise GenServer.call pour envoyer la demande et attendre que Membership confirme que le départ est terminé
  # @name permet de retrouver le processus Membership à contacter et timeout fixe le temps maximum pendant lequel on attend sa réponse
  def leave(timeout \\ 60_000), do: GenServer.call(@name, :leave, timeout)

  # ------------------------------------------------------------------
  # GenServer callbacks
  # ------------------------------------------------------------------

  # on indique que cette fonction est un callback du GenServer, appelé automatiquement au démarrage du processus
  @impl true
  # on définit la fonction qui prépare le processus Membership lorsqu'il démarre
  def init(_opts) do
    # on active la surveillance des noeuds visibles pour être averti lorsqu'un noeud se connecte ou se déconnecte
    :net_kernel.monitor_nodes(true, node_type: :visible)
    # on récupère la liste des serveurs de départ depuis la configuration
    # Enum.reject parcourt cette liste et enlève le noeud actuel, car il n'a pas besoin de se connecter à lui-même
    # &1 représente chaque noeud parcouru et node() représente le noeud actuel
    seeds = Enum.reject(Application.get_env(:kvstore, :servers, []), &(&1 == node()))
    # on récupère le rôle du noeud actuel, soit :server, soit :router
    role = role()
    # si le noeud est un serveur, on l'ajoute à la liste des serveurs connus dès le départ
    # s'il s'agit d'un routeur, on commence avec une liste vide
    servers = if role == :server, do: MapSet.new([node()]), else: MapSet.new()
    # on crée l'état initial de Membership avec le rôle, les serveurs connus, les serveurs de départ et le statut :joining
    state = %State{role: role, seeds: seeds, servers: servers, status: :joining}
    # on publie la liste initiale des serveurs pour que les autres parties du programme puissent la consulter
    publish(servers)
    # on essaie de se connecter aux serveurs de départ pour rejoindre le cluster
    connect_seeds(seeds)
    # on programme l'envoi du message :connect à ce processus dans une seconde pour réessayer les connexions
    # self() représente le processus actuel et @connect_interval contient le délai d'attente
    Process.send_after(self(), :connect, @connect_interval)

    # Nodes we are already connected to will not produce a :nodeup.  We wait
    # for an answer from those of them that actually run a membership process
    # -- a client or the grading harness never answers, and waiting for one
    # would cost us the whole join timeout.
    # on récupère les noeuds déjà connectés qui possèdent aussi un processus Membership
    # on filtre la liste avec member_node?/1 pour ne pas attendre une réponse d'un simple client ou du programme de test
    peers = Enum.filter(Node.list(), &member_node?/1)
    # on envoie un message :hello à chaque noeud déjà connecté pour lui signaler notre présence
    # &1 représente chaque noeud de la liste, state contient notre état actuel et true demande une réponse en retour
    Enum.each(Node.list(), &hello(&1, state, true))
    # on programme l'envoi du message :join_timeout après le délai configuré, ou 2 secondes par défaut
    # ce délai évite d'attendre indéfiniment les réponses des autres noeuds
    Process.send_after(self(), :join_timeout, Application.get_env(:kvstore, :join_timeout, 2_000))
    # on enregistre les noeuds dont on attend encore une réponse dans l'ensemble pending
    state = %{state | pending: MapSet.new(peers)}
    # si aucun noeud n'est en attente, on s'envoie directement le message :ready pour terminer la phase de connexion
    if MapSet.size(state.pending) == 0, do: send(self(), :ready)
    # on affiche dans les logs le démarrage de Membership, le rôle du noeud, les serveurs de départ et les réponses attendues
    Logger.info(
      "membership started on #{node()} (#{role}), seeds #{inspect(seeds)}, " <>
        "waiting for #{inspect(Enum.sort(state.pending))}"
    )
    # on indique au GenServer que le démarrage s'est bien passé et on lui transmet son état initial
    {:ok, state}
  end

  # on indique qu'on implémente une fonction prévue par GenServer pour traiter les demandes reçues
  @impl true
  # on définit la fonction qui permet de consulter les informations actuelles du processus Membership
  def handle_call(:view, _from, state) do
    # on crée une map qui rassemble les informations qu'on souhaite renvoyer sur le cluster
    view = %{
      node: node(),                       # on récupère le nom du noeud actuel
      role: state.role,                   # on récupère le rôle du noeud, soit serveur, soit routeur
      status: state.status,               # on récupère l'état actuel du noeud, par exemple :joining ou :ready
      servers: Enum.sort(state.servers),  # on récupère la liste des serveurs connus et on la trie pour avoir un ordre stable
      pending: Enum.sort(state.pending)   # on récupère les noeuds dont on attend encore une réponse et on les trie également
    }
    # on renvoie la map view à celui qui a fait la demande et on conserve state sans le modifier
    {:reply, view, state}
  end

  # on définit la fonction qui gère le départ volontaire d'un noeud serveur du cluster
  def handle_call(:leave, _from, %State{role: :server} = state) do
    # on récupère la liste des autres serveurs en retirant le noeud actuel, puis on trie cette liste
    remaining = state.servers |> MapSet.delete(node()) |> Enum.sort()
    # on affiche dans les logs les serveurs auxquels on va transférer les données avant de partir
    Logger.info("leaving the cluster, handing the data over to #{inspect(remaining)}")
    # on transfère toutes les données locales vers les serveurs qui devront les conserver après notre départ
    KVStore.Server.handoff_all(remaining)
    # on retire le noeud actuel de la liste des serveurs actifs
    servers = MapSet.delete(state.servers, node())
    # on met à jour l'état de Membership avec la nouvelle liste des serveurs
    state = %{state | servers: servers}
    # on prévient chaque noeud connecté que le noeud actuel quitte le cluster
    Enum.each(Node.list(), fn peer -> GenServer.cast({@name, peer}, {:bye, node()}) end)
    # on publie la nouvelle liste des serveurs pour qu'elle soit accessible aux autres parties du programme
    publish(servers)
    # on informe les processus locaux du changement de membership en leur transmettant l'ancienne et la nouvelle liste
    notify(MapSet.put(servers, node()), servers)
    # on confirme que le départ s'est bien déroulé et on renvoie le nouvel état de Membership
    {:reply, :ok, state}
  end

  # on définit le comportement lorsqu'un noeud qui n'est pas un serveur demande à quitter le cluster
  # on confirme le départ sans effectuer de transfert de données
  # on renvoie :ok et on conserve l'état actuel du processus
  def handle_call(:leave, _from, state), do: {:reply, :ok, state}

  # on indique que cette fonction est un callback de GenServer, appelé lorsqu'un message est envoyé avec GenServer.cast
  @impl true
  def handle_cast({:hello, peer, peer_role, reply?}, state) do
    # si reply? vaut true, on répond au noeud qui nous a envoyé le message hello, sans demander une nouvelle réponse
    if reply?, do: hello(peer, state, false)
    # on retire le noeud peer de la liste des noeuds dont on attend encore une réponse
    state = %{state | pending: MapSet.delete(state.pending, peer)}
    # si le noeud peer est un serveur, on l'ajoute à la liste des serveurs connus, sinon on conserve l'état actuel
    state = if peer_role == :server, do: add(state, peer), else: state
    # on vérifie si le noeud actuel a reçu toutes les réponses attendues et s'il peut maintenant terminer son arrivée dans le cluster
    {:noreply, maybe_ready(state)}
  end

  # on définit le comportement lorsqu'un noeud annonce qu'il quitte le cluster
  # on retire le noeud peer de la liste des serveurs connus en indiquant qu'il a quitté le cluster
  # on transmet le nouvel état à GenServer sans envoyer de réponse à l'expéditeur
  def handle_cast({:bye, peer}, state), do: {:noreply, remove(state, peer, "left")}

  # on définit le comportement du processus lorsqu'il reçoit le message :connect
  @impl true
  def handle_info(:connect, state) do
    # on réessaie de se connecter aux noeuds de départ enregistrés dans state.seeds
    connect_seeds(state.seeds)
    # on programme un nouveau message :connect dans une seconde pour réessayer régulièrement
    Process.send_after(self(), :connect, @connect_interval)
    # on indique à GenServer qu'il n'y a pas de réponse à envoyer et on conserve l'état actuel
    {:noreply, state}
  end

  # on définit le comportement du processus lorsqu'un nouveau noeud se connecte au noeud actuel
  def handle_info({:nodeup, peer, _info}, state) do
    # on envoie un message hello au nouveau noeud pour lui signaler notre présence et lui demander de se présenter
    hello(peer, state, true)
    # on indique qu'on n'envoie pas de réponse directe et qu'on conserve l'état actuel
    {:noreply, state}
  end

  # on définit le comportement du processus lorsqu'un noeud se déconnecte ou devient inaccessible
  def handle_info({:nodedown, peer, _info}, state) do
    # on retire le noeud déconnecté de la liste des noeuds dont on attend encore une réponse
    state = %{state | pending: MapSet.delete(state.pending, peer)}
    # on retire le noeud de la liste des serveurs connus, on vérifie si le noeud actuel peut passer à l'état ready et on transmet le nouvel état à GenServer
    {:noreply, state |> remove(peer, "went down") |> maybe_ready()}
  end

  # on vérifie si le noeud a reçu toutes les réponses attendues pour pouvoir terminer son arrivée dans le cluster
  def handle_info(:ready, state), do: {:noreply, maybe_ready(state)}

  # on définit le comportement du processus lorsque le délai prévu pour rejoindre le cluster est dépassé
  def handle_info(:join_timeout, %State{status: :joining} = state) do
    # on affiche un avertissement avec la liste des noeuds qui n'ont jamais répondu
    Logger.warning("join timeout, never heard from #{inspect(Enum.sort(state.pending))}")
    # on vide la liste des noeuds en attente de réponse et on fait passer le noeud actuel à l'état ready
    {:noreply, become_ready(%{state | pending: MapSet.new()})}
  end

  # on définit le comportement du processus lorsqu'il reçoit le message :join_timeout
  # on ne modifie pas l'état actuel et on indique à GenServer qu'aucune réponse n'est nécessaire
  def handle_info(:join_timeout, state), do: {:noreply, state}

  # on définit le comportement du processus lorsqu'il reçoit un message qui ne correspond à aucun des cas précédents
  # on ignore ce message et on conserve l'état actuel du processus
  def handle_info(_message, state), do: {:noreply, state}

  # ------------------------------------------------------------------
  # Internals
  # ------------------------------------------------------------------

  # on définit une fonction privée qui permet d'ajouter un nouveau noeud à la liste des serveurs connus
  # on ajoute peer à l'ensemble des serveurs connus dans state, puis on transmet le nouvel état à change avec un message indiquant que ce noeud a rejoint le cluster
  defp add(state, peer), do: change(state, MapSet.put(state.servers, peer), "#{peer} joined")

  # on définit une fonction privée qui permet de retirer un noeud de la liste des serveurs connus
  defp remove(state, peer, why) do
    # on retire peer de l'ensemble des serveurs enregistrés dans state.servers
    # on transmet le nouvel ensemble à change avec un message indiquant le noeud retiré et la raison de son départ
    change(state, MapSet.delete(state.servers, peer), "#{peer} #{why}")
  end

  # The one place the view changes.  While we are still joining we keep the
  # new view to ourselves: reporting a half-discovered cluster would make the
  # storage server rebalance against a preference list that is not the real
  # one.  See the note at the top of this module.

  # on définit une fonction privée qui permet de mettre à jour la liste des serveurs connus et de gérer les conséquences de ce changement
  defp change(state, servers, message) do
    # on vérifie si la nouvelle liste est identique à celle qu'on connaît déjà
    # si c'est le cas, on ne fait aucun changement et on conserve l'état actuel
    if servers == state.servers do
      state
    else
      # on conserve l'ancienne liste des serveurs pour pouvoir comparer les deux listes ensuite
      old = state.servers
      # on crée un nouvel état en remplaçant l'ancienne liste par la nouvelle
      state = %{state | servers: servers}
      # on enregistre la nouvelle liste pour que les autres fonctions puissent la consulter
      publish(servers)

      # on vérifie si le noeud a terminé de rejoindre le cluster
      if state.status == :ready do
        # on affiche un message indiquant le changement et la nouvelle liste des serveurs
        Logger.info("#{message}; servers=#{inspect(Enum.sort(servers))}")
        # on informe les processus locaux du changement en leur transmettant l'ancienne et la nouvelle liste
        notify(old, servers)
      end

      # on renvoie le nouvel état au processus GenServer
      state
    end
  end

  # on définit une fonction privée qui vérifie si le noeud a terminé de rejoindre le cluster
  defp maybe_ready(%State{status: :joining} = state) do
    # on vérifie si l'ensemble des noeuds dont on attend encore une réponse est vide
    # si aucun noeud n'est en attente, on fait passer le noeud actuel à l'état ready avec become_ready
    # sinon, on conserve l'état actuel car il manque encore des réponses
    if MapSet.size(state.pending) == 0, do: become_ready(state), else: state
  end

  # on définit une fonction privée qui conserve l'état actuel si le noeud n'est pas en train de rejoindre le cluster
  defp maybe_ready(state), do: state

  # on définit une fonction privée qui permet de terminer la phase de rejoindre le cluster et de passer le noeud à l'état ready
  defp become_ready(state) do
    # on met à jour l'état du noeud en remplaçant son statut :joining par :ready
    state = %{state | status: :ready}
    # on publie la liste des serveurs connus pour qu'elle puisse être consultée par les autres fonctions
    publish(state.servers)
    # on affiche un message indiquant que le noeud est prêt ainsi que la liste des serveurs connus
    Logger.info("node ready; servers=#{inspect(Enum.sort(state.servers))}")

    # `old = []`: a node that has just started placed no data under any
    # earlier view, so there is nothing for it to move.
    # on informe les processus locaux du passage à l'état ready et de la liste actuelle des serveurs
    # on transmet une liste vide comme ancienne liste, car le noeud vient de démarrer et n'avait pas encore de données à réorganiser
    notify(MapSet.new(), state.servers)
    # on renvoie le nouvel état à la fonction qui a appelé become_ready
    state
  end

  # Is there a membership process on that node?  Answered by the *kernel* of
  # the remote node (`:erlang.whereis/1` runs in a fresh process there), so
  # this cannot deadlock against a peer that is itself booting.
  # on définit une fonction privée qui vérifie si un noeud distant possède un processus Membership
  defp member_node?(peer) do
    # on appelle le noeud peer à distance pour vérifier si un processus nommé KVStore.Membership existe
    # on utilise un délai maximum de 1 seconde pour éviter d'attendre trop longtemps une réponse
    case :erpc.call(peer, :erlang, :whereis, [@name], 1_000) do
      # si la réponse est un PID, cela signifie que le processus Membership existe sur ce noeud
      pid when is_pid(pid) -> true
      # si aucun processus n'est trouvé ou si la réponse n'est pas un PID, on renvoie false
      _ -> false
    end
  # si l'appel distant échoue, par exemple si le noeud est inaccessible, on renvoie false
  catch
    _kind, _reason -> false
  end

  # on définit une fonction privée qui permet d'envoyer un message hello à un autre noeud pour lui faire connaître notre présence
  defp hello(peer, state, reply?) do
    # on envoie un message au processus Membership du noeud peer
    # @name permet d'identifier le processus distant auquel on veut envoyer le message
    # node() transmet le nom de notre propre noeud pour que peer sache qui nous sommes
    # state.role transmet notre rôle (serveur ou routeur)
    # reply? indique si on attend que le noeud distant nous réponde également avec un message hello
    GenServer.cast({@name, peer}, {:hello, node(), state.role, reply?})
  end

  # on définit une fonction privée qui permet de se connecter aux noeuds de départ du cluster
  defp connect_seeds(seeds) do
    # on récupère la liste des noeuds auxquels notre noeud est déjà connecté
    connected = Node.list()
    # on retire de seeds les noeuds auxquels on est déjà connecté, puis on tente de se connecter à chacun des noeuds restants
    Enum.each(seeds -- connected, &Node.connect/1)
  end

  # The view is published in :persistent_term so that the hot path can read it
  # without a message round trip, from any process, even before this process
  # has started.
  # on définit une fonction privée qui permet d'enregistrer la liste des serveurs connus pour qu'elle soit accessible rapidement
  # on utilise {__MODULE__, :servers} comme clé pour retrouver cette information et Enum.sort pour trier les serveurs avant de les enregistrer dans :persistent_term
  defp publish(servers), do: :persistent_term.put({__MODULE__, :servers}, Enum.sort(servers))

  # on définit une fonction privée qui permet d'informer les processus locaux lorsqu'un changement se produit dans la liste des serveurs
  defp notify(old, new) do
    # on trie l'ancienne liste des serveurs pour avoir un ordre stable
    old_list = Enum.sort(old)
    # on trie la nouvelle liste des serveurs de la même manière
    new_list = Enum.sort(new)

    # on parcourt les processus enregistrés dans @listeners pour les informer du changement
    Enum.each(@listeners, fn name ->
      # on vérifie si le processus correspondant à name existe sur le noeud actuel
      case Process.whereis(name) do
        # si le processus n'existe pas, on ne fait rien
        nil -> :ok
        # si le processus existe, on récupère son PID et on lui envoie les deux listes
        pid -> send(pid, {:membership_changed, old_list, new_list})
      end
    end)
  end
end
