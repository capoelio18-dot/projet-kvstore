defmodule KVStore.Rebalance do
  @moduledoc """
  Repairs the placement of the data after a membership change.  **Version 3.**

  `KVStore.Server` runs `run/2` in a task every time
  `KVStore.Membership` reports a change, on every node, with the same `old`
  and `new` views everywhere.  Each node looks only at the keys it stores
  locally and decides what to do with each of them.

  ## The rule

  For a local key `k`:

      old_pref = preference_list(k, old, N)   # everybody in it held k
      new_pref = preference_list(k, new, N)   # everybody in it must hold k
      owner    = the first node of old_pref that is still alive

  `owner` is guaranteed to *have* the key, which is what makes it the right
  node to do the copying -- the new primary may be a node that has just joined
  and has nothing to copy.  If I am `owner`, I

    1. copy the entry to the replicas that are new (`new_pref -- old_pref`),
    2. tell the replicas that are out (`old_pref -- new_pref`) to drop it,
    3. drop it myself if I am no longer a replica.

  If I am not `owner`, I do nothing: `owner` is taking care of it.

  ## Two rules to respect

  * **Copy before you delete.**  A key must never be in flight and absent
    everywhere at the same time.  Step 1 before steps 2 and 3, and wait for
    the copy to be acknowledged.
  * **Batch per target node.**  Build a map `%{node => [entries]}` first and
    send one message per node.  One message per key works for the few hundred
    keys of a demo and falls over at a million.

  ## TODO

  Implement `run/2`.
  """

  alias KVStore.{HashRing, Server}

  @doc "Runs one rebalancing pass.  `old` and `new` are sorted node lists."
  # TODO (version 3)
  # Start from `Server.local_entries()`, work out the three lists above for
  # each entry, and end with `Server.merge/2` and `Server.drop/2` calls.
  @spec run([node()], [node()]) :: :ok
  def run(old, new) do
    # on récupère toutes les entrées stockées localement
    entries = Server.local_entries()

    # on prépare les transferts et les suppressions à effectuer
    # on parcourt toutes les entrées pour déterminer les copies et suppressions à effectuer
    # on initialise trois résultats, les données à copier, les clés à supprimer ailleurs et les clés à supprimer localement
    {copies, drops, local_drops} =
      Enum.reduce(entries, {%{}, %{}, []}, fn {key, value}, {copies, drops, local_drops} ->

        # on calcule les anciens et les nouveaux serveurs responsables de la clé
        old_pref = HashRing.preference_list(key, old, KVStore.rf())
        new_pref = HashRing.preference_list(key, new, KVStore.rf())

        # on cherche le premier ancien serveur qui est toujours présent
        # on parcourt old_pref et on teste chaque serveur avec la fonction anonyme jusqu'à trouver le premier présent dans new
        owner = Enum.find(old_pref, fn server -> server in new end)

        # on laisse uniquement l'owner redistribuer cette clé
        if node() == owner do

          # on cherche les nouveaux serveurs qui doivent recevoir une copie de la clé et qui sont connectés
          # on retire de new_pref les serveurs déjà présents dans old_pref
          # on parcourt les serveurs restants et on garde uniquement ceux présents dans Node.list()
          new_servers =
            Enum.filter(new_pref -- old_pref, fn server ->
              server in Node.list()
            end)

          # on identifie les anciens serveurs qui doivent supprimer la clé et qui sont encore connectés
          # on retire de old_pref les serveurs qui sont encore responsables de la clé dans new_pref
          # on parcourt les anciens serveurs restants et on garde uniquement ceux qui appartiennent encore au cluster et qui sont connectés
          old_servers =
            Enum.filter(old_pref -- new_pref, fn server ->
              server in new and server in Node.list()
            end)

          # on regroupe les entrées à copier dans une map selon leur serveur destinataire, afin de pouvoir les transférer ensemble
          # on parcourt chaque serveur de new_servers pour mettre à jour le map copies en regroupant les entrées que chaque serveur doit recevoir
          # si le serveur existe déjà dans map, on ajoute la clé-valeur au début de sa liste
          copies = Enum.reduce(new_servers, copies, fn server, resultat ->
            Map.update(resultat, server, [{key, value}], fn entries ->
              [{key, value} | entries]
            end)
          end)

          # on regroupe les clés à supprimer dans une map selon le serveur sur lequel elles doivent être supprimées
          # on parcourt chaque serveur de old_servers pour mettre à jour la map drops en regroupant les clés que chaque serveur doit supprimer
          # si le serveur existe déjà dans la map, on ajoute la clé au début de sa liste
          drops = Enum.reduce(old_servers, drops, fn server, resultat ->
            Map.update(resultat, server, [key], fn keys ->
              [key | keys]
            end)
          end)

          # on vérifie si le serveur actuel doit encore conserver la clé après le rééquilibrage
          local_drops =
            # si le serveur ne fait plus partie des nouveaux serveurs responsables, on ajoute la clé à la liste des suppressions locales
            if node() not in new_pref do
              [key | local_drops]
            # sinon, on conserve la liste inchangée
            else
              local_drops
            end

          {copies, drops, local_drops}
        # si le serveur actuel n'est pas le owner, on ne fait rien car seul le owner redistribue cette clé
        else
          {copies, drops, local_drops}
        end
      end)

    # on envoie les nouvelles copies et on attend la confirmation de chaque transfert
    Enum.each(copies, fn {server, entries} ->
      # on appelle Server.merge pour transférer les entrées au serveur destinataire
      case Server.merge(server, entries) do
        # si le transfert réussit, on continue
        :ok ->
          :ok

        # si le transfert échoue, on déclenche une erreur avec la raison
        {:error, reason} ->
          raise "Échec de la copie vers #{server}: #{inspect(reason)}"
      end
    end)

    # on parcourt les anciens serveurs pour supprimer les clés qu'ils ne doivent plus conserver
    Enum.each(drops, fn {server, keys} ->
      # on demande au serveur de supprimer les clés indiquées
      case Server.drop(server, keys) do
        # si la suppression réussit, on continue
        :ok ->
          :ok

        # si la suppression échoue, on déclenche une erreur avec la raison
        {:error, reason} ->
          raise "Échec de la suppression sur #{server}: #{inspect(reason)}"
      end
    end)

    # on vérifie si le serveur actuel a des clés à supprimer localement
    if local_drops != [] do
      # on demande au serveur actuel de supprimer les clés indiquées
      case Server.drop(node(), local_drops) do
         # si la suppression réussit, on continue
        :ok ->
          :ok

        # si la suppression échoue, on déclenche une erreur avec la raison
        {:error, reason} ->
          raise "Échec de la suppression locale: #{inspect(reason)}"
      end
    end

    :ok
  end
end
