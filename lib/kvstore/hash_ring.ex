defmodule KVStore.HashRing do
  @moduledoc """
  Rendezvous hashing (a.k.a. Highest Random Weight, HRW).

  For a key `k` and a set of nodes `S`, give every node `n` in `S` a *score*
  `w(k, n)` computed from a hash of the pair `{k, n}`, then rank the nodes by
  decreasing score.  The first `N` nodes of that ranking are the *preference
  list* of `k`: the nodes that must hold a copy of it.

  Everything the rest of the system does follows from this one idea, so make
  sure you get it right -- `mix test test/hash_ring_test.exs` checks the
  properties that matter.

  ## TODO (version 1)

  Implement `score/2` and `preference_list/3`.
  """

  # on définit le type d'une clé, qui peut être n'importe quelle donnée (texte, nombre, tuple, etc.)
  @type key :: term()
  # on définit le type d'un score, qui doit être un nombre entier positif ou égal à 0
  @type score :: non_neg_integer()

  @doc """
  The weight of `node` for `key`.

  Requirements:

    * it must depend on **both** the key and the node;
    * it must be identical on every node of the cluster and across restarts,
      so no `:erlang.unique_integer/0`, no timestamps, no process state;
    * it must be well spread over its output range, otherwise the keys will
      not be balanced.

  Hint: `:crypto.hash(:sha256, :erlang.term_to_binary({key, node}))` gives you
  32 well mixed bytes; turn the first 8 of them into an integer with a binary
  pattern match such as `<<weight::unsigned-integer-size(64), _::binary>> = ...`.
  """

  # TODO: implement me.  Giving every node the same score is what makes the
  # placeholder below put every key on the same node.

  # on calcule un score déterministe pour chaque combinaison de clé et de serveur afin de pouvoir classer les serveurs et choisir ceux qui stockeront la clé
  @spec score(key(), node()) :: score()
  def score(key, node) do
    # on transforme le tuple {key, node} en binaire pour pouvoir le donner à la fonction de hash
    # term_to_binary permet de convertir n'importe quel type de donnée Elixir en une suite d'octets
    # on calcule un hash SHA-256 à partir de cette représentation binaire
    # le résultat est une empreinte de 32 octets qui dépend de la clé et du serveur
    # deux paires différentes produisent normalement des empreintes différentes
    <<weight::unsigned-integer-size(64), _rest::binary>> =
      :crypto.hash(:sha256, :erlang.term_to_binary({key, node}))
    # on récupère les 8 premiers octets du hash (64 bits) et on les transforme en un nombre entier positif ou égal à 0
    # le reste des octets est placé dans _rest car on n'en a pas besoin
    # << >> sert à créer ou à décomposer des données binaires
    # cet entier devient le score du serveur pour cette clé
    weight
  end

  @doc """
  The `n` highest scoring nodes for `key`, in decreasing score order.

  Requirements:

    * returns at most `n` nodes, and exactly `min(n, length(nodes))` of them;
    * the result must not depend on the order of `nodes`;
    * `preference_list(k, nodes, 5)` must start with `preference_list(k, nodes, 3)`;
    * ties must be broken deterministically (by node name, for instance).

  Hint: `Enum.sort_by/2` with `{-score(key, node), node}` sorts by decreasing
  score with a deterministic tie-break, and `Enum.take/2` finishes the job.
  """

      # TODO: implement me.
    #
    # This placeholder is a *correct* placement -- it always returns the same
    # nodes for the same membership -- but a useless one: it ignores the key,
    # so every key lands on the same node, and changing the membership moves
    # everything.  Replace it with the ranking described above.

  # si la liste des serveurs est vide, on ne peut rien sélectionner, donc on renvoie une liste vide
  def preference_list(_key, [], _n), do: []

  # on vérifie que nodes est bien une liste et que n est supérieur à 0
  def preference_list(key, nodes, n) when is_list(nodes) and n > 0 do
    # la liste des noeuds
    nodes
    # on supprime les éventuels doublons pour éviter de sélectionner plusieurs fois le même serveur
    |> Enum.uniq()
    # on classe les serveurs selon leur score pour cette clé, du score le plus élevé au plus faible
    # si deux serveurs ont le même score, on utilise leur nom pour les départager de manière déterministe
    |> Enum.sort_by(fn node -> {-score(key, node), node} end)
    # on garde uniquement les n premiers serveurs, c'est-à-dire ceux qui ont les meilleurs scores
    |> Enum.take(n)
  end

  @doc """
  The node responsible for `key`: the head of its preference list.

  This node is the *primary* (or coordinator) of the key.  In version 1 it is
  the only node that stores it.
  """
  @spec primary(key(), [node()]) :: node() | nil
  # on cherche le serveur principal (primary) responsable du stockage d'une clé
  def primary(key, nodes) do
    # on récupère le premier serveur de la liste des serveurs préférés pour cette clé
    # on demande seulement 1 serveur, car on cherche celui qui sera responsable de la clé
    case preference_list(key, nodes, 1) do
      # si on trouve un serveur, on le renvoie comme serveur principal
      [node] -> node
      # si aucun serveur n'est disponible, on renvoie nil
      [] -> nil
    end
  end

  @doc "True when `node` must hold a copy of `key`."
  @spec replica?(node(), key(), [node()], pos_integer()) :: boolean()
  # on vérifie si un serveur fait partie des serveurs qui doivent stocker une copie de cette clé
  # on récupère les n serveurs préférés pour cette clé et on vérifie si node se trouve dans cette liste
  # "in" renvoie true si le serveur est présent dans la liste et false sinon
  def replica?(node, key, nodes, n), do: node in preference_list(key, nodes, n)
end
