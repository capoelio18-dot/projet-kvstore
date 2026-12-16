Elio Capoferri, Ahmed David Adinolfi et Muhamed Mehic

# 1. Introduction

Le stockage de données est un élément essentiel de plusieurs applications informatiques. Lorsqu'une quantité importante de données doit être stockée et accessible par plusieurs machines, un système centralisé peut rapidement devenir limité. Une solution consiste donc à répartir les données sur plusieurs serveurs afin d'améliorer la disponibilité, la capacité de stockage et surtout la tolérance aux pannes.

Ce projet consiste à développer un système de stockage de paires clé-valeur (le key-value store) en Elixir. Chaque donnée est associée à une clé permettant de la retrouver. Le système doit automatiquement répartir les données entre les serveurs, maintenir plusieurs copies de ces données grâce à la réplication et continuer à fonctionner malgré certaines pannes. Il doit également pouvoir s'adapter à l'arrivée ou au départ de serveurs en réorganisant la répartition des données.

L'objectif est donc de concevoir un système de stockage distribué capable de gérer la répartition, la réplication et la reconfiguration des données.

# 2. État de l'art

Dans un système clé-valeur distribué, les données sont réparties sur plusieurs serveurs pour gagner en capacité, en disponibilité et en tolérance aux pannes. Plusieurs approches existent pour placer les clés :

- Hachage modulo : facile à calculer, mais dès qu'un serveur s'ajoute ou part, presque toutes les clés changent de place.

- Consistent hashing sur anneau : place les clés et les serveurs sur un anneau (souvent avec des nœuds virtuels) pour limiter le déplacement des clés lors d'un changement, mais demande de gérer l'anneau et les nœuds virtuels.

- Rendezvous hashing : calcule un score pour chaque paire (clé, serveur) et garde les N meilleurs serveurs. Il répartit bien les clés sans anneau et ne déplace qu'une petite partie des données quand le cluster change.

À cela s'ajoutent la réplication (garder N copies d'une clé pour survivre à des pannes), les règles de lecture et d'écriture, et la reconfiguration pour remettre les données au bon endroit quand un serveur rejoint, quitte ou tombe en panne.

# 3. Architecture et technologies

Le système a une architecture composée de trois éléments principaux : un client, un routeur et plusieurs serveurs. Le client envoie des requêtes de lecture (`get`), d'écriture (`put`) et de suppression (`delete`) au routeur, qui va déterminer quels serveurs sont responsables de la clé concernée et leur transmettre les opérations nécessaires.

Chaque serveur possède son propre espace de stockage local et conserve les paires de clé-valeur qui lui sont attribuées. Plusieurs serveurs peuvent stocker une copie d'une même donnée afin d'assurer la réplication. Le système comprend également plusieurs composants chargés de certaines responsabilités :

- Routeur: reçoit les requêtes des clients et les dirige vers les serveurs concernés.
- Server: stocke localement les données et répond aux opérations de lecture et d'écriture.
- Membership: maintient la liste des serveurs actifs et détecte les changements dans le réseau.
- Hashring: détermine quels serveurs doivent stocker chaque clé.
- Rebalance: réorganise les données lorsqu'un serveur rejoint ou quitte le système.

Le projet est développé en Elixir et utilise OTP pour gérer les processus, notamment à travers des GenServer. La distribution native d'Erlang permet aux différents nœuds de communiquer et de fonctionner ensemble au sein du système distribué.

# 4. Répartition des données

La répartition des données entre les serveurs repose sur l'algorithme Rendezvous Hashing, également appelé Highest Random Weight. Son principe consiste à attribuer un score à chaque combinaison d'une clé et d'un serveur, puis à classer les serveurs selon leur score.

Pour calculer ce score, on utilise la fonction de hachage SHA-256 appliquée à la représentation binaire du couple composé de la clé et du nom du serveur. On récupère ensuite les 64 premiers bits du résultat afin d'obtenir un entier représentant le score du serveur pour cette clé.

Ce choix garantit un calcul déterministe, ce qui veut dire qu'une même clé associée à un même serveur produit toujours le même score, indépendamment du nœud qui effectue le calcul, du nombre de serveurs ou d'un redémarrage du système. SHA-256 permet aussi d'obtenir une bonne dispersion des scores afin de favoriser une répartition équilibrée des données.

Une fois les scores calculés, les serveurs sont triés par ordre décroissant. Les premiers serveurs de ce classement constituent la liste des serveurs responsables de la clé. Le nombre de serveurs sélectionnés dépend du facteur de réplication configuré. Cette méthode permet également de limiter les déplacements de données lorsqu'un serveur rejoint ou quitte le système.

Pour vérifier la répartition des données, nous avons observé leur distribution sur un cluster composé de quatre serveurs, avec un facteur de réplication de 3. Après l'insertion de 100 clés, nous avons relevé le nombre de clés présentes sur chaque serveur.

Serveur     Nombre de clés

kv1         70

kv2         74

kv3         78

kv4         78

Total       300

Les résultats montrent que les données sont réparties de manière relativement équilibrée entre les quatre serveurs. Le total de 300 correspond aux trois copies de chacune des 100 clés, conformément au facteur de réplication configuré.

# 5. Réplication et cohérence

Le système utilise un facteur de réplication de N = 3. Chaque clé est attribuée à trois serveurs selon l'ordre déterminé par l'algorithme Rendezvous Hashing. Cela permet de conserver plusieurs copies d'une même donnée afin de mieux résister aux pannes.

Lors d'une écriture, le routeur envoie la valeur aux trois serveurs qui doivent la stocker. Ces opérations sont effectuées en parallèle pour gagner du temps. Le routeur attend ensuite les réponses des trois serveurs. Il confirme que l'écriture a été réussie uniquement si les trois serveurs ont bien enregistré la valeur. On a donc W = 3 (les trois copies doivent être enregistrées pour que l'écriture soit validée).

Lors d'une lecture, le routeur interroge les serveurs dans l'ordre de préférence. Il renvoie la valeur dès qu'un serveur la possède. Une lecture réussie ne nécessite donc qu'une seule réponse, donc R = 1. Si un serveur ne répond pas ou ne possède pas la clé, le routeur essaie le suivant.

Cette configuration garantit qu'une lecture ne renvoie pas une valeur plus ancienne qu'une écriture confirmée, selon les hypothèses du projet. En effet, une écriture n'est confirmée que lorsque les trois répliques ont accepté la nouvelle valeur. Ainsi, chacune d'elles possède la même version de la donnée et peut répondre correctement à une lecture.

Cette approche privilégie donc la cohérence des données, mais au prix d'une disponibilité en écriture potentiellement réduite lorsqu'une des répliques devient indisponible.

# 6. Reconfiguration et tolérance aux pannes

Chaque clé possède un responsable principal unique (le premier serveur de sa liste de préférence). Si ce serveur propriétaire est retiré du système ou tombe en panne, c'est le premier serveur encore actif qui le suit dans la liste qui reprend ce rôle de responsable.

Lorsqu'un serveur rejoint le système, le processus Membership met à jour la liste des serveurs actifs et informe les serveurs du changement. Lorsqu'un serveur tombe en panne, sa déconnexion est détectée grâce à la surveillance des nœuds Erlang. Le serveur est alors retiré de la liste des membres. Le système suppose que cette détection est exacte (un événement `:nodedown` signifie que le serveur est réellement hors service).

Après chaque changement, le mécanisme de rééquilibrage réorganise les données selon les nouvelles listes de serveurs responsables de chaque clé. Chaque serveur examine ses données locales, mais seul le premier serveur de l'ancienne liste qui est encore actif prend en charge la redistribution. Pour limiter le nombre d'échanges réseau et de confirmations, les clés à transférer vers un même serveur sont regroupées par lot plutôt qu'envoyées une par une. Il transfère les nouvelles copies aux serveurs concernés, puis demande la suppression des copies devenues inutiles.

Pour éviter de perdre des clés pendant cette opération, le système applique la règle de copier avant de supprimer. Les nouvelles copies doivent être transférées et confirmées avant que les anciennes soient supprimées. Comme ça, une clé ne devrait jamais être absente de tous les serveurs pendant un rééquilibrage.

Lorsqu'un serveur quitte volontairement le système, le mécanisme est différent : il transfère d'abord ses données aux serveurs qui devront les conserver. Ce n'est qu'après la confirmation des transferts qu'il annonce son départ. Si un transfert échoue, le départ est interrompu.

Cependant, une deuxième panne pendant la répartition peut compromettre la disponibilité et même entraîner une perte de données. Avec trois copies initiales, après une première panne, deux copies peuvent encore exister. Mais si un deuxième serveur tombe en panne avant que la troisième copie soit reconstruite, il peut ne rester qu'une seule copie. Si ce dernier tombe également en panne, la clé est perdue. De plus, le mécanisme de rééquilibrage ne garantit pas à lui seul la reprise automatique d'un transfert interrompu.

# 7. Limites de l'hypothèse de quiescence

Le système suppose qu'aucune écriture n'est effectuée pendant un changement de configuration, car les données sont en cours de redistribution entre les serveurs. Pendant ce moment, certaines clés peuvent changer de serveurs responsables et les copies ne sont pas forcément disponibles. Une écriture en même temps que le rééquilibrage pourrait donc entrer en conflit avec le transfert des anciennes données.

Par exemple, si on suppose qu'une clé possède initialement la valeur "exemple_1" sur trois serveurs. Lorsqu'un nouveau serveur rejoint le cluster, le rééquilibrage récupère les anciennes données pour les transférer vers les nouveaux serveurs responsables. Si un client écrit en même temps une nouvelle valeur "exemple_2", cette écriture peut être enregistrée sur les répliques. Cependant, le rééquilibrage peut ensuite transférer l'ancienne valeur "exemple_1" et l'enregistrer. L'ancienne valeur risque d'écraser "exemple_2", même si l'écriture du client avait été confirmée.

Une solution simple est donc de bloquer temporairement les écritures pendant les changements de configuration. Le système attend que le rééquilibrage soit terminé avant d'autoriser de nouvelles écritures. On pourrait faire une solution un peu plus avancée qui consisterait à associer un numéro de version à chaque valeur et à n'accepter une copie que si sa version est plus récente que celle déjà stockée. Cela permettrait d'éviter qu'une ancienne valeur transférée pendant le rééquilibrage écrase une écriture plus récente.

# 8. Évaluation des performances

Pour évaluer les performances du système, on a mesuré le temps d'exécution des opérations `put` et `get`. Les tests ont été réalisés avec 4 serveurs actifs, un routeur et un facteur de réplication de 3. Nous avons effectué trois séries de mesures, chacune comprenant 100 écritures et 100 lectures successives.

Voici les résultats :

Série       Temps moyen d'un put        Temps moyen d'un get

1           0.62620 ms                  0.41399 ms

2           0.60986 ms                  0.39887 ms

3           0.63939 ms                  0.40396 ms

Moyenne     0.62515 ms                  0.40561 ms

Les résultats montrent que les opérations `get` sont en moyenne environ 1,54 fois plus rapides que les opérations `put`. Cette différence peut s'expliquer principalement par le mécanisme de réplication. Lors d'un `put`, le routeur envoie la valeur aux trois serveurs responsables de la clé en parallèle, puis attend la confirmation des trois serveurs. Par contre, lors d'un `get`, le routeur consulte les réplicas dans l'ordre de préférence et s'arrête dès qu'il trouve une copie disponible.

Concrètement, le temps d'exécution d'une opération se répartit entre plusieurs étapes : le calcul des scores Rendezvous Hashing sur le routeur pour identifier les serveurs responsables, l'envoi et la réception des messages entre les nœuds via la distribution Erlang, l'accès au stockage local en mémoire dans le processus Server, ainsi que l'attente des réponses des réplicas (plus longue pour `put`, car il faut attendre les trois confirmations, alors que `get` s'arrête dès la première réponse).

# 9. Discussion et limites

Tous les tests mis à disposition ont été passés, ainsi que des tests supplémentaires personnels et manuels pour vérifier le comportement du cluster en direct (arrêt brutal d'un serveur, départ propre, ajout d'un nouveau serveur, etc.).

Nous présentons maintenant les principales limites rencontrées lors de l'élaboration de ce projet. Un premier problème concerne les mises à jour effectuées pendant un rééquilibrage : une valeur transférée lors du rééquilibrage peut écraser une mise à jour effectuée en parallèle.

Un autre problème vient de l'absence d'horodatage ou de version sur les clés : on ne sait pas quand une clé a été insérée ou mise à jour, mais uniquement sur quels serveurs elle doit être placée.

Enfin, le problème majeur reste la persistance des données. Comme les données sont conservées uniquement en RAM, si tous les serveurs s'arrêtent en même temps, toutes les clés sont perdues définitivement. L'ajout d'une persistance sur disque fait donc partie des premières améliorations à envisager.

# 10. Références et utilisation de l'IA

Pour ce projet, nous n'avons pas utilisé de sources externes particulières, car les consignes et les éléments théoriques fournis étaient déjà clairs et suffisants.

En revanche, nous avons utilisé l'intelligence artificielle pour plusieurs raisons. Elle nous a d'abord aidés à comprendre le code existant, notamment le module Membership, dont certaines subtilités étaient complexes. Elle nous a également permis de découvrir des fonctions Elixir que nous ne connaissions pas encore afin de débloquer certains points lors de l'implémentation.

Enfin, une fois le rapport entièrement rédigé, nous l'avons utilisée pour relire le texte et corriger les fautes d'orthographe.