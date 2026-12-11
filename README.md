# PageRank

Khalil MHEDHBI, Ilef MHABRECH, Yanis DABIN (M2 ATAL, Nantes Université)

Large Scale Data Management, Pascal Molli.

Nous calculons le PageRank et le PageRank personnalisé depuis Nantes sur le graphe des liens de Wikipédia avec les DataFrames PySpark. Nous comparons les classements et les temps de calcul sur trois configurations de cluster.

## Données

Le fichier [WikiLinkGraphs](https://zenodo.org/records/2539424) du 1er mars 2018 contient les liens de Wikipédia en anglais, redirections résolues. Chaque ligne du TSV donne l’identifiant et le titre des deux articles reliés. Après suppression des doublons, le graphe compte 13 685 337 pages et 163 380 007 liens orientés. Parmi ces pages, 16 420 sont sans lien sortant. Nantes (67453) a 585 liens sortants.

Spark ne peut pas découper le fichier GZIP de 2,4 Go pour le lire en parallèle. Une seule tâche lit donc l’archive. Nous la convertissons une fois en plusieurs fichiers Parquet répartis sur 96 partitions. Les workers peuvent ensuite les lire simultanément.

Pour le premier essai, nous retenons environ 10 % des liens avec le filtre `pmod(hash(source, destination), 10) = 0`. La sélection est reproductible sur les différents clusters. Nous recalculons ensuite les degrés sur cet échantillon de liens. Il contient 6 174 745 pages et 16 338 493 liens. Il comporte davantage de pages sans sortie que le graphe complet, car le filtre peut retirer tous les liens sortants d’une page.

## PageRank et PPR

Le PR donne à chaque page un score global dans le réseau de liens de Wikipédia. Le PPR reprend le même calcul en privilégiant Nantes. Avec le ratio PPR/PR, nous pouvons comparer les deux scores d’une même page. Un ratio de 2 indique que son score double quand la téléportation cible Nantes.

Nous initialisons les rangs avec le vecteur de téléportation v. Pour le PR, v est uniforme sur les N pages. Pour le PPR, toute sa masse est sur Nantes. C’est la seule différence entre les deux calculs.

À chaque itération, une page répartit 85 % de son rang à parts égales entre ses liens sortants. Les 15 % restants suivent v. Une page sans sortie redistribue tout son rang selon v. Nous appliquons 20 fois la formule suivante.

```text
r_nouveau(p) = 0,15 × v(p) + 0,85 × (somme des contributions reçues + v(p) × masse des pages sans sortie)
contribution de u vers p = r(u) / degré_sortant(u)
```

## Classements de 2018

Les [rapports Spark](results/2018/1.0) donnent les mêmes classements à 2, 4 et 6 workers malgré les possibles écarts d’arrondi. Les [scores](results/2018/1.0/top20.txt) ci-dessous proviennent du calcul à 2 workers après 20 itérations. Nous n’avons pas vérifié la convergence.

### Top 20 du PageRank classique

| Rang | Identifiant de la page | Titre de l’article | Score PR |
| ---: | ---: | --- | ---: |
| 1 | 3434750 | United States | 1,41488e-03 |
| 2 | 32927 | World War II | 6,55101e-04 |
| 3 | 31717 | United Kingdom | 6,18782e-04 |
| 4 | 11867 | Germany | 5,57522e-04 |
| 5 | 30680 | The New York Times | 5,27306e-04 |
| 6 | 10568 | Association football | 5,26108e-04 |
| 7 | 68253 | List of sovereign states | 5,23867e-04 |
| 8 | 273285 | Race and ethnicity in the United States Census | 5,00177e-04 |
| 9 | 14533 | India | 4,91729e-04 |
| 10 | 5042916 | Canada | 4,68660e-04 |
| 11 | 645042 | New York City | 4,43385e-04 |
| 12 | 11039790 | Animal | 4,12255e-04 |
| 13 | 606848 | Catholic Church | 4,09475e-04 |
| 14 | 5405 | China | 4,06427e-04 |
| 15 | 4689264 | Australia | 3,97096e-04 |
| 16 | 14532 | Italy | 3,87554e-04 |
| 17 | 17867 | London | 3,85010e-04 |
| 18 | 15573 | Japan | 3,82686e-04 |
| 19 | 25391 | Russia | 3,79828e-04 |
| 20 | 9316 | England | 3,79729e-04 |

Sur Wikipédia en anglais en 2018, *United States* est la page la plus centrale selon le PR. Le nombre de liens entrants ne suffit pas à expliquer ce résultat. Deux pages qui citent les États-Unis peuvent leur transmettre des parts de rang très différentes, selon leur propre rang et le nombre de liens entre lesquels elles le partagent. La présence de *List of sovereign states* parmi les premiers articles illustre bien ce que mesure le calcul. Une liste peut occuper une place centrale au même titre qu’un pays ou un événement historique. Pour savoir quels articles contribuent le plus au rang des États-Unis, il faudrait examiner les liens entrants de cette page et le poids de chaque contribution.

### Top 20 du PageRank personnalisé depuis Nantes

| Rang | Identifiant de la page | Titre de l’article | Score PPR |
| ---: | ---: | --- | ---: |
| 1 | 67453 | Nantes | 1,52199e-01 |
| 2 | 38523 | Departments of France | 1,90915e-03 |
| 3 | 410219 | Communes of France | 1,69093e-03 |
| 4 | 22989 | Paris | 1,22191e-03 |
| 5 | 32927 | World War II | 1,06061e-03 |
| 6 | 90579 | Loire-Atlantique | 1,04682e-03 |
| 7 | 31464821 | Loire | 1,03958e-03 |
| 8 | 3434750 | United States | 1,03771e-03 |
| 9 | 38748 | Brittany | 8,41761e-04 |
| 10 | 198748 | Pays de la Loire | 8,36221e-04 |
| 11 | 11867 | Germany | 8,25065e-04 |
| 12 | 31717 | United Kingdom | 8,07289e-04 |
| 13 | 196444 | Communes of the Loire-Atlantique department | 7,64816e-04 |
| 14 | 74493 | Prefectures in France | 7,19476e-04 |
| 15 | 14532 | Italy | 6,88699e-04 |
| 16 | 40888948 | Marseille | 6,80794e-04 |
| 17 | 17730 | Latin | 6,64769e-04 |
| 18 | 1570341 | Nantes Metropolis | 6,44372e-04 |
| 19 | 11188 | French Revolution | 6,37783e-04 |
| 20 | 26667 | Spain | 5,99416e-04 |

La première place de Nantes tient en grande partie à notre choix de départ. À chaque tour, la téléportation lui attribue à elle seule 15 % du rang total. Parmi les autres pages bien classées, on trouve la Loire-Atlantique, mais aussi des articles plus généraux sur les communes et les départements de France. Le PPR fait aussi ressortir des articles sans lien évident avec Nantes. Au fil des tours, le rang transmis depuis Nantes se propage le long de plusieurs liens successifs. *United States* reste ainsi bien classée en PPR même si son score est plus faible qu’en PR. Une place élevée dans le classement personnalisé ne suffit donc pas à établir qu’une page est particulièrement liée à Nantes.

### Top 20 du ratio PPR/PR

| Rang | Identifiant de la page | Titre de l’article | Score PR | Score PPR | Ratio PPR/PR |
| ---: | ---: | --- | ---: | ---: | ---: |
| 1 | 67453 | Nantes | 1,08200e-05 | 1,52199e-01 | 14066,49 |
| 2 | 2426951 | Brittany (region) | 2,67225e-08 | 2,21145e-04 | 8275,60 |
| 3 | 15757179 | Château des Ducs de Bretagne | 2,67225e-08 | 2,21145e-04 | 8275,60 |
| 4 | 34872912 | Ile de Nantes | 2,67225e-08 | 2,21145e-04 | 8275,60 |
| 5 | 18002187 | West France | 2,81676e-08 | 2,21152e-04 | 7851,29 |
| 6 | 3126238 | Passage Pommeraye | 2,85742e-08 | 2,23470e-04 | 7820,68 |
| 7 | 41532084 | Coupes de France | 2,85313e-08 | 2,21151e-04 | 7751,19 |
| 8 | 27729729 | Palais de la Bourse (Nantes) | 3,13854e-08 | 2,35794e-04 | 7512,84 |
| 9 | 54412906 | Cantons of Nantes | 2,95631e-08 | 2,21656e-04 | 7497,73 |
| 10 | 24309540 | Paul-Louis Rossi | 3,02483e-08 | 2,21343e-04 | 7317,53 |
| 11 | 42457253 | Fouace | 3,10759e-08 | 2,21210e-04 | 7118,37 |
| 12 | 32688942 | Île de Nantes | 6,12285e-08 | 4,10901e-04 | 6710,94 |
| 13 | 24437379 | Tour Bretagne | 3,56891e-08 | 2,27865e-04 | 6384,73 |
| 14 | 47475651 | Johanna Rolland | 3,85585e-08 | 2,40229e-04 | 6230,25 |
| 15 | 37841509 | Order of the Ladies of the Cord | 3,66281e-08 | 2,22534e-04 | 6075,49 |
| 16 | 11586986 | Estuaire (biennale) | 3,68139e-08 | 2,23476e-04 | 6070,44 |
| 17 | 3379422 | A Little Tour in France | 3,69708e-08 | 2,21299e-04 | 5985,76 |
| 18 | 45138510 | Timeline of Nantes | 3,85893e-08 | 2,21428e-04 | 5738,07 |
| 19 | 40827317 | École de design Nantes Atlantique | 4,41728e-08 | 2,31949e-04 | 5250,95 |
| 20 | 15810211 | Piriac-sur-Mer | 4,32155e-08 | 2,26532e-04 | 5241,91 |

Le Passage Pommeraye permet de comprendre l’intérêt de comparer chaque page à son propre PR. Il reçoit moins de rang depuis Nantes que *United States*, mais ce score représente environ 7 821 fois son rang global. Le PPR brut indique où se concentre le rang depuis Nantes. Le ratio fait ressortir des pages pour lesquelles le choix de Nantes change fortement le résultat, y compris des lieux qui pèsent peu à l’échelle de Wikipédia.

Un PR très faible peut toutefois suffire à produire un grand ratio, même si la page reçoit peu de rang depuis Nantes. Nous retenons donc les pages de PR positif dont le PPR atteint au moins la moyenne, soit 1/N (environ 7,31 × 10⁻⁸). Il faut aussi lire ce classement à l’échelle des articles. *Ile de Nantes* et *Île de Nantes* y occupent deux places parce que le graphe distingue leurs identifiants.

## Partitionnement et plan Spark

Dans `src/pagerank.py`, nous utilisons les DataFrames PySpark pour construire le graphe et calculer les rangs. Chaque lien porte le poids inverse du degré sortant. Nous ajoutons pour chaque page une contribution de poids zéro vers elle-même. Ainsi, même sans lien entrant, elle reste présente après le regroupement. Cette ligne porte aussi l’indicateur de page sans sortie. À chaque tour, `Observation` mesure la somme des rangs, la masse des pages sans sortie et le nombre de pages pendant l’action de checkpoint.

Nous reprenons la jointure locale du cours MapReduce. Une page garde les mêmes liens sortants pendant les 20 tours. Seul son rang change. Nous répartissons donc les liens et les rangs initiaux avec le même hachage de l’identifiant source, sur 96 partitions. Chaque tâche peut associer le rang d’une page à ses liens dans sa propre partition. Le cache permet de réutiliser les liens déjà triés à chaque tour. Le co-partitionnement évite de les redistribuer pour retrouver le rang correspondant. Mettre les liens en cache sans les organiser par source ne suffirait pas à garantir cette jointure locale.

Nous désactivons l’AQE pour garder ce découpage et le broadcast automatique pour conserver une jointure par tri-fusion. Les 96 partitions restent les mêmes dans toutes les configurations pour faciliter la comparaison.

Après la jointure, la clé devient la destination. Plusieurs sources situées dans des partitions différentes peuvent viser la même page. Spark doit donc redistribuer les sommes partielles. Cette agrégation partitionne les nouveaux rangs par identifiant de page pour le tour suivant. Un `checkpoint(eager=True)` les écrit sur HDFS dans le cluster et coupe la lignée. Le tour suivant relit ces rangs sans reconstruire tous les tours précédents. Le cache des liens évite des lectures répétées, tandis que le checkpoint évite que le plan s’allonge à chaque itération.

Voici le plan du PR enregistré au deuxième tour sur le graphe complet avec deux workers. Il montre l’état après un premier checkpoint.

```text
== Physical Plan ==
CollectMetrics PR_2, [sum(rank#1300) AS mass#1305, sum((rank#1300 * cast(dangling#1296 as double))) AS dangling_mass#1307, count(1) AS pages#1309L]
+- *(4) HashAggregate(keys=[page#1285L], functions=[sum(c#1286), max(dangling#796)])
   +- Exchange hashpartitioning(page#1285L, 96), ENSURE_REQUIREMENTS, [plan_id=549]
      +- *(3) HashAggregate(keys=[page#1285L], functions=[partial_sum(c#1286), partial_max(dangling#796)])
         +- *(3) Project [dest#139L AS page#1285L, (rank#1153 * weight#795) AS c#1286, dangling#796]
            +- *(3) SortMergeJoin [page#138L], [page#1138L], Inner
               :- *(1) Filter isnotnull(page#138L)
               :  +- InMemoryTableScan [page#138L, dest#139L, weight#795, dangling#796], [isnotnull(page#138L)]
               :        +- InMemoryRelation [page#138L, dest#139L, weight#795, dangling#796], StorageLevel(disk, memory, deserialized, 1 replicas)
               :              +- *(1) Scan ExistingRDD[page#138L,dest#139L,weight#795,dangling#796]
               +- *(2) Sort [page#1138L ASC NULLS FIRST], false, 0
                  +- *(2) Project [page#1138L, rank#1153]
                     +- *(2) Filter isnotnull(page#1138L)
                        +- *(2) Scan ExistingRDD[page#1138L,rank#1153,dangling#1149]
```

Le plan se lit de bas en haut. Ses deux entrées alimentent `SortMergeJoin` sans `Exchange`. Le `Sort` des rangs est local à chaque partition. Le seul `Exchange` est entre les deux agrégations, après le renommage de `dest` en `page`. Le programme vérifie le plan à chaque itération. Les dix plans archivés (tour 2 de chaque algorithme pour les cinq essais) présentent cette structure. On voit ainsi que le co-partitionnement évite un échange avant la jointure. Pour chiffrer le temps gagné grâce au co-partitionnement, il aurait fallu chronométrer aussi une version sans cette optimisation. [Implémentation](src/pagerank.py)

## Validation sur sept pages

Le graphe de test contient une page sans sortie, une page sans entrée, une boucle, une composante séparée et un lien fourni deux fois. Nous comparons les rangs page par page avec NetworkX, en imposant les mêmes 20 mises à jour et la même redistribution des puits. Pour le PPR de ce petit graphe, la graine est la page 1. Le test exige une erreur absolue maximale inférieure à 10⁻¹⁰ et une somme des rangs égale à 1 à 10⁻⁸ près. Les erreurs maximales mesurées sont de 2,78 × 10⁻¹⁷ en PR et de 5,55 × 10⁻¹⁷ en PPR. Le [résultat du test](results/tests/networkx_validation.json) donne les deux scores et leur écart pour chaque page.

Sur les quatre essais de 2018 et celui de 2008, nous avons aussi vérifié les 20 itérations de chaque algorithme, soit 200 itérations au total. Le nombre de pages reste constant pour chaque graphe et l’écart maximal entre la somme des rangs et 1 reste inférieur à 4,25 × 10⁻¹².

## Performances sur Dataproc

Le lanceur configure un master et 2, 4 ou 6 workers de type `n2-standard-4` (4 vCPU, 16 Go de mémoire par machine), avec des disques de démarrage de 100 Go. Cela représente respectivement 3, 5 ou 7 machines et 12, 20 ou 28 vCPU. Il demande un exécuteur par worker, 3 cœurs et 8 Go par exécuteur, avec allocation dynamique désactivée. L’image configurée par défaut est `2.2-debian12`. Les rapports indiquent Spark 3.5.3 et 96 partitions dans les cinq essais.

Toutes les durées ci-dessous sont en secondes. La préparation commence à la lecture Parquet et inclut la construction, le partitionnement et la matérialisation du graphe. L’initialisation écrit le premier vecteur de rangs. Chaque durée d’itération inclut les contrôles et le checkpoint. Le script de conversion affiche séparément sa durée GZIP → Parquet, mais nous ne l’avons retrouvée ni dans les résultats ni dans les journaux locaux.

### Premier essai sur 10 % des liens

Avec 2 workers, la préparation prend 134,31 s. L’initialisation dure 1,84 s pour le PR et 1,41 s pour le PPR. Un tour prend en moyenne 9,79 s en PR et 9,16 s en PPR.

### Graphe complet de 2018

| Workers | Préparation | Init. PR | Init. PPR |
|---:|---:|---:|---:|
| 2 | 604,87 | 2,56 | 2,89 |
| 4 | 255,22 | 1,36 | 1,50 |
| 6 | 217,71 | 1,38 | 1,03 |

![Préparation et durée moyenne par tour](img/execution_times_2018_1.0.png)

À 6 workers, préparer le graphe prend presque autant de temps que les 20 tours de PR. Ce coût compte dans la durée de l’expérience, mais nous ne le payons qu’une fois puisque le PPR réutilise les mêmes liens.

Les classements du PR et du PPR diffèrent nettement, alors que leurs durées moyennes restent à moins de 0,6 s l’une de l’autre par tour. Concentrer la téléportation sur Nantes change les valeurs propagées. Spark parcourt toujours les mêmes liens, joint les mêmes partitions et additionne les contributions par destination. La proximité des temps est donc cohérente avec le travail demandé aux workers. Le léger avantage systématique du PPR est plus difficile à interpréter. Nous l’exécutons toujours en second, dans un environnement déjà initialisé où des partitions peuvent encore être en mémoire. Avec cet ordre fixe, nous ne pouvons pas isoler cet effet.

Nous calculons le speedup en divisant la durée des 20 tours à 2 workers par la durée des mêmes tours avec la configuration étudiée, hors préparation et initialisation. À charge constante, une accélération linéaire donnerait un facteur égal au nombre de workers divisé par deux.

| Workers | PR, 20 tours | PR par tour (moy.) | PPR, 20 tours | PPR par tour (moy.) | Speedup PR | Speedup PPR |
|---:|---:|---:|---:|---:|---:|---:|
| 2 | 859,01 | 42,95 | 847,24 | 42,36 | 1,00 | 1,00 |
| 4 | 338,65 | 16,93 | 327,61 | 16,38 | 2,54 | 2,59 |
| 6 | 280,70 | 14,04 | 270,07 | 13,50 | 3,06 | 3,14 |

![Accélération par rapport à deux workers](img/speedup_2018_1.0.png)

Avec 4 workers, les 20 tours prennent moins de la moitié du temps mesuré avec 2 workers. Même le tour de PR le plus lent à 4 workers (19,96 s) dure moins de la moitié du tour le plus rapide à 2 workers (41,26 s). Ajouter deux exécuteurs double à la fois le nombre de cœurs et la mémoire disponible à l’échelle du cluster. Si davantage de partitions du graphe tiennent en mémoire, chaque tour peut relire ses liens en cache sans passer aussi souvent par le disque. Les agrégations pourraient aussi écrire moins de données intermédiaires sur disque (*disk spill*). Ces deux mécanismes expliqueraient comment le gain peut dépasser la référence linéaire. Les rapports ne mesurent ni l’occupation du cache ni le volume de spill.

De 4 à 6 workers, nous mobilisons 50 % de ressources supplémentaires pour réduire de 17 à 18 % le temps des 20 tours, contre 33 % si le gain était proportionnel. Avec 96 partitions dans les deux cas, les cœurs supplémentaires permettent d’exécuter davantage de tâches en parallèle. Ils ne suppriment ni les communications entre machines lors du shuffle par destination, ni l’attente des dernières tâches avant de terminer le checkpoint sur HDFS. À mesure que le calcul local raccourcit, ces étapes peuvent représenter une plus grande part du tour.

Dans ces essais, 6 workers donnent le délai le plus court, mais le gain des deux derniers workers est plus modeste que celui des deux précédents. Le choix du nombre de workers dépend donc du temps que l’on souhaite gagner et des ressources que l’on peut y consacrer. Nous n’avons exécuté le calcul qu’une fois par configuration. Les 20 tours partagent le même cache et ne constituent pas des répétitions indépendantes. Sans mesures du réseau ni des entrées-sorties par étape, nous ne pouvons pas attribuer le ralentissement des gains à un coût précis.

## Comparaison avec 2008

Nous comparons les deux graphes complets de Wikipédia en anglais au 1er mars, à partir des rapports Spark à 4 workers. Les tailles des archives compressées proviennent de [WikiLinkGraphs](https://zenodo.org/records/2539424).

| Graphe | 2008 | 2018 |
|---|---:|---:|
| Archive GZIP | 643,1 Mo | 2,4 Go |
| Pages | 3 676 126 | 13 685 337 |
| Liens | 50 270 571 | 163 380 007 |
| Pages sans lien sortant | 204 408 | 16 420 |
| Liens sortants de Nantes | 162 | 585 |
| Seuil PPR du classement par ratio (1/N) | 2,72 × 10⁻⁷ | 7,31 × 10⁻⁸ |

En dix ans, le nombre de pages a été multiplié par 3,72 et le nombre de liens par 3,25. Le nombre moyen de liens sortants par page baisse donc légèrement, de 13,7 à 11,9. Les pages sans sortie deviennent aussi beaucoup plus rares, passant de 5,56 % à 0,12 % des pages. Nantes, de son côté, pointe vers 423 pages de plus.

Les tableaux reprennent les titres de chaque instantané dans l’ordre des rapports à 4 workers. Dans chaque tableau, l’italique signale les articles présents dans les deux top 20, quel que soit leur rang. Nous les comparons par identifiant de page.

### Comparaison des top 20 du PageRank classique

| Rang | 2008 | 2018 |
|---:|---|---|
| 1 | *United States* | *United States* |
| 2 | *United Kingdom* | *World War II* |
| 3 | 2007 | *United Kingdom* |
| 4 | *Germany* | *Germany* |
| 5 | 2006 | The New York Times |
| 6 | *England* | Association football |
| 7 | *Race and ethnicity in the United States Census* | List of sovereign states |
| 8 | *Canada* | *Race and ethnicity in the United States Census* |
| 9 | 2005 | *India* |
| 10 | *World War II* | *Canada* |
| 11 | *Australia* | New York City |
| 12 | 2004 | Animal |
| 13 | *Japan* | Catholic Church |
| 14 | English language | China |
| 15 | *India* | *Australia* |
| 16 | *Italy* | *Italy* |
| 17 | 2003 | *London* |
| 18 | *London* | *Japan* |
| 19 | Spain | Russia |
| 20 | 2001 | *England* |

### Comparaison des top 20 du PPR depuis Nantes

| Rang | 2008 | 2018 |
|---:|---|---|
| 1 | *Nantes* | *Nantes* |
| 2 | *Departments of France* | *Departments of France* |
| 3 | *Communes of France* | *Communes of France* |
| 4 | *United States* | *Paris* |
| 5 | *Germany* | World War II |
| 6 | 2007 | *Loire-Atlantique* |
| 7 | England | Loire |
| 8 | *Loire-Atlantique* | *United States* |
| 9 | *Paris* | *Brittany* |
| 10 | 2006 | *Pays de la Loire* |
| 11 | Nantes Cathedral | *Germany* |
| 12 | Château des ducs de Bretagne | United Kingdom |
| 13 | Claude Cahun | Communes of the Loire-Atlantique department |
| 14 | *Brittany* | Prefectures in France |
| 15 | 2005 | Italy |
| 16 | French language | Marseille |
| 17 | *Latin* | *Latin* |
| 18 | London | Nantes Metropolis |
| 19 | 2004 | French Revolution |
| 20 | *Pays de la Loire* | Spain |

### Comparaison des top 20 du ratio PPR/PR

| Rang | 2008 | 2018 |
|---:|---|---|
| 1 | *Nantes* | *Nantes* |
| 2 | Alain Barbe-Torte | Brittany (region) |
| 3 | *Passage Pommeraye* | Château des Ducs de Bretagne |
| 4 | Castle of the Dukes of Brittany | Ile de Nantes |
| 5 | Nantes cathedral | West France |
| 6 | Théâtre Graslin | *Passage Pommeraye* |
| 7 | Université de Nantes | Coupes de France |
| 8 | Chronicle of Nantes | Palais de la Bourse (Nantes) |
| 9 | Notre-Dame-des-Landes | Cantons of Nantes |
| 10 | Machines of the Isle of Nantes | Paul-Louis Rossi |
| 11 | La Roche sur Yon | Fouace |
| 12 | Lucy Schwob | Île de Nantes |
| 13 | Duchess of Brittany | Tour Bretagne |
| 14 | Jean Graton | Johanna Rolland |
| 15 | École des mines de Nantes | Order of the Ladies of the Cord |
| 16 | Préfectures in France | Estuaire (biennale) |
| 17 | Claire Bretécher | A Little Tour in France |
| 18 | Jean-Marc Ayrault | Timeline of Nantes |
| 19 | Tri Yann | École de design Nantes Atlantique |
| 20 | Nantes Atlantique Airport | Piriac-sur-Mer |

### Le centre de Wikipédia et le voisinage de Nantes ont-ils changé en dix ans ?

United States reste au centre de Wikipédia en anglais selon le PR. Alors que le nombre de pages a été multiplié par 3,72, douze identifiants figurent toujours parmi les vingt premiers. Ce noyau comprend notamment United Kingdom, Germany et Japan, ainsi qu’un sujet international comme World War II. Des articles de domaines très différents peuvent renvoyer à un même pays ou à un même événement. Le maintien de ces pages en tête suggère qu’elles continuent de recevoir une part importante du rang transmis à travers le graphe, même si les sources de ces contributions ont pu changer.

On retrouve donc en grande partie les mêmes articles en tête, même si leurs positions changent. Seuls United States, Germany et Italy conservent exactement leur position. World War II passe de la dixième à la deuxième place, tandis qu’England recule de la sixième à la vingtième. Ces deux instantanés montrent qu’un noyau peut persister malgré la croissance du graphe. Ils ne suffisent pas à en faire une propriété générale de PageRank.

En 2008, six pages du top 20 du PR correspondent à des années calendaires (2007, 2006, 2005, 2004, 2003 et 2001). Les quatre plus récentes figurent aussi dans le PPR depuis Nantes. En 2018, aucune année ne figure dans ces deux top 20. En dix ans, les articles ont pu renvoyer à dix années supplémentaires, chacune avec sa propre page. En 2008, des articles sur une élection, une compétition ou la sortie d’un film pouvaient tous transmettre du rang à *2007* par un lien sur la date. Si, en 2018, les références se répartissent entre davantage d’années, le calendrier dans son ensemble peut rester très présent sans qu’une année concentre assez de rang pour entrer dans le top 20.

La façon de rédiger les liens compte aussi. Mentionner une date en texte simple ou créer un lien vers la page de l’événement ne transmet aucun rang directement à la page de l’année. Même à nombre de liens entrants égal, leur poids dépend du rang des pages sources et du nombre de liens sortants entre lesquels elles le partagent. Nos résultats montrent qu’en 2018, d’autres pages devancent toutes les pages d’années dans ces classements. Distinguer une dispersion des références, un changement d’habitudes éditoriales et une progression des autres sujets demanderait d’examiner les liens entrants aux deux dates. Le classement renseigne ainsi sur la place des années dans le réseau de liens, indépendamment de leur importance historique.

![Articles présents dans le même top 20 en 2008 et en 2018](img/comparison_2008_2018_1.0.png)

Les pages sur les divisions administratives françaises restent en tête du PPR depuis Nantes. Nantes reçoit la téléportation à chaque tour, ce qui aide à comprendre sa première place aux deux dates. Le maintien de Departments of France et de Communes of France aux deux places suivantes est plus instructif, car ces pages reçoivent leur rang par les liens. Parmi les dix pages communes aux deux top 20 du PPR, seules les trois premières et *Latin* (17ᵉ) gardent leur rang. Pays de la Loire passe ainsi de la vingtième à la dixième place. La présence simultanée de Loire-Atlantique et de United States rappelle que le score brut dépend à la fois des chemins issus de Nantes et de la centralité des pages qu’ils rejoignent.

Le ratio indique quelles pages gagnent le plus en proportion de leur PR quand la téléportation cible Nantes. En 2018, le Passage Pommeraye est absent du top 20 du PPR brut et pourtant sixième au ratio. Il était troisième en 2008. Les deux seuls identifiants communs sont donc Passage Pommeraye et Nantes, et seule Nantes garde son rang. Le Théâtre Graslin et les Machines of the Isle of Nantes ressortent en 2008, le Palais de la Bourse et la Tour Bretagne en 2018. Le thème du patrimoine nantais reste reconnaissable alors que les pages qui le représentent le mieux selon cette mesure changent. Un changement du PPR local, du PR global ou du seuil d’admission (1/N) peut modifier ce classement.

Le château des ducs de Bretagne montre aussi la limite d’une comparaison par identifiant. Le même monument figure au quatrième rang du ratio en 2008 sous le titre *Castle of the Dukes of Brittany* (12482226), puis au troisième en 2018 sous le titre *Château des Ducs de Bretagne* (15757179). Il compte donc comme une sortie et une entrée. Les mêmes pages administratives restent en tête du PPR, mais les articles que le ratio associe le plus fortement à Nantes ont beaucoup changé en dix ans. Ces mouvements décrivent les pages et les liens des deux graphes. À eux seuls, ils ne permettent de dater ni la création d’un article ni un changement dans la ville.

Les scores complets figurent dans les top 20 de [2008](results/2008/1.0/top20.txt) et de [2018](results/2018/1.0/top20.txt). Le [comparatif à 4 workers](results/comparison_2008_2018_1.0.txt) détaille les rangs aux deux dates, les entrées et les sorties.

### Temps de calcul à 4 workers

| Année | Préparation (s) | PR, 20 tours (s) | PR par tour (s) | PPR, 20 tours (s) | PPR par tour (s) |
|---|---:|---:|---:|---:|---:|
| 2008 | 131,54 | 131,88 | 6,59 | 122,21 | 6,11 |
| 2018 | 255,22 | 338,65 | 16,93 | 327,61 | 16,38 |

![Préparation et durée moyenne par itération en 2008 et 2018 à 4 workers](img/performance_2008_2018_1.0.png)

Nous utilisons la même configuration pour les deux graphes, avec quatre workers et 96 partitions. En 2018, les 20 tours prennent environ 2,6 fois plus de temps pour les deux algorithmes, alors que le nombre de liens a été multiplié par 3,25. Chaque lien produit bien une contribution, mais le temps d’un tour dépend aussi de la façon dont Spark distribue le travail. Avec le même nombre de partitions, le lancement des tâches peut peser proportionnellement moins lourd quand chacune traite plus de liens. En revanche, regrouper les contributions par destination et écrire les rangs de toutes les pages au checkpoint reste nécessaire à chaque tour.

La préparation augmente moins vite que les itérations d’une année à l’autre. Construire et partitionner le graphe est un coût payé une seule fois, alors que le surcoût de chaque tour se répète vingt fois en PR, puis vingt fois en PPR. C’est ce qui rend la réutilisation des liens déjà partitionnés particulièrement intéressante sur le grand graphe. Avec une exécution par année et des durées mesurées pour des étapes entières, nous pouvons comparer ces coûts, mais pas isoler la part du lancement des tâches, des échanges ou des écritures.

## Reproduction

Depuis la racine du dépôt, sous Linux ou WSL avec Java 17 et Python 3.11, lancer le test local et régénérer les figures et les classements.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python" SPARK_LOCAL_IP=127.0.0.1
PYSPARK_SUBMIT_ARGS="--master local[2] pyspark-shell" python -m pytest -q tests/test_pagerank.py
python scripts/plot_results.py --year 2008 --fraction 1.0
python scripts/plot_results.py --year 2018 --fraction 1.0
```

[prepare_data.py](src/prepare_data.py) convertit les données. [pagerank.py](src/pagerank.py) construit le graphe et calcule les deux rangs. Les deux scripts prennent `--input`, `--output` et `--partitions`. Le second accepte aussi `--checkpoint-dir` (obligatoire), `--fraction` et `--seed-page`. Le [lanceur Dataproc](scripts/run_dataproc.sh) renseigne ces arguments. Le [script de visualisation](scripts/plot_results.py) lit le dernier essai terminé par configuration dans `--results`, écrit les figures dans `--output` et compare les années si elles ont une configuration commune.

Pour reproduire les expériences distribuées, utiliser un projet Dataproc et un bucket accessibles au compte Google Cloud authentifié. Définir `PROJECT_ID` et `BUCKET` (nom seul) dans un fichier local `.env`. Le lanceur crée un cluster facturé pour chaque commande et demande sa suppression en fin de traitement. Depuis Bash, charger les variables et déposer une fois les archives des deux années.

```bash
source .env
for year in 2008 2018; do
  archive="enwiki.wikilink_graph.${year}-03-01.csv.gz"
  curl -fL "https://zenodo.org/records/2539424/files/${archive}?download=1" -o "data/${archive}"
  gcloud storage cp "data/${archive}" "gs://${BUCKET}/data/"
done
bash scripts/run_dataproc.sh prepare 2 2018
bash scripts/run_dataproc.sh run 2 2018 0.1
for workers in 2 4 6; do
  bash scripts/run_dataproc.sh run "$workers" 2018 1.0
done
bash scripts/run_dataproc.sh prepare 4 2008
bash scripts/run_dataproc.sh run 4 2008 1.0
```

Pour chaque année, la conversion s’effectue une seule fois et nécessite un chemin de sortie Parquet qui n’existe pas encore. Le dernier argument de `run` sélectionne la fraction de liens. Chaque exécution écrit dans `gs://${BUCKET}/results/<année>/<fraction>/<workers>w/<run-id>/`. Les deux rapports à 4 workers utilisent la même graine Nantes (67453). Le programme vérifie le titre associé à cet identifiant.


## Références

- [WikiLinkGraphs, données et description](https://doi.org/10.5281/zenodo.2539424)
- [Zaharia et al., Resilient Distributed Datasets, NSDI 2012](https://www.usenix.org/system/files/conference/nsdi12/nsdi12-final138.pdf)
- [Spark 3.5.3, optimisation des requêtes SQL](https://spark.apache.org/docs/3.5.3/sql-performance-tuning.html)
- [NetworkX, définition des paramètres de PageRank](https://networkx.org/documentation/stable/reference/algorithms/generated/networkx.algorithms.link_analysis.pagerank_alg.pagerank.html)
