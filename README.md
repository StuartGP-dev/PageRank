# PageRank

Khalil MHEDHBI, Ilef MHABRECH, Yanis DABIN — M2 ATAL, Nantes Université

Large Scale Data Management, Pascal Molli.

Nous calculons le PageRank et le PageRank personnalisé depuis Nantes sur le graphe des liens de Wikipédia avec les DataFrames PySpark. Nous comparons les classements et les temps de calcul sur trois configurations de cluster.

## Données

Le fichier [WikiLinkGraphs](https://zenodo.org/records/2539424) du 1er mars 2018 contient les liens de Wikipédia en anglais, redirections résolues. Chaque ligne du TSV donne l’identifiant et le titre des deux articles reliés. Après suppression des doublons, le graphe compte 13 685 337 pages et 163 380 007 liens orientés. Parmi ces pages, 16 420 sont sans lien sortant. Nantes (67453) a 585 liens sortants.

Spark ne peut pas découper le fichier GZIP de 2,4 Go pour le lire en parallèle. Une seule tâche lit donc l’archive. Nous la convertissons une fois en plusieurs fichiers Parquet répartis sur 96 partitions. Les workers peuvent ensuite les lire simultanément.

Pour le premier essai, nous retenons environ 10 % des liens avec le filtre `pmod(hash(source, destination), 10) = 0`. La sélection est reproductible sur les différents clusters. Nous recalculons ensuite les degrés sur cet échantillon de liens. Il contient 6 174 745 pages et 16 338 493 liens. Il comporte davantage de pages sans sortie que le graphe complet, car le filtre peut retirer tous les liens sortants d’une page.

## PageRank et PPR

Le PR mesure l’importance globale d’une page dans le réseau de liens de Wikipédia. Le PPR mesure son importance du point de vue de Nantes. Le ratio PPR/PR rapporte cette importance à son importance globale. Un ratio de 2 signifie que la page obtient un score deux fois plus élevé depuis Nantes.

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

Les États-Unis sont donc au centre de Wikipédia en anglais selon le PageRank de 2018. Le PR fait ressortir des articles liés à de nombreux sujets, comme United States et World War II. Un lien compte davantage si sa source a elle-même un rang élevé et peu de liens sortants. Ce classement mesure donc une position dans le graphe, indépendamment du nombre de consultations.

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

Nantes arrive en tête et représente environ 15,22 % de la somme des rangs. À chaque tour, la téléportation lui attribue déjà 15 % du total. Les liens entrants et les pages sans sortie lui apportent le reste. Les deux places suivantes reviennent aux départements et aux communes de France. La Loire-Atlantique apparaît au sixième rang. On retrouve donc le contexte administratif et géographique de Nantes. En suivant les liens depuis Nantes, on rejoint aussi des articles auxquels renvoient de nombreuses pages du graphe. World War II reste ainsi cinquième et United States huitième.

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

Le ratio fait ressortir les articles dont le score augmente le plus en proportion lorsque la téléportation cible Nantes. Nous retenons les pages de PR positif dont le PPR atteint au moins 1/N, soit environ 7,31 × 10⁻⁸. Ce seuil correspond au score moyen et écarte les pages dont le PPR reste négligeable malgré un rapport élevé dû à un très faible PR. Le Passage Pommeraye, absent du top 20 du PPR, arrive ainsi sixième avec un score multiplié par environ 7 821. Le château des ducs de Bretagne et le palais de la Bourse ressortent également. Ce classement dépend du découpage de Wikipédia en pages. Par exemple, Ile de Nantes et Île de Nantes sont deux entrées distinctes.

## Partitionnement et plan Spark

Dans `src/pagerank.py`, nous utilisons les DataFrames PySpark pour construire le graphe et calculer les rangs. Chaque lien porte le poids inverse du degré sortant. Nous ajoutons pour chaque page une contribution de poids zéro vers elle-même. Ainsi, même sans lien entrant, elle reste présente après le regroupement. Cette ligne porte aussi l’indicateur de page sans sortie. À chaque tour, `Observation` mesure la somme des rangs, la masse des pages sans sortie et le nombre de pages pendant l’action de checkpoint.

Comment éviter le shuffle de la jointure ? Les liens statiques et les rangs initiaux sont partitionnés par le même hash de l’identifiant source, avec 96 partitions. Les lignes qui doivent se joindre se trouvent déjà dans la même partition. Les liens triés restent en cache pour les 20 tours. Nous désactivons l’AQE pour garder ce découpage et le broadcast automatique pour conserver une jointure par tri-fusion. Nous avons conservé 96 partitions pour toutes les expériences afin de comparer les configurations, sans chercher à déterminer si ce nombre était optimal.

Après la jointure, la clé devient la destination. Plusieurs sources situées dans des partitions différentes peuvent viser la même page. Spark doit donc redistribuer les sommes partielles. Cette agrégation partitionne les nouveaux rangs par identifiant de page pour le tour suivant. Un `checkpoint(eager=True)` les écrit sur HDFS dans le cluster et coupe la lignée. Le tour suivant relit ces rangs sans reconstruire tous les tours précédents. Le cache des liens évite des lectures répétées, tandis que le checkpoint évite que le plan s’allonge à chaque itération.

Voici le plan PR enregistré au deuxième tour, à 100 % et deux workers. Il montre l’état après un premier checkpoint.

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

En lisant de bas en haut, les deux entrées alimentent `SortMergeJoin` sans `Exchange`. Le `Sort` des rangs est local à chaque partition. Le seul `Exchange` est entre les deux agrégations, après le renommage de `dest` en `page`. Le programme vérifie le plan à chaque itération. Les dix plans archivés (tour 2 de chaque algorithme pour les cinq essais) présentent cette structure. [Implémentation](src/pagerank.py)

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

Sur le graphe complet, la préparation gagne près de 350 s entre 2 et 4 workers, puis seulement 38 s entre 4 et 6. À 6 workers, elle prend presque autant de temps que les 20 tours de PR. Les deux algorithmes réutilisent le même graphe, ce qui évite de répéter la préparation du graphe.

Le PPR est légèrement plus rapide dans les trois essais complets. L’écart moyen reste inférieur à 0,6 s par tour. Même lorsque la téléportation se concentre sur une seule page, Spark traite les mêmes liens et regroupe les contributions de la même façon. Comme nous exécutons le PPR après le PR, il pourrait bénéficier d’un environnement déjà initialisé et de données encore en cache. Nos mesures ne permettent pas de le confirmer.

Nous calculons le speedup en divisant la durée des 20 tours à 2 workers par celle à la configuration étudiée, hors préparation et initialisation. À charge constante, une accélération linéaire donnerait un facteur égal au nombre de workers divisé par deux.

| Workers | PR, 20 tours | PR par tour (moy.) | PPR, 20 tours | PPR par tour (moy.) | Speedup PR | Speedup PPR |
|---:|---:|---:|---:|---:|---:|---:|
| 2 | 859,01 | 42,95 | 847,24 | 42,36 | 1,00 | 1,00 |
| 4 | 338,65 | 16,93 | 327,61 | 16,38 | 2,54 | 2,59 |
| 6 | 280,70 | 14,04 | 270,07 | 13,50 | 3,06 | 3,14 |

![Accélération par rapport à deux workers](img/speedup_2018_1.0.png)

À 4 workers, l’accélération dépasse nettement la référence linéaire. En PR, même le tour le plus lent à 4 workers (19,96 s) prend moins de la moitié du temps du tour le plus rapide à 2 workers (41,26 s). La mémoire supplémentaire pourrait réduire les accès au disque de deux façons. Spark pourrait conserver davantage de partitions des liens en mémoire au lieu de les mettre en cache sur disque. Lors des agrégations, Spark écrit temporairement sur disque les données intermédiaires qui ne tiennent pas en mémoire (disk spill). Avec plus de mémoire, ces écritures pourraient être moins importantes. Nous ne disposons pas des mesures nécessaires pour vérifier ces deux hypothèses.

À 6 workers, l’accélération cumulée reste légèrement supérieure à la référence, mais les deux workers supplémentaires font gagner moins de temps. Le passage de 2 à 4 double les ressources des workers et réduit les durées d’environ 61 %. Celui de 4 à 6 ajoute 50 % de ressources et réduit les durées de 17 à 18 %, contre 33 % avec une accélération linéaire. Il est normal que les gains diminuent en ajoutant des workers, car les coûts de communication, de synchronisation, de shuffle et de checkpoint ne baissent pas forcément dans les mêmes proportions que le temps de calcul.

Les 96 partitions permettent de traiter davantage de tâches simultanément quand on ajoute des cœurs. En revanche, chaque tour nécessite toujours les échanges du regroupement par destination et l’écriture du checkpoint. Les communications et l’attente des dernières tâches pourraient donc peser davantage quand le calcul local raccourcit. Nous avons une seule exécution par configuration, sans mesures du trafic réseau, des écritures temporaires ni de l’occupation du cache. Les 20 tours partagent le même cache et ne constituent pas des répétitions indépendantes.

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

### Le centre de Wikipédia et le voisinage de Nantes ont-ils changé en dix ans ?

**Le centre reste le même selon le PR.** United States arrive en tête les deux années. Douze articles gardent une place dans le top 20, mais leur ordre change. World War II passe de la dixième à la deuxième place et England recule de la sixième à la vingtième. Les articles sur les années 2007 et 2006, troisième et cinquième en 2008, sortent du top 20. En 2018, on y trouve notamment The New York Times et Association football.

| Classement | Articles communs sur 20 | Exemples de rangs (2008 → 2018) |
|---|---:|---|
| PR | 12 | United States (1 → 1), World War II (10 → 2), England (6 → 20) |
| PPR depuis Nantes | 10 | Paris (9 → 4), Loire-Atlantique (8 → 6), Pays de la Loire (20 → 10) |
| Ratio PPR/PR | 2 | Nantes (1 → 1), Passage Pommeraye (3 → 6) |

![Articles présents dans le même top 20 en 2008 et en 2018](img/comparison_2008_2018_1.0.png)

**Le voisinage de Nantes garde son ancrage administratif, mais les articles qui ressortent le plus par rapport à leur PR changent fortement.** Nantes, Departments of France et Communes of France occupent, dans cet ordre, les trois premières places du PPR aux deux dates. La moitié du top 20 du PPR se retrouve en 2018 et plusieurs pages régionales progressent. Dans le classement par ratio, seuls Nantes et Passage Pommeraye gardent une place. Théâtre Graslin est sixième en 2008, tandis que le Palais de la Bourse et la Tour Bretagne figurent aux huitième et treizième places en 2018.

Nous comparons les **identifiants de page**. Le château des ducs de Bretagne illustre la limite de ce décompte. Dans le top du ratio, le même monument apparaît sous le titre *Castle of the Dukes of Brittany* en 2008 (4ᵉ, identifiant 12482226) et *Château des Ducs de Bretagne* en 2018 (3ᵉ, identifiant 15757179). Une entrée ou une sortie du top 20 indique seulement un changement de classement. Elle ne permet pas de dater la création ou la suppression d’un article.

Les scores complets figurent dans les top 20 de [2008](results/2008/1.0/top20.txt) et de [2018](results/2018/1.0/top20.txt). Le [comparatif à 4 workers](results/comparison_2008_2018_1.0.txt) détaille les rangs aux deux dates, les entrées et les sorties.

### Temps de calcul à 4 workers

| Année | Préparation (s) | PR, 20 tours (s) | PR par tour (s) | PPR, 20 tours (s) | PPR par tour (s) |
|---|---:|---:|---:|---:|---:|
| 2008 | 131,54 | 131,88 | 6,59 | 122,21 | 6,11 |
| 2018 | 255,22 | 338,65 | 16,93 | 327,61 | 16,38 |

![Préparation et durée moyenne par itération en 2008 et 2018 à 4 workers](img/performance_2008_2018_1.0.png)

À matériel et nombre de partitions identiques, la préparation depuis Parquet prend 1,94 fois plus de temps en 2018. Hors préparation et initialisation, les 20 tours prennent 2,57 fois plus de temps en PR et 2,68 fois plus en PPR. Chaque tour traite 3,25 fois plus de liens en 2018. Le temps augmente donc moins vite que le nombre de liens sur ces deux essais. Une seule mesure par année ne permet pas d’attribuer cet écart à une étape précise du calcul.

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

La conversion s’effectue une fois par année et attend un chemin Parquet neuf. Le dernier argument de `run` sélectionne la fraction de liens. Chaque exécution écrit dans `gs://${BUCKET}/results/<année>/<fraction>/<workers>w/<run-id>/`. Les deux rapports à 4 workers utilisent la même graine Nantes (67453). Le programme vérifie le titre associé à cet identifiant.


## Références

- [WikiLinkGraphs, données et description](https://doi.org/10.5281/zenodo.2539424)
- [Zaharia et al., Resilient Distributed Datasets, NSDI 2012](https://www.usenix.org/system/files/conference/nsdi12/nsdi12-final138.pdf)
- [Spark 3.5.3, optimisation des requêtes SQL](https://spark.apache.org/docs/3.5.3/sql-performance-tuning.html)
- [NetworkX, définition des paramètres de PageRank](https://networkx.org/documentation/stable/reference/algorithms/generated/networkx.algorithms.link_analysis.pagerank_alg.pagerank.html)
