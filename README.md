# PageRank

Khalil MHEDHBI, Ilef MHABRECH, Yanis DABIN — M2 ATAL, Nantes Université

Large Scale Data Management, Pascal Molli.

Nous calculons le PageRank et le PageRank personnalisé depuis Nantes sur le graphe des liens de Wikipédia avec les DataFrames PySpark. Nous comparons les classements et les temps de calcul sur trois configurations de cluster.

## Données

Le fichier [WikiLinkGraphs](https://zenodo.org/records/2539424) du 1er mars 2018 contient les liens de Wikipédia en anglais, redirections résolues. Chaque ligne du TSV donne l’identifiant et le titre des deux articles reliés. Après suppression des doublons, le graphe compte 13 685 337 pages et 163 380 007 liens orientés. Parmi ces pages, 16 420 sont sans lien sortant. Nantes (67453) a 585 liens sortants.

Spark ne peut pas découper le fichier GZIP de 2,4 Go pour le lire en parallèle. Une seule tâche lit donc l’archive. Nous la convertissons une fois en plusieurs fichiers Parquet répartis sur 96 partitions. Les workers peuvent ensuite les lire simultanément.

Pour le premier essai, nous retenons environ 10 % des liens avec le filtre `pmod(hash(source, destination), 10) = 0`. La sélection est reproductible sur les différents clusters. Nous recalculons ensuite les degrés sur cet échantillon de liens. Il contient 6 174 745 pages et 16 338 493 liens. Il comporte davantage de pages sans sortie que le graphe complet, car le filtre peut retirer tous les liens sortants d’une page.

## PageRank et PPR

Nous initialisons les rangs avec le vecteur de téléportation v. Pour le PR, v est uniforme sur les N pages. Pour le PPR, toute sa masse est sur Nantes. C’est la seule différence entre les deux calculs.

À chaque itération, une page répartit 85 % de son rang à parts égales entre ses liens sortants. Les 15 % restants suivent v. Une page sans sortie redistribue tout son rang selon v. Nous appliquons 20 fois la formule suivante.

```text
r_nouveau(p) = 0,15 × v(p) + 0,85 × (somme des contributions reçues + v(p) × masse des pages sans sortie)
contribution de u vers p = r(u) / degré_sortant(u)
```

Le ratio PPR/PR mesure combien de fois une page est plus probable depuis Nantes qu’avec la téléportation uniforme. Un très petit PR peut produire un fort ratio pour une page rarement visitée. Nous gardons donc les pages dont le PPR atteint au moins 1/N, le score moyen d’une page, et dont le PR est positif.

## Classements de 2018

Les États-Unis arrivent en tête du PageRank. Les trois classements ci-dessous sont identiques, rang par rang, à 2, 4 et 6 workers. Le partitionnement peut modifier l’ordre des additions en virgule flottante, mais les éventuels écarts d’arrondi ne changent ici aucun des trois top 20. Les [scores](results/2018/1.0/top20.txt) et les [rapports Spark](results/2018/1.0) permettent de retrouver les valeurs avant arrondi du tableau.

| Rang | PageRank | PPR depuis Nantes | Page classée par PPR/PR | PPR/PR |
|---:|---|---|---|---:|
| 1 | United States | Nantes | Nantes | 14066,5 |
| 2 | World War II | Departments of France | Brittany (region) | 8275,6 |
| 3 | United Kingdom | Communes of France | Château des Ducs de Bretagne | 8275,6 |
| 4 | Germany | Paris | Ile de Nantes | 8275,6 |
| 5 | The New York Times | World War II | West France | 7851,3 |
| 6 | Association football | Loire-Atlantique | Passage Pommeraye | 7820,7 |
| 7 | List of sovereign states | Loire | Coupes de France | 7751,2 |
| 8 | Race and ethnicity in the United States Census | United States | Palais de la Bourse (Nantes) | 7512,8 |
| 9 | India | Brittany | Cantons of Nantes | 7497,7 |
| 10 | Canada | Pays de la Loire | Paul-Louis Rossi | 7317,5 |
| 11 | New York City | Germany | Fouace | 7118,4 |
| 12 | Animal | United Kingdom | Île de Nantes | 6710,9 |
| 13 | Catholic Church | Communes of the Loire-Atlantique department | Tour Bretagne | 6384,7 |
| 14 | China | Prefectures in France | Johanna Rolland | 6230,2 |
| 15 | Australia | Italy | Order of the Ladies of the Cord | 6075,5 |
| 16 | Italy | Marseille | Estuaire (biennale) | 6070,4 |
| 17 | London | Latin | A Little Tour in France | 5985,8 |
| 18 | Japan | Nantes Metropolis | Timeline of Nantes | 5738,1 |
| 19 | Russia | French Revolution | École de design Nantes Atlantique | 5251,0 |
| 20 | England | Spain | Piriac-sur-Mer | 5241,9 |

Le PR fait ressortir des articles liés à de nombreux sujets, comme United States et World War II. Un lien compte davantage si sa source a elle-même un rang élevé et peu de liens sortants. Ce classement mesure donc une position dans le graphe, indépendamment du nombre de consultations.

Avec la téléportation vers Nantes, la ville concentre environ 15,22 % de la masse. Sa première place tient en grande partie aux 15 % réinjectés à chaque tour. Les deux places suivantes reviennent aux départements et aux communes de France. La Loire-Atlantique apparaît au sixième rang. On retrouve donc le contexte administratif et géographique de Nantes.

Le PPR brut reste sensible à la place des articles dans l’ensemble du graphe. World War II est encore cinquième et United States huitième. Le ratio rapporte chaque score à son niveau habituel en PR. Le Passage Pommeraye, absent du top 20 du PPR, arrive ainsi sixième avec un score multiplié par environ 7 821. Le château des ducs de Bretagne et le palais de la Bourse ressortent également. Ce classement dépend du découpage de Wikipédia en pages. Par exemple, Ile de Nantes et Île de Nantes sont deux entrées distinctes.

## Partitionnement et plan Spark

Dans `src/pagerank.py`, nous utilisons les DataFrames PySpark pour construire le graphe et calculer les rangs. Chaque lien porte le poids inverse du degré sortant. Nous ajoutons pour chaque page une contribution de poids zéro vers elle-même. Ainsi, même sans lien entrant, elle reste présente après le regroupement. Cette ligne porte aussi l’indicateur de page sans sortie. À chaque tour, `Observation` mesure la somme des rangs, la masse des pages sans sortie et le nombre de pages pendant l’action de checkpoint.

Comment éviter le shuffle de la jointure ? Les liens statiques et les rangs initiaux sont partitionnés par le même hash de l’identifiant source, avec 96 partitions. Les lignes qui doivent se joindre se trouvent déjà dans la même partition. Les liens triés restent en cache pour les 20 tours. Nous désactivons l’AQE pour garder ce découpage et le broadcast automatique pour conserver une jointure par tri-fusion. Les 96 partitions sont un réglage commun aux expériences. Nous n’avons pas mesuré d’optimum.

Après la jointure, la clé devient la destination. Plusieurs sources situées dans des partitions différentes peuvent viser la même page. Spark doit donc redistribuer les sommes partielles. Cette agrégation partitionne les nouveaux rangs par identifiant de page pour le tour suivant. Un `checkpoint(eager=True)` les écrit sur HDFS dans le cluster et coupe la lignée. Le tour suivant relit ces rangs sans reconstruire tous les tours précédents. Le cache des liens évite des lectures répétées, tandis que le checkpoint borne la longueur du plan.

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

En lisant de bas en haut, les deux entrées alimentent `SortMergeJoin` sans `Exchange`. Le `Sort` des rangs est local à chaque partition. Le seul `Exchange` est entre les deux agrégations, après le renommage de `dest` en `page`. Le programme vérifie le plan à chaque itération. Les huit plans archivés (tour 2 de chaque algorithme pour les quatre essais) présentent cette structure. [Implémentation](src/pagerank.py)

## Validation sur sept pages

Le graphe de test contient une page sans sortie, une page sans entrée, une boucle, une composante séparée et un lien fourni deux fois. Nous comparons les rangs page par page avec NetworkX, en imposant les mêmes 20 mises à jour et la même redistribution des puits. Pour le PPR de ce petit graphe, la graine est la page 1. Le test exige une erreur absolue maximale inférieure à 10⁻¹⁰ et une somme des rangs égale à 1 à 10⁻⁸ près. Les erreurs maximales mesurées sont de 2,78 × 10⁻¹⁷ en PR et de 5,55 × 10⁻¹⁷ en PPR. Le [résultat du test](results/tests/networkx_validation.json) donne les deux scores et leur écart pour chaque page.

Sur les quatre essais de 2018, nous avons aussi vérifié les 20 itérations de chaque algorithme. Le nombre de pages reste constant pour chaque graphe et l’écart maximal entre la somme des rangs et 1 reste inférieur à 4,25 × 10⁻¹².

## Performances sur Dataproc

Le lanceur configure un master et 2, 4 ou 6 workers de type `n2-standard-4` (4 vCPU, 16 Go de mémoire par machine), avec des disques de démarrage de 100 Go. Cela représente respectivement 3, 5 ou 7 machines et 12, 20 ou 28 vCPU. Il demande un exécuteur par worker, 3 cœurs et 8 Go par exécuteur, avec allocation dynamique désactivée. L’image configurée par défaut est `2.2-debian12`. Les rapports indiquent Spark 3.5.3 et 96 partitions dans les quatre essais.

Toutes les durées ci-dessous sont en secondes. La préparation commence à la lecture Parquet et inclut la construction, le partitionnement et la matérialisation du graphe. L’initialisation écrit le premier vecteur de rangs. Chaque durée d’itération inclut les contrôles et le checkpoint. Le script de conversion affiche séparément sa durée GZIP → Parquet, mais les rapports disponibles ne la contiennent pas.

| Liens 2018 | Workers | Machines | Préparation | Init. PR | Init. PPR | PR par tour (moy.) | PPR par tour (moy.) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 10 % | 2 | 3 | 134,31 | 1,84 | 1,41 | 9,79 | 9,16 |
| 100 % | 2 | 3 | 604,87 | 2,56 | 2,89 | 42,95 | 42,36 |
| 100 % | 4 | 5 | 255,22 | 1,36 | 1,50 | 16,93 | 16,38 |
| 100 % | 6 | 7 | 217,71 | 1,38 | 1,03 | 14,04 | 13,50 |

![Préparation et durée moyenne par tour](figures/execution_times_2018_1.0.png)

Sur le graphe complet, la préparation gagne près de 350 s entre 2 et 4 workers, puis seulement 38 s entre 4 et 6. À 6 workers, elle prend presque autant de temps que les 20 tours de PR. Les deux algorithmes réutilisent le même graphe, ce qui évite de payer deux fois ce coût.

Le PPR est légèrement plus rapide dans les trois essais complets. L’écart moyen reste inférieur à 0,6 s par tour. Même lorsque la téléportation se concentre sur une seule page, Spark traite les mêmes liens et regroupe les contributions de la même façon.

Nous calculons le speedup en divisant la durée des 20 tours à 2 workers par celle à la configuration étudiée, hors préparation et initialisation. À charge constante, une accélération linéaire donnerait un facteur égal au nombre de workers divisé par deux.

| Workers | PR (s) | PPR (s) | Speedup PR | Speedup PPR | Linéaire |
|---:|---:|---:|---:|---:|---:|
| 2 | 859,01 | 847,24 | 1,00 | 1,00 | 1 |
| 4 | 338,65 | 327,61 | 2,54 | 2,59 | 2 |
| 6 | 280,70 | 270,07 | 3,06 | 3,14 | 3 |

![Accélération par rapport à deux workers](figures/speedup_2018_1.0.png)

À 4 workers, l’accélération dépasse nettement la référence linéaire. Le gain se retrouve sur toute l’exécution. En PR, même le tour le plus lent à 4 workers (19,96 s) prend moins de la moitié du temps du tour le plus rapide à 2 workers (41,26 s). Une explication possible est que la mémoire supplémentaire permette de garder davantage de partitions des liens en cache et de limiter les accès disque.

À 6 workers, l’accélération cumulée reste légèrement supérieure à la référence, mais le gain marginal diminue. Le passage de 2 à 4 double les ressources des workers et réduit les durées d’environ 61 %. Celui de 4 à 6 ajoute 50 % de ressources et réduit les durées de 17 à 18 %, contre 33 % avec une accélération linéaire.

Les 96 partitions permettent de traiter davantage de tâches simultanément quand on ajoute des cœurs. En revanche, chaque tour nécessite toujours les échanges du regroupement par destination et l’écriture du checkpoint. Les communications et l’attente des dernières tâches pourraient donc peser davantage quand le calcul local raccourcit. Nous avons une seule exécution par configuration, sans mesures du trafic réseau, des écritures temporaires ni de l’occupation du cache. Ces données ne permettent pas d’isoler la cause des écarts. Les 20 tours partagent le même cache et ne constituent pas des répétitions indépendantes.

## Comparaison avec 2008

L’archive anglaise passe d’environ 643 Mo en 2008 à 2 400 Mo en 2018. Sans les classements de 2008, nous ne pouvons pas conclure sur l’évolution du centre de Wikipédia ou du voisinage de Nantes. Nous comparerons les identifiants communs, les changements de rang et les nouvelles entrées des trois listes.

## Reproduction

Depuis la racine du dépôt, sous Linux ou WSL avec Java 17 et Python 3.11, lancer le test local et régénérer les figures et les classements.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python" SPARK_LOCAL_IP=127.0.0.1
PYSPARK_SUBMIT_ARGS="--master local[2] pyspark-shell" python -m pytest -q tests/test_pagerank.py
python scripts/plot_results.py --year 2018 --fraction 1.0
```

[prepare_data.py](src/prepare_data.py) convertit les données. [pagerank.py](src/pagerank.py) construit le graphe et calcule les deux rangs. Les deux scripts prennent `--input`, `--output` et `--partitions`. Le second accepte aussi `--checkpoint-dir` (obligatoire), `--fraction` et `--seed-page`. Le [lanceur Dataproc](scripts/run_dataproc.sh) renseigne ces arguments. Le [script de visualisation](scripts/plot_results.py) lit le dernier essai terminé par configuration dans `--results`, écrit les figures dans `--output` et compare les années si elles ont une configuration commune.

Pour reproduire les expériences distribuées, utiliser un projet Dataproc et un bucket accessibles au compte Google Cloud authentifié. Définir `PROJECT_ID` et `BUCKET` (nom seul) dans un fichier local `.env`. Le lanceur crée un cluster facturé pour chaque commande et demande sa suppression en fin de traitement. Depuis Bash, charger les variables et déposer l’archive source une fois.

```bash
source .env
curl -fL 'https://zenodo.org/records/2539424/files/enwiki.wikilink_graph.2018-03-01.csv.gz?download=1' \
  -o data/enwiki.wikilink_graph.2018-03-01.csv.gz
gcloud storage cp data/enwiki.wikilink_graph.2018-03-01.csv.gz "gs://${BUCKET}/data/"
bash scripts/run_dataproc.sh prepare 2 2018
bash scripts/run_dataproc.sh run 2 2018 0.1
for workers in 2 4 6; do
  bash scripts/run_dataproc.sh run "$workers" 2018 1.0
done
```

La conversion s’effectue une fois par année et attend un chemin Parquet neuf. Le dernier argument de `run` sélectionne la fraction de liens. Chaque exécution écrit dans `gs://${BUCKET}/results/<année>/<fraction>/<workers>w/<run-id>/`. Pour le bonus, utiliser le fichier anglais du 1er mars 2008 et remplacer l’année dans les commandes. Le programme contrôle que l’identifiant choisi correspond au titre « Nantes » ; le lanceur accepte `SEED_PAGE_2008` si nécessaire.


## Références

- [WikiLinkGraphs, données et description](https://doi.org/10.5281/zenodo.2539424)
- [Zaharia et al., Resilient Distributed Datasets, NSDI 2012](https://www.usenix.org/system/files/conference/nsdi12/nsdi12-final138.pdf)
- [Spark 3.5.3, optimisation des requêtes SQL](https://spark.apache.org/docs/3.5.3/sql-performance-tuning.html)
- [NetworkX, définition des paramètres de PageRank](https://networkx.org/documentation/stable/reference/algorithms/generated/networkx.algorithms.link_analysis.pagerank_alg.pagerank.html)
