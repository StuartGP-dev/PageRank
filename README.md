# PageRank

**Khalil MHEDHBI, Ilef MHABRECH, Yanis DABIN — M2 ATAL, Nantes Université**

Large Scale Data Management, Pascal Molli.

Quel article occupe le centre de Wikipédia en anglais ? Sur le graphe du 1er mars 2018, **United States** arrive en tête après 20 itérations de PageRank. Quand le surfeur revient toujours à **Nantes**, le classement associe des pages très citées, comme *World War II*, à des pages régionales, comme *Loire-Atlantique*. Le rapport des deux scores fait ressortir jusqu’à des lieux précis, comme le *Passage Pommeraye*.

## Données et lecture du GZIP

WikiLinkGraphs fournit les liens orientés entre articles, avec les redirections déjà résolues. Chaque ligne du TSV donne l’identifiant et le titre de la source, puis ceux de la destination. Nous dédupliquons les couples source–destination et retenons l’union des sources et des destinations. Sur le graphe complet, cela représente **13 685 337 pages et 163 380 007 liens distincts**, dont 585 sortent de Nantes (page 67453). Parmi les pages du graphe, 16 420 n’ont aucun lien sortant. [Jeu de données WikiLinkGraphs](https://zenodo.org/records/2539424)

**Pourquoi le GZIP limite-t-il Spark ?** La décompression de ce flux exige de repartir de son début. Spark confie donc la lecture du fichier à une seule tâche, même avec plusieurs workers. Nous payons ce coût une fois dans `src/prepare_data.py`, puis répartissons les lignes entre 96 partitions et écrivons plusieurs fichiers Parquet. Les calculs suivants peuvent lire ces fichiers en parallèle.

Le premier essai filtre les liens par `pmod(hash(source, destination), 10) = 0`. La sélection est reproductible sur les différents clusters. Nous recalculons ensuite les degrés sur cet échantillon de liens. Il contient 6 174 745 pages et 16 338 493 liens. Il comporte davantage de pages sans sortie que le graphe complet, car le filtre peut retirer tous les liens sortants d’une page.

## PageRank et téléportation depuis Nantes

À chaque pas, le surfeur suit un lien sortant choisi uniformément avec une probabilité de 0,85. Avec une probabilité de 0,15, il se téléporte selon une distribution `v`. Dans le PR classique, chaque page a la même chance de l’accueillir. Dans le PPR, il revient à Nantes. Une page sans sortie redistribue toute sa masse selon cette même distribution.

Nous partons de `r = v`. À chacun des 20 tours, nous calculons pour chaque page :

```text
r_nouveau(p) = 0,15 × v(p) + 0,85 × (somme des contributions reçues + v(p) × masse des pages sans sortie)
contribution de u vers p = r(u) / degré_sortant(u)
```

Le ratio **PPR/PR** mesure combien de fois une page est plus probable depuis Nantes qu’avec la téléportation uniforme. Un très petit PR peut produire un fort ratio pour une page rarement visitée. Nous gardons donc les pages dont le PPR atteint au moins **1/N**, le score moyen d’une page, et dont le PR est positif.

## Trois lectures du top 20 en 2018

Le tableau reprend les titres anglais et les ratios de l’exécution complète à deux workers. Les trois listes ont exactement le même ordre à quatre workers. Les scores PR et PPR individuels figurent dans les [rapports Spark](results/2018/1.0).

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

Le PR place des pays, une guerre mondiale et un grand journal parmi les cinq premiers. Le PPR conserve des pages centrales, mais près de 15,22 % de la masse se trouve sur Nantes après 20 tours. Les départements et communes de France prennent les deux places suivantes. Le ratio précise encore le voisinage nantais : le château des ducs de Bretagne, le passage Pommeraye et le palais de la Bourse entrent dans les huit premiers. *Ile de Nantes* et *Île de Nantes* sont deux entrées distinctes dans les résultats.

## Implémentation Spark et preuve du shuffle unique

Dans `src/pagerank.py`, nous utilisons les DataFrames PySpark pour construire le graphe et calculer les rangs. Chaque lien porte le poids inverse du degré sortant. Nous ajoutons pour chaque page une contribution de poids zéro vers elle-même. Ainsi, même sans lien entrant, elle reste présente après le regroupement. Cette ligne porte aussi l’indicateur de page sans sortie. À chaque tour, `Observation` mesure la somme des rangs, la masse des pages sans sortie et le nombre de pages pendant l’action de checkpoint.

**Comment éviter le shuffle de la jointure ?** Les liens statiques et les rangs initiaux sont partitionnés par le même hash de l’identifiant source, avec 96 partitions. Les lignes qui doivent se joindre se trouvent déjà dans la même partition. Les liens triés restent en cache pour les 20 tours. Nous désactivons l’AQE pour garder ce découpage et le broadcast automatique pour conserver une jointure par tri-fusion. Les 96 partitions sont un réglage commun aux expériences. Nous n’avons pas mesuré d’optimum.

Après la jointure, la clé devient la **destination**. Plusieurs sources situées dans des partitions différentes peuvent viser la même page. Spark doit donc redistribuer les sommes partielles. Cette agrégation partitionne les nouveaux rangs par identifiant de page pour le tour suivant. Un `checkpoint(eager=True)` les écrit sur HDFS dans le cluster et coupe la lignée : le tour suivant relit ces rangs sans reconstruire tous les tours précédents. Le cache des liens évite des lectures répétées, tandis que le checkpoint borne la longueur du plan.

Voici le plan PR enregistré au **deuxième tour**, à 100 % et deux workers. Il montre l’état après un premier checkpoint.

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

En lisant de bas en haut, les deux entrées alimentent `SortMergeJoin` sans `Exchange`. Le `Sort` des rangs est local à chaque partition. Le seul `Exchange` est entre les deux agrégations, après le renommage de `dest` en `page`. Le programme vérifie le plan à chaque itération. Les six plans archivés (PR et PPR pour trois exécutions) présentent cette structure. [Implémentation](src/pagerank.py)

## Validation sur sept pages

Le graphe de test contient une page sans sortie, une page sans entrée, une boucle, une composante séparée et un lien fourni deux fois. Nous comparons les rangs page par page avec NetworkX, en imposant les mêmes 20 mises à jour et la même redistribution des puits. Pour le PPR de ce petit graphe, la graine est la page 1. L’erreur absolue maximale atteint **2,78 × 10⁻¹⁷ en PR** et **5,55 × 10⁻¹⁷ en PPR**. Le test vérifie aussi la conservation de la masse à 10⁻⁸ près. [Scores attendus et obtenus, erreurs et métriques](results/networkx/comparison.json)

## Performances sur Dataproc

Le lanceur configure un master et 2, 4 ou 6 workers de type `n2-standard-4` (4 vCPU, 16 Go de mémoire par machine), avec des disques de démarrage de 100 Go. Cela représente respectivement 3, 5 ou 7 machines et 12, 20 ou 28 vCPU. Il demande un exécuteur par worker, 3 cœurs et 8 Go par exécuteur, avec allocation dynamique désactivée. L’image configurée par défaut est `2.2-debian12`. Les rapports indiquent Spark 3.5.3 et 96 partitions dans les trois essais.

Toutes les durées ci-dessous sont en **secondes**. La préparation commence à la lecture Parquet et inclut la construction, le partitionnement et la matérialisation du graphe. L’initialisation écrit le premier vecteur de rangs. Chaque durée d’itération inclut les contrôles et le checkpoint. Le script de conversion affiche séparément sa durée GZIP → Parquet, mais les rapports disponibles ne la contiennent pas.

| Liens 2018 | Workers | Machines | Préparation | Init. PR | Init. PPR | PR par tour (moy.) | PPR par tour (moy.) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 10 % | 2 | 3 | 134,31 | 1,84 | 1,41 | 9,79 | 9,16 |
| 100 % | 2 | 3 | 604,87 | 2,56 | 2,89 | 42,95 | 42,36 |
| 100 % | 4 | 5 | 255,22 | 1,36 | 1,50 | 16,93 | 16,38 |
| 100 % | 6 | 7 | — | — | — | — | — |

L’essai à six workers est déclaré terminé par le groupe. Son rapport reste à intégrer sous `results/2018/1.0/6w/<run-id>/`. Pour les trois rapports disponibles, le nombre de pages reste constant à chaque tour et l’écart maximal entre la masse et 1 est inférieur à 4,3 × 10⁻¹².

![Préparation du graphe complet et durée moyenne par itération selon le nombre de workers](results/figures/performance-2018.png)

Sur le graphe complet, passer de deux à quatre workers ramène la préparation de 605 à 255 s. Le temps moyen par tour est divisé par 2,54 en PR et par 2,59 en PPR. Chaque configuration n’a qu’une exécution archivée : ces facteurs décrivent ces mesures et ne permettent pas de prédire le gain à six workers.

![Temps des vingt itérations de PR et de PPR à deux et quatre workers](results/figures/iterations-2018.png)

Les plages de temps restent distinctes au fil des 20 tours. Par exemple, le PR prend entre 41,26 et 45,58 s à deux workers, contre 16,35 à 19,96 s à quatre. La différence de moyenne ne repose donc pas sur un seul tour.

## Bonus 2008 — évolution en dix ans

**Le centre de Wikipédia et le voisinage de Nantes ont-ils changé en dix ans ?** La réponse reste ouverte jusqu’à réception des résultats de 2008. L’archive anglaise de 2008 pèse 643,1 Mo (environ 613 Mio), contre 2,4 Go en 2018. La taille des fichiers ne donne pas les classements. À réception du rapport sous `results/2008/1.0/<workers>w/<run-id>/`, nous comparerons les premières pages du PR, puis les entrées, sorties et changements de rang des deux tops nantais. [Tailles des archives sur Zenodo](https://zenodo.org/records/2539424)

## Démarrage local sous Ubuntu (WSL2)

Dans un terminal Ubuntu, installer Git, curl et Java 17, puis cloner le dépôt privé dans le système de fichiers Linux. Pour l’authentification GitHub en HTTPS, voir le [guide Git sous WSL](https://learn.microsoft.com/windows/wsl/tutorials/wsl-git#git-credential-manager-setup).

```bash
sudo apt update
sudo apt install git curl openjdk-17-jdk-headless
mkdir -p ~/projects
git clone https://github.com/StuartGP-dev/PageRank.git ~/projects/PageRank
cd ~/projects/PageRank
```

Utiliser [uv](https://docs.astral.sh/uv/getting-started/installation/) pour installer Python 3.11 et créer l’environnement virtuel avec PySpark 3.5.3.

```bash
uv python install 3.11
uv venv --python 3.11 --seed .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
```

Pour chaque nouvelle session locale, activer l’environnement et sélectionner son interpréteur pour les workers Spark.

```bash
cd ~/projects/PageRank
source .venv/bin/activate
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
export SPARK_LOCAL_IP=127.0.0.1
```

## Dépôts pédagogiques

```bash
mkdir -p references
git clone https://github.com/momo54/large-scale-spark.git references/large-scale-spark
git clone https://github.com/momo54/large-scale-dataproc.git references/large-scale-dataproc
git clone https://gitlab.univ-nantes.fr/molli-p/spark-demos.git references/spark-demos
```

Les archives, les ressources du cours, les données et les secrets restent locaux. Le dépôt contient les petits rapports de résultats et les figures.

## Google Cloud CLI

Suivre la [procédure Debian et Ubuntu de Google](https://docs.cloud.google.com/sdk/docs/install-sdk/) pour installer `google-cloud-cli`. Vérifier l’installation avec `gcloud version` et consulter les commandes disponibles avec `gcloud dataproc --help`.

## Reproduire les calculs

Depuis la racine du dépôt, ces commandes exécutent le petit test local et régénèrent les figures. Pour les figures seules, Python et Matplotlib suffisent (`python -m pip install matplotlib`).

```bash
PYSPARK_SUBMIT_ARGS="--master local[2] pyspark-shell" python -m pytest -q tests/test_pagerank.py
python scripts/plot_results.py --year 2018
```

Le test exporte les scores dans `results/networkx/comparison.json`. Le script de figures lit les rapports du graphe complet, ignore les parts Spark vides et inclut chaque exécution disponible.

Pour reproduire les expériences distribuées, utiliser un projet Dataproc et un bucket accessibles au compte Google Cloud authentifié. Définir `PROJECT_ID` et `BUCKET` (nom seul) dans un fichier local `.env`. Le lanceur crée un cluster facturé pour chaque commande et demande sa suppression en fin de traitement. Depuis Bash, charger les variables et déposer l’archive source une fois :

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

## Conclusion

Sur le graphe anglais de 2018, le PR place les États-Unis en tête. La téléportation depuis Nantes fait remonter les institutions territoriales françaises, et le ratio isole des lieux nantais beaucoup moins visibles dans le classement global. Les deux configurations complètes disponibles donnent les mêmes tops, avec un seul shuffle par tour et des itérations plus courtes à quatre workers.

## Références

- [WikiLinkGraphs, données et description](https://doi.org/10.5281/zenodo.2539424)
- [Zaharia et al., Resilient Distributed Datasets, NSDI 2012](https://www.usenix.org/system/files/conference/nsdi12/nsdi12-final138.pdf)
- [Spark 3.5.3, optimisation des requêtes SQL](https://spark.apache.org/docs/3.5.3/sql-performance-tuning.html)
- [NetworkX, définition des paramètres de PageRank](https://networkx.org/documentation/stable/reference/algorithms/generated/networkx.algorithms.link_analysis.pagerank_alg.pagerank.html)
