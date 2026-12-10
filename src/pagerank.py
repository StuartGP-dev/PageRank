import argparse
import io
import json
import time
from contextlib import redirect_stdout
from statistics import mean

from pyspark.sql import SparkSession, Observation, functions as F

D = 0.85
ITERATIONS = 20
NANTES = 67453


def build_spark(partitions):
    # Même nombre de partitions pour les liens et les rangs.
    # AQE pourrait modifier ce nombre ; pas de broadcast pour cette jointure.
    spark = (SparkSession.builder.appName('Wikipedia-PageRank')
             .config('spark.sql.shuffle.partitions', partitions)
             .config('spark.sql.adaptive.enabled', 'false')
             .config('spark.sql.autoBroadcastJoinThreshold', '-1')
             .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    return spark


def prepare_graph(raw, partitions, fraction=1.0, seed_page=NANTES):
    # Le hash donne le même échantillon de liens sur chaque cluster.
    # On construit ensuite le graphe (pages et degrés) à partir de ces liens.
    if fraction == 0.1:
        raw = raw.filter(F.pmod(F.hash('page_id_from', 'page_id_to'), F.lit(10)) == 0)
    raw = raw.cache()
    if raw.filter(F.col('page_id_from').isNull() | F.col('page_id_to').isNull()).count():
        raise ValueError('Identifiants manquants dans le graphe.')

    edges = (raw.select(F.col('page_id_from').alias('page'),
                        F.col('page_id_to').alias('dest')).distinct().cache())
    edge_count = edges.count()
    titles = (raw.select(F.col('page_id_from').alias('page'),
                         F.col('page_title_from').alias('title'))
              .union(raw.select(F.col('page_id_to').alias('page'),
                                F.col('page_title_to').alias('title')))
              .groupBy('page').agg(F.min('title').alias('title')).cache())
    titles.count()
    # Toutes les pages, y compris celles sans lien sortant.
    degrees = edges.groupBy('page').agg(F.count('*').alias('degree'))
    pages = (titles.select('page').join(degrees, 'page', 'left').fillna(0, ['degree'])
             .repartition(partitions, 'page').checkpoint(eager=True).cache())
    stats = pages.agg(F.count('*').alias('n'),
                      F.sum(F.when(F.col('degree') == 0, 1).otherwise(0)).alias('dangling'),
                      F.max(F.when(F.col('page') == seed_page, F.col('degree'))).alias('seed_degree')).first()
    if stats.n == 0 or stats.seed_degree is None:
        raise ValueError('Graphe vide ou page de départ absente. Vérifier le fichier et la graine.')

    # Le poids d'un vrai lien est 1/deg. Les contributions nulles vers soi-même
    # (comme dans le cours) gardent les pages sans lien entrant dans le groupBy.
    weighted = (edges.join(pages, 'page')
                .select('page', 'dest', (1.0 / F.col('degree')).alias('weight'),
                        F.lit(0).alias('dangling')))
    zeros = pages.select('page', F.col('page').alias('dest'), F.lit(0.0).alias('weight'),
                         (F.col('degree') == 0).cast('int').alias('dangling'))
    # On partitionne une seule fois les liens statiques et on les garde en cache.
    # Le checkpoint évite aussi de revoir les Exchange de préparation dans explain().
    links = (weighted.union(zeros).repartition(partitions, 'page')
             .sortWithinPartitions('page').checkpoint(eager=True).cache())
    if links.count() != edge_count + stats.n:
        raise RuntimeError('Nombre de liens incorrect.')
    edges.unpersist()
    raw.unpersist()
    graph_stats = stats.asDict()
    graph_stats['edges'] = edge_count
    return links, pages, titles, graph_stats


def check_plan(df):
    # On vérifie le plan complet, sans masquer les Exchange éventuels.
    buffer = io.StringIO()
    with redirect_stdout(buffer):
        df.explain()
    plan = buffer.getvalue()
    exchanges = [line for line in plan.splitlines() if 'Exchange' in line]
    if (len(exchanges) != 1
            or not any(key in exchanges[0] for key in ('hashpartitioning(page#', 'hashpartitioning(dest#'))
            or 'SortMergeJoin' not in plan):
        raise RuntimeError('Le plan ne respecte pas le shuffle unique :\n' + plan)
    return plan


def pagerank(spark, links, pages, stats, seed_page=None):
    n = stats['n']
    mode = 'PR' if seed_page is None else 'PPR'
    if seed_page is None:
        v = F.lit(1.0 / n)
        dangling_mass = stats['dangling'] / n
    else:
        v = F.when(F.col('page') == seed_page, 1.0).otherwise(0.0)
        dangling_mass = float(stats['seed_degree'] == 0)

    start = time.perf_counter()
    ranks = pages.select('page', v.alias('rank')).checkpoint(eager=True)
    init_seconds = time.perf_counter() - start
    iterations = []
    for i in range(1, ITERATIONS + 1):
        start = time.perf_counter()
        spark.sparkContext.setJobDescription(f'{mode} iteration {i}')
        # Jointure locale grâce au même partitionnement par page.
        contributions = (links.join(ranks, 'page')
                         .select(F.col('dest').alias('page'),
                                 (F.col('rank') * F.col('weight')).alias('c'),
                                 'dangling'))
        # Le seul shuffle : regroupement par destination.
        # max(dangling) récupère le statut de la page transmis par son lien de poids zéro.
        incoming = contributions.groupBy('page').agg(F.sum('c').alias('incoming'),
                                                     F.max('dangling').alias('dangling'))
        updated = incoming.select('page',
                                  ((1 - D) * v + D * (F.col('incoming') + v * dangling_mass)).alias('rank'),
                                  'dangling')

        # Observation calcule les sommes pendant l'action de checkpoint.
        # Un agg().first() séparé créerait un Exchange SinglePartition en plus.
        obs = Observation(f'{mode}_{i}')
        updated = updated.observe(obs, F.sum('rank').alias('mass'),
                                  F.sum(F.col('rank') * F.col('dangling')).alias('dangling_mass'),
                                  F.count('*').alias('pages'))
        plan = check_plan(updated)
        if i == 2:
            # Le deuxième tour vérifie notamment le partitionnement après checkpoint.
            print(f'\n{mode} : plan de la deuxième itération\n{plan}', flush=True)
        # Checkpoint fiable : coupe la lignée sans repartitionner les rangs.
        ranks = updated.checkpoint(eager=True).select('page', 'rank')
        metrics = obs.get
        if (metrics['pages'] != n or not abs(metrics['mass'] - 1.0) < 1e-8
                or not -1e-8 <= metrics['dangling_mass'] <= 1 + 1e-8):
            raise RuntimeError(f'{mode} itération {i} : rangs invalides {metrics}')
        dangling_mass = metrics['dangling_mass']
        seconds = time.perf_counter() - start
        iterations.append({'iteration': i, 'seconds': seconds, **metrics})
        print(f'{mode} {i:02d}/{ITERATIONS} : {seconds:.2f} s, '
              f'somme={metrics["mass"]:.12f}, D={dangling_mass:.8f}', flush=True)
        if i == 2:
            iteration_plan = plan
    spark.sparkContext.setJobDescription('')
    return ranks, {'initialization_seconds': init_seconds, 'iterations': iterations,
                   'total_seconds': sum(row['seconds'] for row in iterations),
                   'mean_seconds': mean(row['seconds'] for row in iterations),
                   'plan_iteration_2': iteration_plan}


def top20(scores, titles, column):
    # On ne ramène au driver que le top 20, jamais l'ensemble des rangs.
    top = scores.orderBy(F.desc(column), 'page').limit(20)
    return [row.asDict() for row in titles.join(F.broadcast(top), 'page')
            .orderBy(F.desc(column), 'page').collect()]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--input', required=True)
    parser.add_argument('--output', required=True)
    parser.add_argument('--checkpoint-dir', required=True)
    parser.add_argument('--partitions', type=int, default=96)
    parser.add_argument('--fraction', type=float, choices=[0.1, 1.0], default=0.1)
    parser.add_argument('--seed-page', type=int, default=NANTES)
    args = parser.parse_args()
    if args.partitions < 2:
        parser.error('Il faut au moins deux partitions.')
    spark = build_spark(args.partitions)
    spark.sparkContext.setCheckpointDir(args.checkpoint_dir)
    try:
        start = time.perf_counter()
        raw = spark.read.parquet(args.input)
        links, pages, titles, stats = prepare_graph(raw, args.partitions, args.fraction, args.seed_page)
        seed_title = titles.filter(F.col('page') == args.seed_page).select('title').first()
        if seed_title is None or seed_title.title != 'Nantes':
            raise ValueError('La page choisie ne correspond pas au titre Nantes. Vérifier son identifiant.')
        preparation = time.perf_counter() - start
        print(f'Préparation du graphe : {preparation:.2f} s, {stats}', flush=True)
        pr, pr_metrics = pagerank(spark, links, pages, stats)
        ppr, ppr_metrics = pagerank(spark, links, pages, stats, args.seed_page)

        # On ne retient que les PPR au moins égaux au rang uniforme moyen (1/N).
        # Cela évite de mettre en tête des pages avec un PPR négligeable.
        threshold = 1.0 / stats['n']
        ratio = (pr.withColumnRenamed('rank', 'pr').join(ppr.withColumnRenamed('rank', 'ppr'), 'page')
                 .filter((F.col('ppr') >= threshold) & (F.col('pr') > 0))
                 .withColumn('ratio', F.col('ppr') / F.col('pr')))
        result = {'spark_version': spark.version, 'input': args.input, 'fraction': args.fraction,
                  'partitions': args.partitions, 'seed_page': args.seed_page,
                  'graph': stats, 'preparation_seconds': preparation, 'ppr_threshold': threshold,
                  'top_pr': top20(pr, titles, 'rank'), 'top_ppr': top20(ppr, titles, 'rank'),
                  'top_ratio': top20(ratio, titles, 'ratio'), 'pr': pr_metrics, 'ppr': ppr_metrics}
        report = json.dumps(result, indent=2, ensure_ascii=False)
        print(report, flush=True)
        spark.createDataFrame([(report,)], ['value']).write.mode('error').text(args.output)
        links.unpersist()
        pages.unpersist()
        titles.unpersist()
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
