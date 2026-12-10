import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import networkx as nx

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from pagerank import D, ITERATIONS, build_spark, prepare_graph, pagerank
from prepare_data import SCHEMA


def test_pagerank():
    # Cycle, puits 4, source 5, composante séparée et boucle réelle.
    edges = [(1, 2), (2, 3), (2, 4), (3, 1), (3, 4), (5, 1), (6, 7), (7, 6), (3, 3)]
    graph = nx.DiGraph(edges)
    # Un doublon ne doit pas compter comme un second lien.
    rows = [(u, str(u), v, str(v)) for u, v in edges + [edges[0]]]
    spark = build_spark(4)
    try:
        with TemporaryDirectory() as directory:
            spark.sparkContext.setCheckpointDir(directory)
            links, pages, _, stats = prepare_graph(spark.createDataFrame(rows, SCHEMA), 4, seed_page=1)
            assert stats['edges'] == len(edges)
            assert stats['n'] == len(graph)
            report = {'spark_version': spark.version, 'networkx_version': nx.__version__,
                      'damping': D, 'graph': stats}
            for seed in (None, 1):
                v = {p: 1 / len(graph) if seed is None else float(p == seed) for p in graph}
                expected = v.copy()
                # NetworkX s'arrête normalement à convergence. On force un pas
                # par appel pour comparer exactement 20 mises à jour (r0 = v).
                for _ in range(ITERATIONS):
                    expected = nx.pagerank(graph, alpha=D, personalization=v, dangling=v,
                                           nstart=expected, max_iter=1, tol=2.0)
                ranks, metrics = pagerank(spark, links, pages, stats, seed)
                actual = {row.page: row.rank for row in ranks.collect()}
                assert actual.keys() == expected.keys()
                assert abs(sum(actual.values()) - 1) < 1e-8
                error = max(abs(actual[p] - expected[p]) for p in expected)
                assert error < 1e-10, (seed, error)
                assert len(metrics['iterations']) == ITERATIONS
                report['pr' if seed is None else 'ppr'] = {
                    'seed_page': seed, 'max_error': error,
                    'mass': sum(actual.values()), 'passed': True,
                    'scores': [{'page': p, 'expected': expected[p], 'actual': actual[p],
                                'absolute_error': abs(actual[p] - expected[p])}
                               for p in sorted(expected)], **metrics}
                print(f'NetworkX OK (seed={seed}), erreur max={error:.3g}')
            output = Path(__file__).resolve().parents[1] / 'results/tests/networkx_validation.json'
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
    finally:
        spark.stop()


if __name__ == '__main__':
    test_pagerank()
