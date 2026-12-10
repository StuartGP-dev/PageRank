
import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use('Agg')
import matplotlib.pyplot as plt


ROOT = Path(__file__).resolve().parents[1]
WORKERS = (2, 4, 6)


def load_result(run_dir):
    """Lit le résultat JSON produit par Spark."""
    contents = []

    for file in sorted(run_dir.glob('part-*.txt')):
        content = file.read_text(encoding='utf-8').strip()
        if content:
            contents.append(content)

    if len(contents) != 1:
        raise ValueError(f'Résultat unique introuvable : {run_dir}')

    return json.loads(contents[0])


def load_experiments(results_dir, year, fraction):
    """Récupère les expériences terminées pour chaque cluster."""
    experiments = {}

    for workers in WORKERS:
        directory = results_dir / str(year) / fraction / f'{workers}w'

        if not directory.exists():
            continue

        runs = sorted(
            run for run in directory.iterdir()
            if run.is_dir() and (run / '_SUCCESS').exists()
        )

        if runs:
            # En cas de plusieurs exécutions, on retient la plus récente.
            run = runs[-1]
            experiments[workers] = load_result(run)
            print(f'Résultat chargé : {run}')

    return experiments


def save_figure(fig, output, filename):
    """Sauvegarde une figure et libère la mémoire."""
    path = output / filename
    fig.tight_layout()
    fig.savefig(path, dpi=300, bbox_inches='tight')
    plt.close(fig)
    print(f'Figure générée : {path}')


def plot_execution_times(experiments, output, year, fraction):
    """Compare les temps de calcul et de préparation."""
    workers = sorted(experiments)
    x = list(range(len(workers)))
    width = 0.35

    pr = [experiments[w]['pr']['mean_seconds'] for w in workers]
    ppr = [experiments[w]['ppr']['mean_seconds'] for w in workers]
    preparation = [experiments[w]['preparation_seconds'] for w in workers]

    fig, axes = plt.subplots(1, 2, figsize=(12, 5))

    # Temps moyen par itération.
    axes[0].bar([i - width / 2 for i in x], pr, width, label='PR')
    axes[0].bar([i + width / 2 for i in x], ppr, width, label='PPR')
    axes[0].set_xticks(x, workers)
    axes[0].set_xlabel('Nombre de workers')
    axes[0].set_ylabel('Temps moyen par itération (s)')
    axes[0].set_title('Temps de calcul')
    axes[0].legend()
    axes[0].grid(axis='y', alpha=0.3)

    # Temps de préparation du graphe.
    axes[1].bar(x, preparation)
    axes[1].set_xticks(x, workers)
    axes[1].set_xlabel('Nombre de workers')
    axes[1].set_ylabel('Temps de préparation (s)')
    axes[1].set_title('Préparation du graphe')
    axes[1].grid(axis='y', alpha=0.3)

    fig.suptitle(f'Wikipedia {year} — {float(fraction):.0%} des données')

    save_figure(fig, output, f'execution_times_{year}_{fraction}.png')


def plot_speedup(experiments, output, year, fraction):
    """Compare le speedup mesuré au speedup linéaire."""
    if 2 not in experiments or len(experiments) < 2:
        print('Speedup ignoré : configurations insuffisantes.')
        return

    workers = sorted(experiments)

    pr = [
        experiments[2]['pr']['total_seconds']
        / experiments[w]['pr']['total_seconds']
        for w in workers
    ]

    ppr = [
        experiments[2]['ppr']['total_seconds']
        / experiments[w]['ppr']['total_seconds']
        for w in workers
    ]

    ideal = [w / 2 for w in workers]

    fig, ax = plt.subplots(figsize=(8, 5))

    ax.plot(workers, ideal, '--', label='Speedup linéaire')
    ax.plot(workers, pr, 'o-', label='PageRank')
    ax.plot(workers, ppr, 's-', label='Personalized PageRank')

    ax.set_xticks(workers)
    ax.set_xlabel('Nombre de workers')
    ax.set_ylabel('Speedup')
    ax.set_title(f'Scalabilité — Wikipedia {year}')
    ax.legend()
    ax.grid(alpha=0.3)

    save_figure(fig, output, f'speedup_{year}_{fraction}.png')


def plot_comparison(results_dir, output, fraction):
    """Compare les classements de 2008 et 2018."""
    old = load_experiments(results_dir, 2008, fraction)
    new = load_experiments(results_dir, 2018, fraction)

    common_workers = sorted(set(old) & set(new))

    if not common_workers:
        print('Bonus ignoré : résultats 2008 et 2018 comparables indisponibles.')
        return

    # Comparaison avec le même nombre de workers et la même fraction.
    workers = common_workers[0]
    old = old[workers]
    new = new[workers]

    labels = ['PR', 'PPR', 'PPR/PR']
    keys = ['top_pr', 'top_ppr', 'top_ratio']
    common = []

    for label, key in zip(labels, keys):
        old_pages = {row['page'] for row in old[key]}
        new_pages = {row['page'] for row in new[key]}

        common.append(len(old_pages & new_pages))

        print(f'{label} : {common[-1]} articles communs')
        print(f"  Premier en 2008 : {old[key][0]['title'] if old[key] else 'N/A'}")
        print(f"  Premier en 2018 : {new[key][0]['title'] if new[key] else 'N/A'}")

    fig, ax = plt.subplots(figsize=(8, 5))

    bars = ax.bar(labels, common)
    ax.bar_label(bars)
    ax.set_ylim(0, 20)
    ax.set_ylabel('Nombre d’articles communs')
    ax.set_title(
        f'Articles communs aux top 20 : 2008 et 2018\n'
        f'{workers} workers — {float(fraction):.0%} des données'
    )
    ax.grid(axis='y', alpha=0.3)

    save_figure(fig, output, f'comparison_2008_2018_{fraction}.png')


def export_top20(experiments, output, year, fraction):
    """Exporte les trois top 20 sous forme de tableaux texte."""

    # On utilise le cluster ayant le plus grand nombre de workers.
    workers = max(experiments)
    result = experiments[workers]

    directory = output / str(year) / fraction
    directory.mkdir(parents=True, exist_ok=True)

    path = directory / 'top20.txt'

    rankings = [
        ('top_pr', 'PageRank classique', 'rank'),
        ('top_ppr', 'Personalized PageRank - Nantes', 'rank'),
        ('top_ratio', 'Rapport PPR/PR', 'ratio')
    ]

    with path.open('w', encoding='utf-8') as file:
        file.write(f'Wikipedia {year}\n')
        file.write(f'Données : {float(fraction):.0%}\n')
        file.write(f'Nombre de workers : {workers}\n')

        for key, title, score in rankings:
            rows = result[key]

            # La largeur s'adapte automatiquement aux titres.
            width = max([len(row['title']) for row in rows] + [10])

            file.write(f'\nTOP 20 - {title}\n\n')

            separator = f'+------+{"-" * (width + 2)}+----------------+\n'

            file.write(separator)
            file.write(f'| Rang | {"Article":<{width}} | {"Score":>14} |\n')
            file.write(separator)

            for position, row in enumerate(rows, start=1):
                file.write(
                    f"| {position:4d} | "
                    f"{row['title']:<{width}} | "
                    f"{row[score]:14.6e} |\n"
                )

            file.write(separator)

    print(f'Classements sauvegardés : {path}')


def show_validation(results_dir):
    """Affiche les résultats de validation avec NetworkX."""
    path = results_dir / 'tests' / 'networkx_validation.json'

    if not path.exists():
        print('Résultats NetworkX indisponibles.')
        return

    validation = json.loads(path.read_text(encoding='utf-8'))

    print('\nValidation NetworkX :')

    for mode in ('pr', 'ppr'):
        result = validation[mode]
        print(
            f"{mode.upper()} : "
            f"passed={result['passed']}, "
            f"erreur maximale={result['max_error']:.3e}, "
            f"somme={result['mass']:.12f}"
        )


def main():
    parser = argparse.ArgumentParser(
        description='Visualisation et analyse des résultats PageRank et PPR'
    )

    parser.add_argument('--results', type=Path, default=ROOT / 'results')
    parser.add_argument('--output', type=Path, default=ROOT / 'figures')
    parser.add_argument('--year', type=int, choices=[2008, 2018], default=2018)
    parser.add_argument('--fraction', choices=['0.1', '1.0'], default='1.0')

    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)

    experiments = load_experiments(
        args.results, args.year, args.fraction
    )

    if not experiments:
        parser.error('Aucune expérience terminée trouvée.')

    # Génération des graphiques de performance.
    plot_execution_times(
        experiments, args.output, args.year, args.fraction
    )

    plot_speedup(
        experiments, args.output, args.year, args.fraction
    )

    # Export des trois classements dans un fichier texte.
    export_top20(
        experiments, args.results, args.year, args.fraction
    )

    # Comparaison historique si les résultats sont disponibles.
    plot_comparison(
        args.results, args.output, args.fraction
    )

    # Affichage des résultats des tests.
    show_validation(args.results)


if __name__ == '__main__':
    main()
