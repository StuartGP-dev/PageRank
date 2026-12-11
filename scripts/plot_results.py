import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use('Agg')
import matplotlib.pyplot as plt


ROOT = Path(__file__).resolve().parents[1]
WORKERS = (2, 4, 6)
RANKINGS = [
    ('top_pr', 'PageRank classique', 'rank'),
    ('top_ppr', 'Personalized PageRank - Nantes', 'rank'),
    ('top_ratio', 'Rapport PPR/PR', 'ratio'),
]
STATISTICS = [
    ('n', 'Nombre de pages'),
    ('edges', 'Nombre de liens'),
    ('dangling', 'Pages sans lien sortant'),
    ('seed_degree', 'Liens sortants de Nantes'),
]


def load_result(run_dir):
    """Lit le JSON contenu dans les fichiers de sortie Spark."""
    contents = []
    for path in sorted(run_dir.glob('part-*.txt')):
        content = path.read_text(encoding='utf-8').strip()
        if content:
            contents.append(content)
    if len(contents) != 1:
        raise ValueError(f'Résultat unique introuvable : {run_dir}')
    return json.loads(contents[0])


def load_experiments(results_dir, year, fraction):
    """Retient la dernière exécution terminée pour chaque cluster."""
    experiments = {}
    for workers in WORKERS:
        directory = results_dir / str(year) / fraction / f'{workers}w'
        if not directory.is_dir():
            continue
        runs = sorted(
            run for run in directory.iterdir()
            if run.is_dir() and (run / '_SUCCESS').exists()
        )
        if runs:
            experiments[workers] = load_result(runs[-1])
            print(f'Résultat chargé : {runs[-1]}')
    return experiments


def save_figure(fig, output, filename):
    output.mkdir(parents=True, exist_ok=True)
    path = output / filename
    fig.tight_layout()
    fig.savefig(path, dpi=300, bbox_inches='tight')
    plt.close(fig)
    print(f'Figure générée : {path}')


def write_table(file, headers, rows):
    """Écrit un tableau texte dont les colonnes s'ajustent au contenu."""
    headers = [str(value) for value in headers]
    rows = [[str(value) for value in row] for row in rows]
    widths = [max(len(h), *(len(row[i]) for row in rows))
              if rows else len(h) for i, h in enumerate(headers)]
    separator = '+' + '+'.join('-' * (w + 2) for w in widths) + '+\n'

    def line(values):
        return '| ' + ' | '.join(
            value.ljust(w) for value, w in zip(values, widths)
        ) + ' |\n'

    file.write(separator)
    file.write(line(headers))
    file.write(separator)
    for row in rows:
        file.write(line(row))
    file.write(separator)


def write_section(file, title):
    file.write('\n' + '=' * 80 + '\n' + title + '\n' + '=' * 80 + '\n')


def write_rankings(file, result):
    """Écrit les trois classements d'une année."""
    for key, title, score in RANKINGS:
        file.write(f'\nTOP 20 - {title}\n\n')
        write_table(file, ['Rang', 'Article', 'Score'], [
            (i, row['title'], f'{row[score]:.6e}')
            for i, row in enumerate(result[key], start=1)
        ])


def export_top20(experiments, output, year, fraction):
    """Génère le fichier top20.txt d'une année."""
    workers = max(experiments)
    directory = output / str(year) / fraction
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / 'top20.txt'
    with path.open('w', encoding='utf-8') as file:
        file.write(f'Wikipedia {year}\n')
        file.write(f'Données : {float(fraction):.0%}\n')
        file.write(f'Nombre de workers : {workers}\n')
        write_rankings(file, experiments[workers])
    print(f'Classements sauvegardés : {path}')


def plot_times(results, labels, xlabel, title, output, filename):
    """Trace les temps de calcul et de préparation."""
    x = list(range(len(results)))
    width = 0.30
    pr = [r['pr']['mean_seconds'] for r in results]
    ppr = [r['ppr']['mean_seconds'] for r in results]
    preparation = [r['preparation_seconds'] for r in results]
    fig, axes = plt.subplots(1, 2, figsize=(12, 5))

    bars_pr = axes[0].bar([i - width / 2 for i in x], pr, width, label='PR')
    bars_ppr = axes[0].bar([i + width / 2 for i in x], ppr, width, label='PPR')
    axes[0].bar_label(bars_pr, fmt='%.2f', padding=3)
    axes[0].bar_label(bars_ppr, fmt='%.2f', padding=3)
    axes[0].set_ylabel('Temps moyen par itération (s)')
    axes[0].set_title('Temps de calcul')
    axes[0].set_ylim(0, max(pr + ppr) * 1.25 or 1)
    axes[0].legend()

    bars = axes[1].bar(x, preparation, width=0.45)
    axes[1].bar_label(bars, fmt='%.2f', padding=3)
    axes[1].set_ylabel('Temps de préparation (s)')
    axes[1].set_title('Préparation du graphe')
    axes[1].set_ylim(0, max(preparation) * 1.20 or 1)

    for ax in axes:
        ax.set_xticks(x, labels)
        ax.set_xlabel(xlabel)
        ax.grid(axis='y', alpha=0.3)
    fig.suptitle(title)
    save_figure(fig, output, filename)


def plot_execution_times(experiments, output, year, fraction):
    workers = sorted(experiments)
    plot_times(
        [experiments[w] for w in workers], workers, 'Nombre de workers',
        f'Wikipedia {year} — {float(fraction):.0%} des données',
        output, f'execution_times_{year}_{fraction}.png'
    )


def plot_speedup(experiments, output, year, fraction):
    """Calcule le speedup à partir du cluster de 2 workers."""
    if 2 not in experiments or len(experiments) < 2:
        print('Speedup ignoré : configurations insuffisantes.')
        return
    workers = sorted(experiments)
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.plot(workers, [w / 2 for w in workers], '--', label='Speedup idéal')
    for mode, style, label in [('pr', 'o-', 'PageRank'),
                               ('ppr', 's-', 'Personalized PageRank')]:
        speedup = [experiments[2][mode]['total_seconds'] /
                   experiments[w][mode]['total_seconds'] for w in workers]
        ax.plot(workers, speedup, style, label=label)
    ax.set_xticks(workers)
    ax.set_xlabel('Nombre de workers')
    ax.set_ylabel('Speedup')
    ax.set_title(f'Scalabilité — Wikipedia {year}\n{float(fraction):.0%} des données')
    ax.legend()
    ax.grid(alpha=0.3)
    save_figure(fig, output, f'speedup_{year}_{fraction}.png')


def get_timings(result):
    return {
        'Préparation du graphe': result['preparation_seconds'],
        'PR total': result['pr']['total_seconds'],
        'PPR total': result['ppr']['total_seconds'],
        'PR moyen par itération': result['pr']['mean_seconds'],
        'PPR moyen par itération': result['ppr']['mean_seconds'],
    }


def factor(old, new):
    return f'x{new / old:.2f}' if old else 'N/A'


def export_comparison(old, new, results_dir, fraction, workers):
    """Écrit les résultats de 2008, ceux de 2018, puis leur comparaison."""
    path = results_dir / f'comparison_2008_2018_{fraction}.txt'
    common_counts = []
    with path.open('w', encoding='utf-8') as file:
        file.write('COMPARAISON WIKIPEDIA 2008 - 2018\n')
        file.write(f'Nombre de workers : {workers}\n')
        file.write(f'Données : {float(fraction):.0%}\n')

        # Parties 1 et 2 : les trois top 20 de chaque année.
        for section, year, result in [(1, 2008, old), (2, 2018, new)]:
            write_section(file, f'PARTIE {section} - WIKIPEDIA {year}')
            file.write('\nSTATISTIQUES DU GRAPHE\n\n')
            rows = [(label, f"{result['graph'][key]:,}")
                    for key, label in STATISTICS]
            rows.append(('Seuil PPR', f"{result['ppr_threshold']:.6e}"))
            write_table(file, ['Indicateur', 'Valeur'], rows)
            write_rankings(file, result)

        # Partie 3 : statistiques et performances comparées.
        write_section(file, 'PARTIE 3 - COMPARAISON 2008 - 2018')
        file.write('\nCOMPARAISON DES STATISTIQUES\n\n')
        rows = []
        for key, label in STATISTICS:
            a, b = old['graph'][key], new['graph'][key]
            rows.append((label, f'{a:,}', f'{b:,}', factor(a, b)))
        rows.append(('Seuil PPR', f"{old['ppr_threshold']:.6e}",
                     f"{new['ppr_threshold']:.6e}", '-'))
        write_table(file, ['Indicateur', '2008', '2018', 'Facteur'], rows)

        file.write('\nCOMPARAISON DES PERFORMANCES (secondes)\n\n')
        old_times, new_times = get_timings(old), get_timings(new)
        write_table(file, ['Indicateur', '2008', '2018', 'Facteur'], [
            (label, f'{a:.2f}', f'{new_times[label]:.2f}',
             factor(a, new_times[label])) for label, a in old_times.items()
        ])

        # Comparaison des articles par identifiant de page.
        for key, title, _ in RANKINGS:
            old_rows, new_rows = old[key], new[key]
            old_pages = {r['page']: (i, r['title'])
                         for i, r in enumerate(old_rows, start=1)}
            new_pages = {r['page']: (i, r['title'])
                         for i, r in enumerate(new_rows, start=1)}
            shared = old_pages.keys() & new_pages.keys()
            removed = old_pages.keys() - new_pages.keys()
            added = new_pages.keys() - old_pages.keys()
            common_counts.append(len(shared))

            write_section(file, f'COMPARAISON - {title}')
            file.write(f'Articles communs : {len(shared)}/20 ({len(shared) * 5} %)\n')
            file.write(f'Articles sortis : {len(removed)}\n')
            file.write(f'Articles entrés : {len(added)}\n')
            file.write(f"Premier en 2008 : {old_rows[0]['title'] if old_rows else 'N/A'}\n")
            file.write(f"Premier en 2018 : {new_rows[0]['title'] if new_rows else 'N/A'}\n")

            file.write('\nARTICLES COMMUNS ET EVOLUTION DES POSITIONS\n\n')
            rows = []
            for page in sorted(shared, key=lambda p: new_pages[p][0]):
                before, old_title = old_pages[page]
                after, new_title = new_pages[page]
                title_display = (new_title if old_title == new_title
                                 else f'{old_title} -> {new_title}')
                rows.append((title_display, before, after, f'{before - after:+d}'))
            write_table(file, ['Article', 'Rang 2008', 'Rang 2018', 'Evolution'], rows)
            file.write('Une évolution positive indique une progression.\n')

            file.write('\nARTICLES SORTIS DU CLASSEMENT\n\n')
            write_table(file, ['Rang 2008', 'Article'], [old_pages[p]
                        for p in sorted(removed, key=lambda p: old_pages[p][0])])
            file.write('\nARTICLES ENTRES DANS LE CLASSEMENT\n\n')
            write_table(file, ['Rang 2018', 'Article'], [new_pages[p]
                        for p in sorted(added, key=lambda p: new_pages[p][0])])

        write_section(file, 'SYNTHESE DE LA COMPARAISON')
        write_table(file, ['Classement', 'Articles communs', 'Conservation'], [
            (label, f'{count}/20', f'{count * 5} %')
            for label, count in zip(['PR', 'PPR', 'PPR/PR'], common_counts)
        ])
        file.write('\nComparaison par identifiant de page, sur 20 places.\n')
        file.write('Entrée ou sortie du top 20 ne signifie pas création ou suppression.\n')

    print(f'Comparaison sauvegardée : {path}')
    return common_counts


def plot_common_articles(common, output, fraction, workers):
    fig, ax = plt.subplots(figsize=(8, 5))
    bars = ax.bar(['PR', 'PPR', 'PPR/PR'], common, width=0.50)
    ax.bar_label(bars, labels=[f'{n}/20 ({n * 5} %)' for n in common], padding=4)
    ax.set_ylim(0, 20)
    ax.set_yticks(range(0, 21, 2))
    ax.set_ylabel('Nombre d’articles communs')
    ax.set_title(f'Articles communs aux top 20 : 2008 et 2018\n'
                 f'{workers} workers — {float(fraction):.0%} des données')
    ax.grid(axis='y', alpha=0.3)
    save_figure(fig, output, f'comparison_2008_2018_{fraction}.png')


def plot_comparison(results_dir, output, fraction):
    old_runs = load_experiments(results_dir, 2008, fraction)
    new_runs = load_experiments(results_dir, 2018, fraction)
    common_workers = sorted(set(old_runs) & set(new_runs))
    if not common_workers:
        print('Bonus ignoré : résultats comparables indisponibles.')
        return
    workers = common_workers[0]
    old, new = old_runs[workers], new_runs[workers]
    print(f'\nComparaison 2008-2018 avec {workers} workers')
    common = export_comparison(old, new, results_dir, fraction, workers)
    plot_common_articles(common, output, fraction, workers)
    plot_times([old, new], ['2008', '2018'], 'Année',
               f'Comparaison Wikipedia 2008 - 2018\n'
               f'{workers} workers — {float(fraction):.0%} des données',
               output, f'performance_2008_2018_{fraction}.png')


def show_validation(results_dir):
    path = results_dir / 'tests' / 'networkx_validation.json'
    if not path.exists():
        print('Résultats NetworkX indisponibles.')
        return
    validation = json.loads(path.read_text(encoding='utf-8'))
    print('\nValidation NetworkX :')
    for mode in ('pr', 'ppr'):
        result = validation[mode]
        print(f"{mode.upper()} : passed={result['passed']}, "
              f"erreur maximale={result['max_error']:.3e}, "
              f"somme={result['mass']:.12f}")


def main():
    parser = argparse.ArgumentParser(description='Visualisation des résultats PageRank et PPR')
    parser.add_argument('--results', type=Path, default=ROOT / 'results')
    parser.add_argument('--output', type=Path, default=ROOT / 'figures')
    parser.add_argument('--year', type=int, choices=[2008, 2018], default=2018)
    parser.add_argument('--fraction', choices=['0.1', '1.0'], default='1.0')
    args = parser.parse_args()
    experiments = load_experiments(args.results, args.year, args.fraction)
    if not experiments:
        parser.error('Aucune expérience terminée trouvée.')

    if len(experiments) > 1:
        plot_execution_times(experiments, args.output, args.year, args.fraction)
        plot_speedup(experiments, args.output, args.year, args.fraction)
    else:
        print('Une seule configuration : pas de graphique de scalabilité.')

    export_top20(experiments, args.results, args.year, args.fraction)
    plot_comparison(args.results, args.output, args.fraction)
    show_validation(args.results)


if __name__ == '__main__':
    main()
