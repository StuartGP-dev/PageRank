"""Figures de performance des exécutions sur le graphe complet d'une année."""
import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use('Agg')
import matplotlib.pyplot as plt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--results', type=Path, default=Path(__file__).resolve().parents[1] / 'results')
    parser.add_argument('--year', type=int, default=2018)
    args = parser.parse_args()
    root = args.results / str(args.year) / '1.0'
    runs = []
    for path in sorted(root.glob('*w/*/part-*.txt')):
        if path.stat().st_size:
            workers = int(path.parents[1].name[:-1])
            runs.append((workers, path.parent.name, json.loads(path.read_text(encoding='utf-8'))))
    if not runs:
        parser.error(f'Aucun rapport complet dans {root}')
    runs.sort(key=lambda run: run[:2])
    counts = [workers for workers, _, _ in runs]
    labels = [str(w) if counts.count(w) == 1 else f'{w}\n{run_id}' for w, run_id, _ in runs]
    output = args.results / 'figures'
    output.mkdir(exist_ok=True)

    fig, (prep, avg) = plt.subplots(1, 2, figsize=(9, 4), layout='constrained')
    positions = range(len(runs))
    prep.bar(positions, [d['preparation_seconds'] for _, _, d in runs], color='#587889')
    prep.set_title('Préparation du graphe')
    for mode, shift, color in [('pr', -0.18, '#286685'), ('ppr', 0.18, '#ad4b28')]:
        avg.bar([i + shift for i in positions], [d[mode]['mean_seconds'] for _, _, d in runs],
                width=0.36, label=mode.upper(), color=color)
    avg.set_title('Moyenne par itération')
    avg.legend()
    for ax in (prep, avg):
        ax.set(xticks=list(positions), xticklabels=labels, xlabel='Workers', ylabel='Secondes')
    fig.savefig(output / f'performance-{args.year}.png', dpi=150)
    plt.close(fig)

    fig, axes = plt.subplots(2, 1, figsize=(8, 6), sharex=True, sharey=True, layout='constrained')
    for ax, mode in zip(axes, ('pr', 'ppr')):
        for label, (_, _, d) in zip(labels, runs):
            rows = d[mode]['iterations']
            ax.plot([row['iteration'] for row in rows], [row['seconds'] for row in rows],
                    marker='.', label=f'{label} workers')
        ax.set(title=mode.upper(), ylabel='Secondes', ylim=(0, None))
        ax.legend()
    axes[-1].set_xlabel('Itération')
    axes[-1].set_xticks([row['iteration'] for row in runs[0][2]['pr']['iterations']])
    fig.savefig(output / f'iterations-{args.year}.png', dpi=150)
    plt.close(fig)


if __name__ == '__main__':
    main()
