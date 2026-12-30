"""Render aggregate benchmark metrics as portable SVG charts without dependencies.
Each chart compares scheduler means with sample standard deviation error bars.
"""
import argparse
import csv
from html import escape
from pathlib import Path


# Draw one metric grouped by workload with labeled sample-variation bars.
def render(rows, metric):
    width, left, plot_width = 1100, 300, 650
    values = [float(r[f'{metric}_mean']) + float(r[f'{metric}_stdev']) for r in rows]
    maximum = max(values + [1e-9])
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{80 + 35 * len(rows)}">',
             '<rect width="100%" height="100%" fill="white"/>',
             f'<text x="20" y="25" font-family="sans-serif">{escape(metric)}: mean +/- sample SD across seeds</text>']
    for index, row in enumerate(rows):
        y = 60 + index * 35
        mean, sd = float(row[f'{metric}_mean']), float(row[f'{metric}_stdev'])
        scale = plot_width / maximum
        parts.extend([f'<text x="10" y="{y + 14}" font-family="sans-serif" font-size="13">{escape(row["workload"] + " / " + row["scheduler"])}</text>',
                      f'<rect x="{left}" y="{y}" width="{mean * scale}" height="20" fill="#337ca0"/>',
                      f'<path d="M {left + max(0, mean - sd) * scale} {y+10} H {left + (mean + sd) * scale}" stroke="#111" stroke-width="3"/>',
                      f'<text x="{left + (mean + sd) * scale + 5}" y="{y+14}" font-family="sans-serif" font-size="12">{mean:.3f}</text>'])
    return '\n'.join(parts + ['</svg>'])


# Load aggregate rows and export throughput, latency, and fairness figures.
def main():
    parser = argparse.ArgumentParser(description='Plot aggregate DRM benchmark CSV')
    parser.add_argument('--summary', default='results/benchmark/aggregate.csv')
    parser.add_argument('--output', default='results/benchmark/plots')
    args = parser.parse_args()
    with open(args.summary, newline='', encoding='utf-8') as stream:
        rows = list(csv.DictReader(stream))
    if not rows:
        raise ValueError('Aggregate CSV is empty')
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    for metric in ('avg_latency_ms', 'p95_latency_ms', 'throughput_tasks_per_sec', 'fairness_index'):
        path = output / f'{metric}.svg'
        path.write_text(render(rows, metric), encoding='utf-8')
        print(f'Saved plot: {path}')


if __name__ == '__main__':
    main()
