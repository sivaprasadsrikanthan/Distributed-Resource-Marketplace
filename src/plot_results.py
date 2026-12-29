from __future__ import annotations

import argparse
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd



def main() -> None:
    parser = argparse.ArgumentParser(description='Plot DRM experiment summary results')
    parser.add_argument('--summary', default='results/summary.csv')
    parser.add_argument('--output', default='results')
    args = parser.parse_args()

    summary_path = Path(args.summary)
    out_dir = Path(args.output)
    out_dir.mkdir(parents=True, exist_ok=True)

    df = pd.read_csv(summary_path)
    workloads = df['workload'].unique().tolist()

    for metric in ['avg_latency_ms', 'throughput_tasks_per_sec', 'fairness_index', 'coordinator_messages']:
        plt.figure(figsize=(8, 5))
        pivot = df.pivot(index='workload', columns='scheduler', values=metric)
        pivot.loc[workloads].plot(kind='bar')
        plt.title(metric.replace('_', ' ').title())
        plt.xlabel('Workload')
        plt.ylabel(metric.replace('_', ' ').title())
        plt.tight_layout()
        out_path = out_dir / f'{metric}.png'
        plt.savefig(out_path)
        plt.close()
        print(f'Saved plot: {out_path}')


if __name__ == '__main__':
    main()
