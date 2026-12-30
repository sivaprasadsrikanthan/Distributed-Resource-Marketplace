"""Run isolated, paired multi-seed experiments for every scheduling policy.
Fresh workers use explicit seeds; aggregates and paired deltas measure variation.
"""
import argparse
import json
from pathlib import Path
import platform
import socket
import statistics
import subprocess
import sys
import tempfile
import time

from common import rpc
from coordinator import Coordinator, SCHEDULERS
from metrics import write_csv

ROOT = Path(__file__).resolve().parents[1]


# Wait for the child worker to become healthy or fail with a bounded startup error.
def wait_ready(process, endpoint, worker_id):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f'Worker {worker_id} exited during startup')
        try:
            if rpc(endpoint, {'type': 'ping'}, timeout=.2).get('worker_id') == worker_id:
                return
        except (OSError, ValueError):
            pass
        time.sleep(.05)
    raise TimeoutError(f'Worker {worker_id} did not become ready')


# Start fresh heterogeneous workers, run one policy, and always stop child processes.
def run_one(args, scheduler, workload, seed):
    workers = {f'W{i}': ('127.0.0.1', args.base_port + i - 1) for i in range(1, 4)}
    processes = []
    with tempfile.TemporaryDirectory(prefix='drm-workers-') as state:
        try:
            for index, (worker_id, endpoint) in enumerate(workers.items()):
                # Refuse to accidentally use an unrelated server already on this port.
                with socket.socket() as probe:
                    probe.bind(endpoint)
                command = [sys.executable, str(ROOT / 'src/worker.py'), '--worker-id', worker_id,
                           '--port', str(endpoint[1]), '--cpu', str([120, 95, 80][index]),
                           '--memory', str([140, 110, 90][index]), '--network-cost', str([1.5, 1, 2.2][index]),
                           '--seed', str(seed + index), '--max-concurrency', str(args.worker_concurrency),
                           '--state-dir', state, '--token-env', 'DRM_BENCHMARK_UNUSED_TOKEN']
                process = subprocess.Popen(command, cwd=ROOT)
                processes.append(process)
                wait_ready(process, endpoint, worker_id)
            coordinator = Coordinator(workers, scheduler, args.results_dir, alpha=args.alpha,
                                      beta=args.beta, gamma=args.gamma, task_timeout=args.task_timeout)
            return coordinator.run(workload, args.num_tasks, args.concurrency, seed)
        finally:
            for process in processes:
                process.terminate()
            for process in processes:
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


# Calculate per-policy means and sample standard deviations across paired seeds.
def aggregate(rows):
    output = []
    for scheduler, workload in sorted({(r['scheduler'], r['workload']) for r in rows}):
        group = [r for r in rows if r['scheduler'] == scheduler and r['workload'] == workload]
        row = dict(scheduler=scheduler, workload=workload, seeds=len(group))
        for metric in ('completed', 'failed', 'unknown', 'avg_latency_ms', 'p95_latency_ms',
                       'throughput_tasks_per_sec', 'fairness_index'):
            values = [r[metric] for r in group]
            row[f'{metric}_mean'] = statistics.mean(values)
            row[f'{metric}_stdev'] = statistics.stdev(values) if len(values) > 1 else 0.0
        output.append(row)
    return output


# Report paired marketplace changes without assuming the new policy wins.
def compare(rows):
    output = []
    for workload in sorted({r['workload'] for r in rows}):
        baseline = {r['seed']: r for r in rows if r['workload'] == workload and r['scheduler'] == 'marketplace_legacy'}
        improved = {r['seed']: r for r in rows if r['workload'] == workload and r['scheduler'] == 'marketplace'}
        shared = sorted(baseline.keys() & improved.keys())
        for metric in ('avg_latency_ms', 'p95_latency_ms', 'throughput_tasks_per_sec', 'fairness_index'):
            if not shared:
                continue
            deltas = [improved[s][metric] - baseline[s][metric] for s in shared]
            output.append(dict(workload=workload, metric=metric, paired_seeds=len(shared),
                               delta_mean=statistics.mean(deltas),
                               delta_stdev=statistics.stdev(deltas) if len(deltas) > 1 else 0.0,
                               better_direction='lower' if 'latency' in metric else 'higher'))
    return output


# Validate benchmark options and write reproducibility metadata plus CSV comparisons.
def main():
    parser = argparse.ArgumentParser(description='Paired DRM benchmarks with fresh workers')
    parser.add_argument('--seeds', nargs='+', type=int, default=[11, 22, 33])
    parser.add_argument('--schedulers', nargs='+', choices=SCHEDULERS, default=SCHEDULERS)
    parser.add_argument('--workloads', nargs='+', choices=['normal', 'high', 'burst'], default=['normal', 'high', 'burst'])
    parser.add_argument('--num-tasks', type=int, default=15)
    parser.add_argument('--concurrency', type=int, default=6)
    parser.add_argument('--worker-concurrency', type=int, default=2)
    parser.add_argument('--base-port', type=int, default=5001)
    parser.add_argument('--results-dir', default='results/benchmark')
    parser.add_argument('--task-timeout', type=float, default=30)
    parser.add_argument('--alpha', type=float, default=.5)
    parser.add_argument('--beta', type=float, default=.3)
    parser.add_argument('--gamma', type=float, default=.2)
    args = parser.parse_args()
    if len(set(args.seeds)) != len(args.seeds) or any(s < 0 or s > 2**32 - 3 for s in args.seeds):
        parser.error('Seeds must be distinct integers between 0 and 4294967293')
    if not 1024 <= args.base_port <= 65533 or not 1 <= args.worker_concurrency <= 32:
        parser.error('Invalid port or worker concurrency')
    output = Path(args.results_dir)
    if (output / 'summary.csv').exists():
        parser.error('Use a fresh results directory to avoid mixing benchmark batches')
    output.mkdir(parents=True, exist_ok=True)
    metadata = dict(python=sys.version, platform=platform.platform(), options=vars(args),
                    work='SHA-256 of 1 MiB blocks plus allocated/touched memory pages',
                    network='Configured cost model; no traffic shaping', timestamp=time.time())
    (output / 'metadata.json').write_text(json.dumps(metadata, indent=2), encoding='utf-8')
    rows = []
    for workload in args.workloads:
        for seed in args.seeds:
            for scheduler in args.schedulers:
                rows.append(run_one(args, scheduler, workload, seed))
    write_csv(output / 'aggregate.csv', aggregate(rows))
    write_csv(output / 'comparison.csv', compare(rows))
    print(f'Benchmark complete: {output / "aggregate.csv"}', flush=True)


if __name__ == '__main__':
    main()
