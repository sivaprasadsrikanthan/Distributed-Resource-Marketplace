from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import List

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / 'src'
RESULTS = ROOT / 'results'

WORKERS = [
    {'worker_id': 'W1', 'port': 5001, 'cpu': 120, 'memory': 140, 'network_cost': 1.5},
    {'worker_id': 'W2', 'port': 5002, 'cpu': 95, 'memory': 110, 'network_cost': 1.0},
    {'worker_id': 'W3', 'port': 5003, 'cpu': 80, 'memory': 90, 'network_cost': 2.2},
]


def start_workers() -> List[subprocess.Popen]:
    procs: List[subprocess.Popen] = []
    for w in WORKERS:
        cmd = [
            sys.executable, str(SRC / 'worker.py'),
            '--port', str(w['port']),
            '--worker-id', w['worker_id'],
            '--cpu', str(w['cpu']),
            '--memory', str(w['memory']),
            '--network-cost', str(w['network_cost']),
        ]
        procs.append(subprocess.Popen(cmd, cwd=str(SRC)))
    time.sleep(1.5)
    return procs


def stop_workers(procs: List[subprocess.Popen]) -> None:
    for p in procs:
        p.terminate()
    for p in procs:
        try:
            p.wait(timeout=3)
        except subprocess.TimeoutExpired:
            p.kill()


def main() -> None:
    parser = argparse.ArgumentParser(description='Run all DRM experiments')
    parser.add_argument('--num-tasks', type=int, default=15)
    parser.add_argument('--concurrency', type=int, default=6)
    args = parser.parse_args()

    RESULTS.mkdir(parents=True, exist_ok=True)
    workers = start_workers()
    try:
        for scheduler in ['round_robin', 'least_loaded', 'marketplace']:
            for workload in ['normal', 'high', 'burst']:
                print(f'\n>>> Running scheduler={scheduler} workload={workload}')
                cmd = [
                    sys.executable, str(SRC / 'coordinator.py'),
                    '--scheduler', scheduler,
                    '--workload', workload,
                    '--num-tasks', str(args.num_tasks),
                    '--concurrency', str(args.concurrency),
                    '--results-dir', str(RESULTS),
                ]
                subprocess.run(cmd, cwd=str(SRC), check=True)
    finally:
        stop_workers(workers)


if __name__ == '__main__':
    main()
