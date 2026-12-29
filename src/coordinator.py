from __future__ import annotations

import argparse
import os
import socket
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import List, Tuple

from common import send_json, recv_json
from metrics import MetricsCollector, TaskRecord, SummaryRecord
from models import Task, WorkerStatus
from schedulers import build_scheduler
from workloads import WorkloadFactory


DEFAULT_WORKERS: List[Tuple[str, int]] = [
    ('127.0.0.1', 5001),
    ('127.0.0.1', 5002),
    ('127.0.0.1', 5003),
]


class Coordinator:
    def __init__(self, workers: List[Tuple[str, int]], scheduler_name: str, results_dir: str) -> None:
        self.workers = workers
        self.scheduler = build_scheduler(scheduler_name)
        self.results_dir = results_dir
        self.messages = 0
        self.metrics = MetricsCollector()

    def _rpc(self, host: str, port: int, payload: dict) -> dict:
        self.messages += 1
        with socket.create_connection((host, port), timeout=10) as sock:
            send_json(sock, payload)
            return recv_json(sock)

    def get_worker_statuses(self) -> List[WorkerStatus]:
        statuses: List[WorkerStatus] = []
        for host, port in self.workers:
            response = self._rpc(host, port, {'type': 'status_request'})
            statuses.append(WorkerStatus(
                worker_id=response['worker_id'],
                cpu_available=response['cpu_available'],
                memory_available=response['memory_available'],
                network_cost=response['network_cost'],
                active_tasks=response['active_tasks'],
                completed_tasks=response['completed_tasks'],
            ))
        return statuses

    def dispatch_task(self, worker_endpoint: Tuple[str, int], task: Task) -> dict:
        host, port = worker_endpoint
        return self._rpc(host, port, {'type': 'execute_task', 'task': task.to_dict()})

    def run(self, workload: str, num_tasks: int, concurrency: int, seed: int) -> None:
        tasks = WorkloadFactory.make(workload, num_tasks=num_tasks, seed=seed)
        endpoint_by_id = {}
        for host, port in self.workers:
            ping = self._rpc(host, port, {'type': 'ping'})
            endpoint_by_id[ping['worker_id']] = (host, port)

        in_flight = []
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            for task in tasks:
                statuses = self.get_worker_statuses()
                chosen_worker, score = self.scheduler.choose_worker(task, statuses)
                endpoint = endpoint_by_id[chosen_worker.worker_id]
                dispatch_ts = time.time()
                future = pool.submit(self.dispatch_task, endpoint, task)
                in_flight.append((future, task, chosen_worker.worker_id, dispatch_ts, score))
                print(
                    f'[Coordinator] task={task.task_id} scheduler={self.scheduler.name} '
                    f'assigned={chosen_worker.worker_id} score={score:.3f}'
                )

            for future, task, worker_id, dispatch_ts, _score in in_flight:
                result = future.result()
                complete_ts = result['finished_at']
                self.metrics.add_task_record(TaskRecord(
                    task_id=task.task_id,
                    scheduler=self.scheduler.name,
                    assigned_worker=worker_id,
                    duration_ms=task.duration_ms,
                    dispatch_ts=dispatch_ts,
                    complete_ts=complete_ts,
                    completion_latency_ms=(complete_ts - dispatch_ts) * 1000.0,
                ))

        os.makedirs(self.results_dir, exist_ok=True)
        task_csv = os.path.join(self.results_dir, f'tasks_{self.scheduler.name}_{workload}.csv')
        summary_csv = os.path.join(self.results_dir, 'summary.csv')
        self.metrics.export_task_csv(task_csv)
        summary = SummaryRecord(
            scheduler=self.scheduler.name,
            workload=workload,
            num_tasks=num_tasks,
            avg_latency_ms=self.metrics.avg_latency_ms(),
            throughput_tasks_per_sec=self.metrics.throughput_tasks_per_sec(),
            fairness_index=self.metrics.fairness_index(),
            coordinator_messages=self.messages,
        )
        self.metrics.export_summary_csv(summary_csv, summary)
        print('\n=== Summary ===')
        print(f'Scheduler: {summary.scheduler}')
        print(f'Workload: {summary.workload}')
        print(f'Num tasks: {summary.num_tasks}')
        print(f'Avg latency (ms): {summary.avg_latency_ms:.2f}')
        print(f'Throughput (tasks/sec): {summary.throughput_tasks_per_sec:.2f}')
        print(f'Fairness index: {summary.fairness_index:.4f}')
        print(f'Coordinator messages: {summary.coordinator_messages}')
        print(f'Task results written to: {task_csv}')
        print(f'Summary written to: {summary_csv}')


def parse_worker_list(worker_str: str) -> List[Tuple[str, int]]:
    workers = []
    for item in worker_str.split(','):
        host, port = item.split(':')
        workers.append((host.strip(), int(port.strip())))
    return workers


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description='Distributed Resource Marketplace coordinator')
    parser.add_argument('--scheduler', choices=['round_robin', 'least_loaded', 'marketplace'], default='marketplace')
    parser.add_argument('--workload', choices=['normal', 'high', 'burst'], default='normal')
    parser.add_argument('--num-tasks', type=int, default=15)
    parser.add_argument('--concurrency', type=int, default=6)
    parser.add_argument('--seed', type=int, default=42)
    parser.add_argument('--workers', default='127.0.0.1:5001,127.0.0.1:5002,127.0.0.1:5003')
    parser.add_argument('--results-dir', default='../results')
    return parser.parse_args()


if __name__ == '__main__':
    args = parse_args()
    workers = parse_worker_list(args.workers)
    coord = Coordinator(workers=workers, scheduler_name=args.scheduler, results_dir=args.results_dir)
    coord.run(workload=args.workload, num_tasks=args.num_tasks, concurrency=args.concurrency, seed=args.seed)
