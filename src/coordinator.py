"""Coordinate timed arrivals, capacity reservations, health checks, and safe retries.
A single event loop owns scheduling state and exports task results and live telemetry.
"""
import argparse
from dataclasses import replace
import json
import math
from pathlib import Path
import re
import time
import uuid

from common import add_client_args, client_settings, rpc
from metrics import MetricsCollector, TaskRecord, write_csv
from models import WorkerStatus
from schedulers import build_scheduler
from workloads import WorkloadFactory

SCHEDULERS = ['round_robin', 'least_loaded', 'marketplace_legacy', 'marketplace']


# Validate explicit discovery entries so offline workers retain stable identities.
def load_workers(path=None):
    entries = json.loads(Path(path).read_text()) if path else [
        {'worker_id': f'W{i}', 'host': '127.0.0.1', 'port': 5000 + i} for i in range(1, 4)]
    if isinstance(entries, dict):
        if set(entries) != {'_summary', 'workers'}:
            raise ValueError('Discovery object requires _summary and workers')
        entries = entries['workers']
    if not isinstance(entries, list) or not entries:
        raise ValueError('Workers file must contain a nonempty list')
    workers = {}
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) != {'worker_id', 'host', 'port'}:
            raise ValueError('Worker entries require worker_id, host, port')
        worker_id, host, port = entry['worker_id'], entry['host'], entry['port']
        if not isinstance(worker_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', worker_id) or worker_id in workers:
            raise ValueError('Worker IDs must be distinct and valid')
        if not isinstance(host, str) or not host or type(port) is not int or not 1 <= port <= 65535:
            raise ValueError('Invalid worker endpoint')
        endpoint = (host, port)
        if endpoint in workers.values():
            raise ValueError('Duplicate worker endpoint')
        workers[worker_id] = endpoint
    return workers


class Coordinator:
    # Configure a bounded run without creating background submission queues.
    def __init__(self, workers, scheduler_name='marketplace', results_dir='results',
                 token='', context=None, timeout=.5, retries=3, task_timeout=30,
                 alpha=.5, beta=.3, gamma=.2):
        if (not workers or type(retries) is not int or not 1 <= retries <= 100
                or not math.isfinite(timeout) or not 0 < timeout <= 30
                or not math.isfinite(task_timeout) or not 0 < task_timeout <= 3600):
            raise ValueError('Invalid coordinator limits')
        self.workers, self.results_dir = workers, Path(results_dir)
        self.scheduler = build_scheduler(scheduler_name, alpha, beta, gamma)
        self.token, self.context = token, context
        self.timeout, self.retries, self.task_timeout = timeout, retries, task_timeout
        self.messages = 0
        self.metrics = MetricsCollector(workers)
        self.telemetry = []

    # Count every attempt and enforce finite RPC deadlines.
    def _rpc(self, worker_id, payload):
        self.messages += 1
        return rpc(self.workers[worker_id], payload, self.token, self.context, self.timeout)

    # Check worker identity and validate capacity fields before using them to schedule.
    def get_worker_statuses(self):
        statuses = {}
        for worker_id in self.workers:
            try:
                data = self._rpc(worker_id, {'type': 'status_request'})
                if data.pop('state') != 'healthy':
                    continue
                status = WorkerStatus(**data)
                if status.worker_id != worker_id:
                    continue
                fields = (status.cpu_available, status.memory_available, status.cpu_capacity,
                          status.memory_capacity, status.network_cost, status.active_tasks,
                          status.completed_tasks, status.max_concurrency)
                if any(isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or v < 0 for v in fields):
                    continue
                if min(status.cpu_capacity, status.memory_capacity, status.max_concurrency) <= 0:
                    continue
                if (type(status.max_concurrency) is not int or type(status.active_tasks) is not int
                        or type(status.completed_tasks) is not int or status.max_concurrency > 32
                        or status.active_tasks > status.max_concurrency
                        or status.cpu_available > status.cpu_capacity
                        or status.memory_available > status.memory_capacity):
                    continue
                statuses[worker_id] = status
            except (OSError, ValueError, TypeError, KeyError):
                continue
        return statuses

    # Subtract local in-flight reservations without counting fresh remote usage twice.
    def available(self, statuses, active):
        result = []
        for worker_id, status in statuses.items():
            tasks = [item['task'] for item in active.values() if item['worker'] == worker_id]
            result.append(replace(status,
                                  cpu_available=min(status.cpu_available, status.cpu_capacity - sum(t.cpu_demand for t in tasks)),
                                  memory_available=min(status.memory_available, status.memory_capacity - sum(t.memory_demand for t in tasks)),
                                  active_tasks=max(status.active_tasks, len(tasks))))
        return result

    # Save terminal outcomes using coordinator timestamps, never remote wall clocks.
    def finish(self, task, worker_id, outcome, arrival, attempts, wait_ms):
        now = time.monotonic()
        self.metrics.add_task_record(TaskRecord(task.task_id, self.scheduler.name, worker_id,
                                                task.duration_ms, arrival, now, (now - arrival) * 1000,
                                                outcome, attempts, wait_ms))

    # Publish live queue, reservation, completion, and latency measurements atomically.
    def snapshot(self, run_id, queued, active, statuses, start):
        elapsed = time.monotonic() - start
        workers = []
        for worker_id in self.workers:
            status = statuses.get(worker_id)
            tasks = [item['task'] for item in active.values() if item['worker'] == worker_id]
            workers.append(dict(worker_id=worker_id, healthy=status is not None,
                                active_tasks=len(tasks), queue_length=0,
                                cpu_utilization=max(sum(t.cpu_demand for t in tasks) / status.cpu_capacity,
                                                    1 - status.cpu_available / status.cpu_capacity) if status else 0,
                                memory_utilization=max(sum(t.memory_demand for t in tasks) / status.memory_capacity,
                                                       1 - status.memory_available / status.memory_capacity) if status else 0))
        data = dict(run_id=run_id, elapsed_sec=elapsed, queue_length=queued, workers=workers,
                    completed=len(self.metrics.latencies()), failed=sum(r.outcome != 'done' for r in self.metrics.task_records),
                    throughput=len(self.metrics.latencies()) / max(elapsed, 1e-9),
                    avg_latency_ms=self.metrics.avg_latency_ms())
        self.telemetry.append(data)
        temporary = self.results_dir / 'live.tmp'
        temporary.write_text(json.dumps(data), encoding='utf-8')
        temporary.replace(self.results_dir / 'live.json')

    # Release arrived work only when slots and resources fit; retry on the same identity.
    def run(self, workload, num_tasks, concurrency, seed, run_id=None):
        if not 1 <= concurrency <= 256:
            raise ValueError('Concurrency must be between 1 and 256')
        tasks = WorkloadFactory.make(workload, num_tasks, seed)
        run_id = run_id or uuid.uuid4().hex
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,80}', run_id):
            raise ValueError('Invalid run ID')
        self.metrics = MetricsCollector(self.workers)
        self.telemetry, self.messages = [], 0
        self.results_dir.mkdir(parents=True, exist_ok=True)
        start = time.monotonic()
        pending = list(tasks)
        active, attempts, next_attempt = {}, {}, {}
        statuses = {}
        next_health = next_snapshot = start
        while pending or active:
            now = time.monotonic()
            if now >= next_health:
                statuses = self.get_worker_statuses()
                next_health = time.monotonic() + .2
            for task_id, item in list(active.items()):
                if now < item['next_poll']:
                    continue
                task, worker_id = item['task'], item['worker']
                arrival = start + task.arrival_ms / 1000
                if now - arrival > self.task_timeout:
                    self.finish(task, worker_id, 'unknown', arrival, item['attempts'], item['wait'])
                    del active[task_id]
                    continue
                try:
                    # A lost submission reply is retried only on its original worker.
                    if item['uncertain']:
                        item['attempts'] += 1
                    payload = {'type': 'submit', 'run_id': run_id, 'task': task.to_dict()} if item['uncertain'] else {
                        'type': 'result', 'run_id': run_id, 'task_id': task_id}
                    response = self._rpc(worker_id, payload)
                    state = response.get('state')
                    if state in ('done', 'failed', 'unknown'):
                        self.finish(task, worker_id, state, arrival, item['attempts'], item['wait'])
                        del active[task_id]
                    elif state == 'running':
                        item['uncertain'], item['errors'] = False, 0
                    elif item['uncertain'] and state in ('busy', 'rejected'):
                        # A delayed original submit may still arrive after this refusal.
                        self.finish(task, worker_id, 'unknown', arrival, item['attempts'], item['wait'])
                        del active[task_id]
                    else:
                        raise ValueError('Missing or invalid task state; execution is uncertain')
                except (OSError, ValueError, KeyError, TypeError):
                    item['errors'] += 1
                    statuses.pop(worker_id, None)
                    if item['errors'] >= self.retries:
                        self.finish(task, worker_id, 'unknown', arrival, item['attempts'], item['wait'])
                        del active[task_id]
                item['next_poll'] = time.monotonic() + .05 * (1 + item['errors'])
            for task in list(pending):
                arrival = start + task.arrival_ms / 1000
                now = time.monotonic()
                if now < arrival or now < next_attempt.get(task.task_id, 0):
                    continue
                if now - arrival > self.task_timeout or attempts.get(task.task_id, 0) >= self.retries:
                    self.finish(task, '', 'failed', arrival, attempts.get(task.task_id, 0), (now - arrival) * 1000)
                    pending.remove(task)
                    continue
                if len(active) >= concurrency:
                    continue
                eligible = [w for w in self.available(statuses, active)
                            if w.active_tasks < w.max_concurrency and task.cpu_demand <= w.cpu_available
                            and task.memory_demand <= w.memory_available]
                if not eligible:
                    continue
                chosen, _ = self.scheduler.choose_worker(task, eligible)
                worker_id = chosen.worker_id
                attempts[task.task_id] = attempts.get(task.task_id, 0) + 1
                # A preflight failure is safe to reassign because no submit was sent.
                try:
                    health = self._rpc(worker_id, {'type': 'ping'})
                    if health.get('state') != 'healthy' or health.get('worker_id') != worker_id:
                        raise ValueError('Worker failed preflight')
                except (OSError, ValueError):
                    statuses.pop(worker_id, None)
                    continue
                item = dict(task=task, worker=worker_id, attempts=attempts[task.task_id],
                            errors=0, uncertain=True, next_poll=now + .02, wait=(now - arrival) * 1000)
                active[task.task_id] = item
                pending.remove(task)
                try:
                    response = self._rpc(worker_id, {'type': 'submit', 'run_id': run_id, 'task': task.to_dict()})
                    state = response.get('state')
                    if state == 'running':
                        item['uncertain'] = False
                    elif state in ('done', 'failed', 'unknown'):
                        self.finish(task, worker_id, state, arrival, item['attempts'], item['wait'])
                        del active[task.task_id]
                    elif state in ('busy', 'rejected'):
                        del active[task.task_id]
                        pending.append(task)
                        next_attempt[task.task_id] = now + .1
                        statuses.pop(worker_id, None)
                except (OSError, ValueError, TypeError):
                    statuses.pop(worker_id, None)
            now = time.monotonic()
            if now >= next_snapshot:
                self.snapshot(run_id, sum(start + t.arrival_ms / 1000 <= now for t in pending), active, statuses, start)
                next_snapshot = now + .1
            time.sleep(.01)
        self.snapshot(run_id, 0, {}, self.get_worker_statuses(), start)
        prefix = f'{self.scheduler.name}_{workload}_{seed}_{run_id}'
        self.metrics.export_task_csv(self.results_dir / f'tasks_{prefix}.csv')
        (self.results_dir / f'telemetry_{prefix}.json').write_text(json.dumps(self.telemetry), encoding='utf-8')
        summary = self.metrics.summary(self.scheduler.name, workload, seed, self.messages)
        write_csv(self.results_dir / 'summary.csv', [summary], append=True)
        print(json.dumps(summary, indent=2), flush=True)
        return summary


# Parse experiment settings and shared security options.
def parse_args():
    parser = argparse.ArgumentParser(description='DRM coordinator')
    parser.add_argument('--scheduler', choices=SCHEDULERS, default='marketplace')
    parser.add_argument('--workload', choices=['normal', 'high', 'burst'], default='normal')
    parser.add_argument('--num-tasks', type=int, default=15)
    parser.add_argument('--concurrency', type=int, default=6)
    parser.add_argument('--seed', type=int, default=42)
    parser.add_argument('--workers-file')
    parser.add_argument('--results-dir', default='results')
    parser.add_argument('--timeout', type=float, default=.5)
    parser.add_argument('--retries', type=int, default=3)
    parser.add_argument('--task-timeout', type=float, default=30)
    parser.add_argument('--alpha', type=float, default=.5)
    parser.add_argument('--beta', type=float, default=.3)
    parser.add_argument('--gamma', type=float, default=.2)
    add_client_args(parser)
    return parser.parse_args()


# Discover worker endpoints and run one measured experiment.
def main():
    args = parse_args()
    workers = load_workers(args.workers_file)
    token, context = client_settings(args, workers.values())
    coordinator = Coordinator(workers, args.scheduler, args.results_dir, token, context,
                              args.timeout, args.retries, args.task_timeout,
                              args.alpha, args.beta, args.gamma)
    coordinator.run(args.workload, args.num_tasks, args.concurrency, args.seed)


if __name__ == '__main__':
    main()
