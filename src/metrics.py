"""Calculate complete-population fairness, latency, and throughput metrics.
CSV exports retain every task outcome so failed work cannot inflate comparisons.
"""
import csv
from dataclasses import asdict, dataclass
import math
from pathlib import Path
import statistics


@dataclass
class TaskRecord:
    task_id: int
    scheduler: str
    assigned_worker: str
    duration_ms: int
    dispatch_ts: float
    complete_ts: float
    completion_latency_ms: float
    outcome: str = 'done'
    attempts: int = 1
    queue_wait_ms: float = 0


# Write dictionaries to CSV, optionally appending compatible summary rows.
def write_csv(path, rows, append=False):
    if not rows:
        return
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    existing = append and path.exists() and path.stat().st_size > 0
    if existing:
        with path.open(newline='', encoding='utf-8') as stream:
            if next(csv.reader(stream)) != list(rows[0]):
                raise ValueError('CSV schema differs; use a new results directory')
    with path.open('a' if append else 'w', newline='', encoding='utf-8') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        if not existing:
            writer.writeheader()
        writer.writerows(rows)


# Return the nearest-rank percentile, including the upper tail of small samples.
def percentile(values, fraction=.95):
    return sorted(values)[max(0, math.ceil(len(values) * fraction) - 1)] if values else 0.0


class MetricsCollector:
    # Preserve the configured population, including offline and unused workers.
    def __init__(self, worker_ids):
        self.worker_ids = list(worker_ids)
        if not self.worker_ids or len(set(self.worker_ids)) != len(self.worker_ids):
            raise ValueError('Provide distinct worker IDs')
        self.task_records = []

    # Record one terminal outcome for each generated task.
    def add_task_record(self, record):
        if record.assigned_worker and record.assigned_worker not in self.worker_ids:
            raise ValueError('Unknown worker in task record')
        self.task_records.append(record)

    # Calculate Jain fairness over successful task counts for every worker.
    def fairness_index(self):
        counts = {worker: 0 for worker in self.worker_ids}
        for record in self.task_records:
            if record.outcome == 'done':
                counts[record.assigned_worker] += 1
        values = list(counts.values())
        denominator = len(values) * sum(value**2 for value in values)
        return sum(values)**2 / denominator if denominator else 0.0

    # Return success latencies measured from scheduled arrival by one monotonic clock.
    def latencies(self):
        return [r.completion_latency_ms for r in self.task_records if r.outcome == 'done']

    # Average successful end-to-end latency, including time in the coordinator queue.
    def avg_latency_ms(self):
        values = self.latencies()
        return statistics.mean(values) if values else 0.0

    # Count successful completions over the full run, including failure wait time.
    def throughput_tasks_per_sec(self):
        if not self.task_records:
            return 0.0
        elapsed = max(r.complete_ts for r in self.task_records) - min(r.dispatch_ts for r in self.task_records)
        return len(self.latencies()) / max(elapsed, 1e-9)

    # Build a per-seed summary with failures, p95, and latency variation.
    def summary(self, scheduler, workload, seed, messages):
        values = self.latencies()
        return dict(scheduler=scheduler, workload=workload, seed=seed,
                    num_tasks=len(self.task_records), completed=len(values),
                    failed=sum(r.outcome == 'failed' for r in self.task_records),
                    unknown=sum(r.outcome == 'unknown' for r in self.task_records),
                    avg_latency_ms=self.avg_latency_ms(), p95_latency_ms=percentile(values),
                    latency_stdev_ms=statistics.stdev(values) if len(values) > 1 else 0.0,
                    throughput_tasks_per_sec=self.throughput_tasks_per_sec(),
                    fairness_index=self.fairness_index(), coordinator_messages=messages)

    # Export successful and unsuccessful task records using a consistent schema.
    def export_task_csv(self, output_path):
        write_csv(output_path, [asdict(r) for r in self.task_records])
