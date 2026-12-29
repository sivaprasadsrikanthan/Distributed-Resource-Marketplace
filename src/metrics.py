from __future__ import annotations

import csv
import os
from dataclasses import dataclass
from typing import List, Dict


@dataclass
class TaskRecord:
    task_id: int
    scheduler: str
    assigned_worker: str
    duration_ms: int
    dispatch_ts: float
    complete_ts: float
    completion_latency_ms: float


@dataclass
class SummaryRecord:
    scheduler: str
    workload: str
    num_tasks: int
    avg_latency_ms: float
    throughput_tasks_per_sec: float
    fairness_index: float
    coordinator_messages: int


class MetricsCollector:
    def __init__(self) -> None:
        self.task_records: List[TaskRecord] = []

    def add_task_record(self, record: TaskRecord) -> None:
        self.task_records.append(record)

    def fairness_index(self) -> float:
        counts: Dict[str, int] = {}
        for r in self.task_records:
            counts[r.assigned_worker] = counts.get(r.assigned_worker, 0) + 1
        if not counts:
            return 0.0
        values = list(counts.values())
        numerator = sum(values) ** 2
        denominator = len(values) * sum(v * v for v in values)
        return numerator / denominator if denominator else 0.0

    def avg_latency_ms(self) -> float:
        if not self.task_records:
            return 0.0
        return sum(r.completion_latency_ms for r in self.task_records) / len(self.task_records)

    def throughput_tasks_per_sec(self) -> float:
        if not self.task_records:
            return 0.0
        start = min(r.dispatch_ts for r in self.task_records)
        end = max(r.complete_ts for r in self.task_records)
        elapsed = max(end - start, 1e-9)
        return len(self.task_records) / elapsed

    def export_task_csv(self, output_path: str) -> None:
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        with open(output_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow([
                'task_id', 'scheduler', 'assigned_worker', 'duration_ms',
                'dispatch_ts', 'complete_ts', 'completion_latency_ms'
            ])
            for r in self.task_records:
                writer.writerow([
                    r.task_id, r.scheduler, r.assigned_worker, r.duration_ms,
                    r.dispatch_ts, r.complete_ts, r.completion_latency_ms
                ])

    def export_summary_csv(self, output_path: str, summary: SummaryRecord) -> None:
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        file_exists = os.path.exists(output_path)
        with open(output_path, 'a', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            if not file_exists:
                writer.writerow([
                    'scheduler', 'workload', 'num_tasks', 'avg_latency_ms',
                    'throughput_tasks_per_sec', 'fairness_index', 'coordinator_messages'
                ])
            writer.writerow([
                summary.scheduler, summary.workload, summary.num_tasks,
                round(summary.avg_latency_ms, 3), round(summary.throughput_tasks_per_sec, 3),
                round(summary.fairness_index, 4), summary.coordinator_messages
            ])
