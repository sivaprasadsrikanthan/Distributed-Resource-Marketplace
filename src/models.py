"""Define validated task and worker data shared by scheduling and transport.
Tasks describe bounded real work; worker snapshots describe remaining capacity.
"""
from dataclasses import asdict, dataclass
import math


@dataclass(frozen=True)
class Task:
    task_id: int
    cpu_demand: float
    memory_demand: float
    network_cost: float
    duration_ms: int = 0
    arrival_ms: int = 0
    iterations: int = 200
    seed: int = 42

    # Serialize a task without changing its identity or resource estimates.
    def to_dict(self):
        return asdict(self)

    # Reject unknown fields, nonfinite values, and excessive requests.
    @staticmethod
    def from_dict(data):
        task = Task(**data)
        for name, low, high in [('task_id', 1, 1000000), ('cpu_demand', 1, 1000),
                                ('memory_demand', 1, 256), ('network_cost', 0, 1000),
                                ('duration_ms', 0, 60000), ('arrival_ms', 0, 3600000),
                                ('iterations', 1, 10000), ('seed', 0, 2**32 - 1)]:
            value = getattr(task, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or not low <= value <= high:
                raise ValueError(f'Invalid {name}')
        for name in ('task_id', 'iterations', 'seed', 'arrival_ms', 'duration_ms'):
            if type(getattr(task, name)) is not int:
                raise ValueError(f'{name} must be an integer')
        return task


@dataclass
class WorkerStatus:
    worker_id: str
    cpu_available: float
    memory_available: float
    network_cost: float
    active_tasks: int
    completed_tasks: int
    max_concurrency: int = 2
    cpu_capacity: float = 100
    memory_capacity: float = 100

    # Convert a status snapshot into JSON-compatible fields.
    def to_dict(self):
        return asdict(self)
