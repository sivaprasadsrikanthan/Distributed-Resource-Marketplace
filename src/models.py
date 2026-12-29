from __future__ import annotations

from dataclasses import dataclass, asdict
from typing import Dict, Any


@dataclass
class Task:
    task_id: int
    cpu_demand: float
    memory_demand: float
    network_cost: float
    duration_ms: int

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)

    @staticmethod
    def from_dict(data: Dict[str, Any]) -> 'Task':
        return Task(**data)


@dataclass
class WorkerStatus:
    worker_id: str
    cpu_available: float
    memory_available: float
    network_cost: float
    active_tasks: int
    completed_tasks: int

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)
