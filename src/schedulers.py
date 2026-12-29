from __future__ import annotations

from abc import ABC, abstractmethod
from typing import List, Tuple

from models import Task, WorkerStatus


class BaseScheduler(ABC):
    name: str

    @abstractmethod
    def choose_worker(self, task: Task, workers: List[WorkerStatus]) -> Tuple[WorkerStatus, float]:
        raise NotImplementedError


class RoundRobinScheduler(BaseScheduler):
    name = 'round_robin'

    def __init__(self) -> None:
        self._index = 0

    def choose_worker(self, task: Task, workers: List[WorkerStatus]) -> Tuple[WorkerStatus, float]:
        worker = workers[self._index % len(workers)]
        self._index += 1
        return worker, 0.0


class LeastLoadedScheduler(BaseScheduler):
    name = 'least_loaded'

    def choose_worker(self, task: Task, workers: List[WorkerStatus]) -> Tuple[WorkerStatus, float]:
        worker = min(workers, key=lambda w: (w.active_tasks, -w.cpu_available, -w.memory_available))
        return worker, float(worker.active_tasks)


class MarketplaceScheduler(BaseScheduler):
    name = 'marketplace'

    def __init__(self, alpha: float = 0.5, beta: float = 0.3, gamma: float = 0.2) -> None:
        self.alpha = alpha
        self.beta = beta
        self.gamma = gamma

    def bid(self, task: Task, worker: WorkerStatus) -> float:
        cpu_term = self.alpha * (task.cpu_demand / max(worker.cpu_available, 1.0))
        mem_term = self.beta * (task.memory_demand / max(worker.memory_available, 1.0))
        net_term = self.gamma * (task.network_cost + worker.network_cost)
        load_penalty = 0.1 * worker.active_tasks
        return cpu_term + mem_term + net_term + load_penalty

    def choose_worker(self, task: Task, workers: List[WorkerStatus]) -> Tuple[WorkerStatus, float]:
        bids = [(w, self.bid(task, w)) for w in workers]
        worker, score = min(bids, key=lambda item: item[1])
        return worker, score


def build_scheduler(name: str) -> BaseScheduler:
    name = name.strip().lower()
    if name == 'round_robin':
        return RoundRobinScheduler()
    if name == 'least_loaded':
        return LeastLoadedScheduler()
    if name == 'marketplace':
        return MarketplaceScheduler()
    raise ValueError(f'Unknown scheduler: {name}')
