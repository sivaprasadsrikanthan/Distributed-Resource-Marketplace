"""Generate repeatable CPU/memory tasks with explicit arrival times.
Burst traffic switches from spaced arrivals to a tightly packed demand spike.
"""
import random
from models import Task


class WorkloadFactory:
    # Build deterministic tasks with comparable work across schedulers.
    @staticmethod
    def make(workload_name, num_tasks, seed=42):
        if workload_name not in ('normal', 'high', 'burst') or not 1 <= num_tasks <= 10000:
            raise ValueError('Invalid workload or task count')
        rng = random.Random(seed)
        tasks = []
        for index in range(num_tasks):
            high = workload_name == 'high'
            arrival = index * (10 if high else 80)
            if workload_name == 'burst':
                split = max(1, num_tasks // 3)
                arrival = index * 80 if index < split else split * 80 + (index - split) * 2
            tasks.append(Task(index + 1, rng.randint(25, 50) if high else rng.randint(10, 35),
                              rng.randint(16, 48) if high else rng.randint(4, 24),
                              rng.uniform(1, 8), arrival_ms=arrival,
                              iterations=rng.randint(400, 800) if high else rng.randint(100, 300),
                              seed=rng.randrange(2**32)))
        return tasks
