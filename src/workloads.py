from __future__ import annotations

import random
from typing import List

from models import Task


class WorkloadFactory:
    @staticmethod
    def make(workload_name: str, num_tasks: int, seed: int = 42) -> List[Task]:
        rng = random.Random(seed)
        tasks: List[Task] = []
        workload_name = workload_name.lower()
        for task_id in range(1, num_tasks + 1):
            if workload_name == 'normal':
                task = Task(
                    task_id=task_id,
                    cpu_demand=rng.uniform(10, 35),
                    memory_demand=rng.uniform(10, 40),
                    network_cost=rng.uniform(1, 4),
                    duration_ms=rng.randint(300, 900),
                )
            elif workload_name == 'high':
                task = Task(
                    task_id=task_id,
                    cpu_demand=rng.uniform(25, 60),
                    memory_demand=rng.uniform(20, 70),
                    network_cost=rng.uniform(2, 6),
                    duration_ms=rng.randint(700, 1600),
                )
            elif workload_name == 'burst':
                if task_id % 5 == 0:
                    task = Task(
                        task_id=task_id,
                        cpu_demand=rng.uniform(40, 75),
                        memory_demand=rng.uniform(30, 80),
                        network_cost=rng.uniform(3, 8),
                        duration_ms=rng.randint(1200, 2000),
                    )
                else:
                    task = Task(
                        task_id=task_id,
                        cpu_demand=rng.uniform(5, 25),
                        memory_demand=rng.uniform(5, 30),
                        network_cost=rng.uniform(1, 3),
                        duration_ms=rng.randint(250, 700),
                    )
            else:
                raise ValueError(f'Unknown workload: {workload_name}')
            tasks.append(task)
        return tasks
