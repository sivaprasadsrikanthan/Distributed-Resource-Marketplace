"""Choose workers after the coordinator applies resource reservations.
Compare round robin, least loaded, legacy bids, and normalized marketplace bids.
"""
import math


class RoundRobinScheduler:
    name = 'round_robin'

    # Remember the last worker to rotate across changing eligible sets.
    def __init__(self):
        self.last = None

    # Select the next eligible worker in stable ID order.
    def choose_worker(self, task, workers):
        ordered = sorted(workers, key=lambda w: w.worker_id)
        worker = next((w for w in ordered if self.last is None or w.worker_id > self.last), ordered[0])
        self.last = worker.worker_id
        return worker, 0.0


class LeastLoadedScheduler:
    name = 'least_loaded'

    # Prefer the lowest reserved slot fraction, breaking ties by free CPU.
    def choose_worker(self, task, workers):
        worker = min(workers, key=lambda w: (w.active_tasks / w.max_concurrency, -w.cpu_available, w.worker_id))
        return worker, worker.active_tasks / worker.max_concurrency


class MarketplaceScheduler:
    name = 'marketplace'

    # Validate weights and select normalized or legacy network costs.
    def __init__(self, alpha=.5, beta=.3, gamma=.2, legacy=False):
        if any(not math.isfinite(v) or v < 0 for v in (alpha, beta, gamma)) or alpha + beta + gamma == 0:
            raise ValueError('Weights must be finite, nonnegative, and not all zero')
        total = alpha + beta + gamma
        self.alpha, self.beta, self.gamma = alpha / total, beta / total, gamma / total
        self.legacy = legacy
        self.name = 'marketplace_legacy' if legacy else 'marketplace'

    # Calculate dimensionless remaining-resource costs and worker-specific network cost.
    def bid(self, task, worker):
        if self.legacy:
            network = task.network_cost + worker.network_cost
            load = .1 * worker.active_tasks
        else:
            raw_network = task.network_cost * worker.network_cost
            network = raw_network / (1 + raw_network)
            load = .1 * worker.active_tasks / worker.max_concurrency
        cpu = task.cpu_demand / max(worker.cpu_available, .001)
        memory = task.memory_demand / max(worker.memory_available, .001)
        return self.alpha * cpu + self.beta * memory + self.gamma * network + load

    # Choose the lowest bid with deterministic tie breaking.
    def choose_worker(self, task, workers):
        worker = min(workers, key=lambda w: (self.bid(task, w), w.worker_id))
        return worker, self.bid(task, worker)


# Construct one supported policy with configurable marketplace weights.
def build_scheduler(name, alpha=.5, beta=.3, gamma=.2):
    if name == 'round_robin':
        return RoundRobinScheduler()
    if name == 'least_loaded':
        return LeastLoadedScheduler()
    if name in ('marketplace', 'marketplace_legacy'):
        return MarketplaceScheduler(alpha, beta, gamma, name.endswith('_legacy'))
    raise ValueError(f'Unknown scheduler: {name}')
