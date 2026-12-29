# Distributed Resource Marketplace for Adaptive Task Allocation

This project is a working prototype of a **Distributed Resource Marketplace (DRM)** for a distributed systems / Advanced OS project. It compares three scheduling strategies:

- Round Robin
- Least Loaded
- Marketplace (auction-based)

The prototype uses separate worker processes communicating with a coordinator over TCP sockets on localhost.

## Project Structure

- `src/worker.py` — worker node server
- `src/coordinator.py` — coordinator that polls workers, schedules tasks, and records metrics
- `src/run_experiments.py` — convenience runner for all schedulers and workloads
- `src/plot_results.py` — generates plots from `results/summary.csv`
- `results/` — experiment outputs written here

## What the System Simulates

- Heterogeneous worker nodes with different CPU, memory, and network characteristics
- Three workload types:
  - `normal`
  - `high`
  - `burst`
- Three scheduling strategies:
  - `round_robin`
  - `least_loaded`
  - `marketplace`

The marketplace scheduler computes bids from each worker's current state and assigns tasks to the worker with the lowest bid.

## Bid Function

The implementation uses a practical version of the marketplace bid:

```text
bid = alpha * (task_cpu / cpu_available)
    + beta  * (task_memory / memory_available)
    + gamma * (task_network_cost + worker_network_cost)
    + 0.1 * active_tasks