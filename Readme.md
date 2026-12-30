<!-- This guide documents the prototype, its operating limits, and safe operation.
The commands below exercise real work, paired benchmarks, tests, and live telemetry. -->
# Distributed Resource Marketplace

A standard-library Python 3.10+ prototype comparing round robin, least loaded,
legacy marketplace bidding, and normalized marketplace bidding. Workers allocate
and touch memory, then hash 1 MiB blocks for a fixed, seeded amount of CPU work.
CPU demand is a scheduling estimate; memory demand is MiB. CPU budgets do not
change physical CPU speed or impose OS CPU quotas.

## Quick start (PowerShell)

Run all commands from this directory:

```powershell
cd C:\GITHUB\drm_project\drm_project
python --version
python -m unittest discover -s tests -v
```

No pip packages are needed. `requirements.txt` documents this explicitly.
The test suite uses only loopback connections and temporary state. The TLS test
uses OpenSSL if available (also searches the Git for Windows installation),
otherwise it reports a skipped test rather than claiming TLS was verified.

Run a fresh batch with three seeds, three workloads, and four policies:

```powershell
$batch = "results/benchmark-$(Get-Date -Format yyyyMMdd-HHmmss)"
python src/run_experiments.py --num-tasks 15 --seeds 11 22 33 --results-dir $batch
python src/plot_results.py --summary "$batch/aggregate.csv" --output "$batch/plots"
```

The runner starts three local worker processes, checks readiness, and restarts
workers before each experiment. It refuses occupied ports or an existing batch's
`summary.csv`. Use `--base-port 6301` to use 6301, 6302, and 6303 instead of 5001-5003.
It prints worker startup lines and a JSON summary for every run, then
`Benchmark complete: ...aggregate.csv`. Plotting prints four `Saved plot:` lines.

Outputs:

- `summary.csv`: per-policy/workload/seed results, completion/failure/unknown counts,
  average latency, nearest-rank p95, within-run sample latency SD, throughput,
  Jain fairness, and RPC count.
- `aggregate.csv`: mean and sample SD of each metric across seeds. Its p95 mean
  is the average of per-run p95 values, **not** a pooled percentile or confidence interval.
- `comparison.csv`: paired normalized-minus-legacy deltas for matching seeds.
  Lower latency and higher throughput/fairness are favorable; improvements are not guaranteed.
- `tasks_*.csv`: every terminal task outcome, allocation/submission attempts, queue wait, and
  timestamps. Times are coordinator-local monotonic values, not wall-clock dates.
- `telemetry_*.json`: sampled run history; `live.json`: latest snapshot for the dashboard.
- `metadata.json`: interpreter, platform, benchmark options, and workload description.
- `plots/*.svg`: aggregate mean charts with sample-SD bars.

## Manual workers and dashboard

Open three PowerShell terminals in the project root, one command per terminal:

```powershell
python src/worker.py --worker-id W1 --port 5001 --cpu 120 --memory 140 --network-cost 1.5 --max-concurrency 2 --seed 11
python src/worker.py --worker-id W2 --port 5002 --cpu 95 --memory 110 --network-cost 1 --max-concurrency 2 --seed 12
python src/worker.py --worker-id W3 --port 5003 --cpu 80 --memory 90 --network-cost 2.2 --max-concurrency 2 --seed 13
```

Each worker prints `[Worker W1] Listening on 127.0.0.1:5001` (with its own ID/port).
Workers persist identities and results in `.state/W1.sqlite3`, etc. Keep those
files for safe retries after restarts. Do not share one worker database across
running processes. Task identity is `(run_id, task_id)`; each coordinator run
creates a fresh random run ID to avoid accidental identity reuse.

In a fourth terminal:

```powershell
python src/dashboard.py --results-dir results/manual --port 8080
```

Open http://127.0.0.1:8080. In a fifth terminal:

```powershell
python src/coordinator.py --workers-file workers.example.json --scheduler marketplace --workload burst --num-tasks 30 --concurrency 6 --seed 11 --alpha 0.5 --beta 0.3 --gamma 0.2 --timeout 0.5 --retries 3 --task-timeout 30 --results-dir results/manual
```

The dashboard initially reports no telemetry (HTTP 503 from `/api/metrics`), then
shows resource reservations, worker health, central queue length, throughput,
and latency. Waiting work stays in the coordinator; worker queue length is zero
because workers accept only tasks they can immediately execute. Resource graphs
show reserved estimates, **not** OS utilization. Browser history begins when the
page opens; archived telemetry remains available in the result files.
To watch a benchmark instead, pass its batch directory to `--results-dir`.
Stop long-running workers and the dashboard with Ctrl+C in their terminals.

## Scheduling and failure behavior

The coordinator retains arrived tasks in a central queue and reserves each
worker's CPU, memory, and execution slot **before** submission. It combines local
reservations with remote status without double counting. It refreshes health
roughly every 200 ms; RPC latency can extend that interval. All policies use the
same capacity checks and workload inputs.

Fairness is Jain's index over **successful completion counts for every configured
worker**, including offline workers and workers assigned zero tasks. Six successes
on one of three workers give 1/3, not 1. Empty success sets give 0. Latency includes
arrival queueing, RPC, work, and completion polling. Throughput counts successful
completions over the full run, including failure wait time.

Retries are bounded by consecutive RPC failures (`--retries`) and elapsed time
from scheduled arrival (`--task-timeout`). The deadline is checked between bounded
RPCs; it is not a hard real-time cutoff. Healthy workers can receive queued tasks
when another worker is unavailable. A worker failing preflight or explicitly
refusing the original submission allows safe reassignment.

A lost submission reply is retried **only on the same worker**, using the same task
ID. SQLite atomically records the ID before execution and caches completed results.
IDs reused with different task payloads are rejected. After a restart, interrupted
jobs are marked `unknown` and never executed again under that identity.

**Remaining reliability limit:** if an accepted worker disappears or its outcome
cannot be confirmed, the task is recorded as `unknown`, not executed on another
worker. This deliberately trades automatic recovery for avoiding duplicate work
under network partitions. Cross-machine exactly-once execution needs a shared
transactional task/result store or application-specific idempotency/fencing.
Coordinator restart recovery and task cancellation are not implemented. A task
marked unknown at its deadline can still finish on the worker. Do not treat an
unknown task as canceled or safely retry it with a new run ID.

## Workloads and marketplace comparison

Seeds control task sizes, iteration counts, arrival times, and worker data values.
Normal traffic arrives every 80 ms; high traffic every 10 ms; burst traffic starts
at 80 ms then changes to 2 ms arrivals after the first third. Hash work is fixed
rather than a duration-based sleep. Memory pages are allocated and touched.
Runtime timings and worker choices still vary with OS scheduling and background
load, so seeds do not guarantee identical measurements.

The marketplace uses CPU/remaining CPU and memory/remaining memory ratios,
normalized weights (`--alpha`, `--beta`, `--gamma`), a slot-load penalty, and a
bounded worker-dependent network term `task_cost * worker_cost / (1 + product)`.
`marketplace_legacy` keeps the original additive network term and absolute load
penalty for controlled comparison. Both policies use the new accurate reservations,
so this is an ablation of bidding formulas, not a replay of the old implementation.
Network cost remains a model: there is no traffic shaping, payload transfer workload,
or heterogeneous CPU-speed emulation. Claims of improvement require larger runs
on representative machines; small local examples are smoke tests.

## Authenticated TLS deployment

Discovery uses `workers.example.json`, whose `_summary` describes the file and
whose `workers` entries require unique `worker_id`, `host`, and `port`. Change
hosts to actual worker DNS names/IPs and keep each ID consistent with its worker.
Raw arrays of worker entries are also accepted.

Remote worker binds require a token and certificate/key. Remote clients require
a token and trusted CA. Hostname verification stays enabled; certificates must
contain the target DNS name/IP in the SAN extension. Obtain certificates from
your CA; keep private keys outside the repository. This prototype uses one shared
bearer token, not per-client identities or certificate authentication.

After setting the **same secret token of at least 16 characters** in `DRM_TOKEN`
on each participating machine, the deployment command patterns are:

```powershell
# Worker machine: substitute its real ID, bind address, and certificate paths.
python src/worker.py --host 0.0.0.0 --port 5001 --worker-id W1 --seed 11 --max-concurrency 2 --cert C:\secure\worker-cert.pem --key C:\secure\worker-key.pem
# Coordinator machine: substitute a real discovery file and trusted CA path.
python src/coordinator.py --workers-file workers.remote.json --ca C:\secure\ca.pem --workload burst --num-tasks 30 --seed 11 --results-dir results/remote
```

The above certificate/discovery paths are **placeholders, not files supplied by
this repository**. Configure the environment variable through your secret manager
or an interactive environment setting rather than putting secrets in source.
Loopback operation does not require authentication/TLS by default. Workers bound
to loopback can still be configured with a token and TLS for local verification.
Requests have finite frame size, connection/read deadlines, bounded connection
threads, strict operation/task validation, constant-time token comparison, and
bounded execution capacity. The dashboard always binds to loopback and exposes
only `/` and `/api/metrics`; it is not an authenticated remote monitoring service.
Firewall/routing, certificate provisioning/rotation, rate limits per client, and
production operational hardening remain deployment responsibilities. Actual
multi-machine deployment has not been verified in this session.

## Code map

- `src/models.py`, `src/common.py`: validated records, bounded transport, TLS settings.
- `src/worker.py`: authenticated bounded execution and persistent deduplication.
- `src/coordinator.py`, `src/schedulers.py`: health, reservations, retries, policies.
- `src/workloads.py`, `src/metrics.py`: timed generation and honest measurement.
- `src/run_experiments.py`, `src/plot_results.py`: paired experiments and SVG figures.
- `src/dashboard.py`: localhost telemetry display.
- `tests/test_system.py`: scheduling, metrics, overload, real execution, retries,
  persistence, validation, TLS, and HTTP endpoint tests.

Source files have opening summaries; function/method comments explain behavior.
The JSON discovery file carries its summary as data so it stays valid JSON.
Generated results, worker ledgers, credentials, and Python caches are ignored.

## Verification performed in this session

Python 3.12.10 ran `python -m unittest discover -s tests -v`: **29 tests, OK**,
including temporary-certificate TLS verification, actual process termination,
and HTTP endpoint tests. The log is local at `results/verified-tests.log`.

The command below completed 36 runs and 216 successful tasks with zero failed
or unknown tasks:

```powershell
python src/run_experiments.py --num-tasks 6 --seeds 11 22 33 --base-port 6301 --results-dir results/verified-benchmark
python src/plot_results.py --summary results/verified-benchmark/aggregate.csv --output results/verified-benchmark/plots
```

These result paths already exist locally; use a fresh output directory to rerun.
All four SVGs were generated and parsed as XML. A separate four-task CLI smoke
run verified worker startup, coordinator argument wiring, JSON discovery, and the
dashboard `/api/metrics` response. Dashboard JavaScript syntax was checked with
Node.js; visual rendering in a browser was not inspected.

Normalized-minus-legacy paired means in this small benchmark were:

| Workload | Mean latency change (ms) | Throughput change (tasks/s) |
| --- | ---: | ---: |
| normal | -21.44 | +0.098 |
| high | +16.56 | -0.245 |
| burst | +16.06 | +0.340 |

This is mixed evidence, not a general performance improvement claim. Full
paired sample variation and p95 changes are in `comparison.csv`. Authenticated TLS
was verified on loopback; operation across separate machines remains untested.
