"""Test scheduling, measurement, real execution, overload, and failure recovery.
Loopback servers exercise transport and retry safety without external services.
"""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'src'))
from common import MAX_MESSAGE, client_settings, recv_json, rpc
from coordinator import Coordinator, load_workers
from dashboard import Handler
from http.server import ThreadingHTTPServer
from metrics import MetricsCollector, TaskRecord, percentile
from models import Task, WorkerStatus
from run_experiments import aggregate, compare
from schedulers import MarketplaceScheduler, build_scheduler
from worker import RPCServer, WorkerServer
from workloads import WorkloadFactory
import argparse
import urllib.error
import urllib.request


# Run a real loopback worker and guarantee server and execution cleanup.
@contextmanager
def running_worker(worker_id='W1', token='', tls=None, **kwargs):
    worker = WorkerServer(worker_id, token=token, **kwargs)
    server = RPCServer(('127.0.0.1', 0), worker, tls)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield worker, server.server_address
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
        worker.close()


# Wait for a real asynchronous job to reach a terminal state within a deadline.
def wait_result(endpoint, run_id='test', task_id=1, **kwargs):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        result = rpc(endpoint, {'type': 'result', 'run_id': run_id, 'task_id': task_id}, **kwargs)
        if result['state'] != 'running':
            return result
        time.sleep(.01)
    raise AssertionError('Job did not finish')


# Construct a consistent worker snapshot for scheduler and reservation tests.
def status(worker_id='W1', active=0, network=1):
    return WorkerStatus(worker_id, 100, 100, network, active, 0, 2, 100, 100)


class MetricsTests(unittest.TestCase):
    # An unused worker must remain in the fairness denominator.
    def test_zero_assignment_workers(self):
        metrics = MetricsCollector(['W1', 'W2', 'W3'])
        metrics.add_task_record(TaskRecord(1, 'test', 'W1', 0, 0, 1, 1000))
        self.assertAlmostEqual(metrics.fairness_index(), 1 / 3)

    # Balanced successful assignments should have perfect fairness.
    def test_balanced_and_failed(self):
        metrics = MetricsCollector(['W1', 'W2'])
        for index, worker in enumerate(['W1', 'W2']):
            metrics.add_task_record(TaskRecord(index, 'test', worker, 0, 0, 1, 1000))
        metrics.add_task_record(TaskRecord(3, 'test', 'W1', 0, 0, 2, 2000, 'unknown'))
        self.assertEqual(metrics.fairness_index(), 1)
        self.assertEqual(metrics.throughput_tasks_per_sec(), 1)
        self.assertEqual(metrics.summary('test', 'normal', 1, 0)['unknown'], 1)

    # Empty results and nearest-rank p95 must handle small samples correctly.
    def test_empty_and_percentile(self):
        self.assertEqual(MetricsCollector(['W1']).fairness_index(), 0)
        self.assertEqual(percentile(list(range(1, 101))), 95)
        self.assertEqual(percentile([1, 100]), 100)


class SchedulingTests(unittest.TestCase):
    # Round robin must rotate even when only a changing subset is eligible.
    def test_round_robin(self):
        scheduler = build_scheduler('round_robin')
        task = Task(1, 10, 4, 1)
        self.assertEqual([scheduler.choose_worker(task, [status('W1'), status('W2')])[0].worker_id for _ in range(4)], ['W1', 'W2', 'W1', 'W2'])

    # Least loaded must prefer an available execution slot.
    def test_least_loaded(self):
        chosen, _ = build_scheduler('least_loaded').choose_worker(Task(1, 10, 4, 1), [status('W1', 2), status('W2')])
        self.assertEqual(chosen.worker_id, 'W2')

    # Worker-specific network costs and configurable weights must affect bids.
    def test_network_costs_and_weights(self):
        scheduler = MarketplaceScheduler(0, 0, 1)
        task = Task(1, 10, 4, 5)
        self.assertLess(scheduler.bid(task, status(network=.5)), scheduler.bid(task, status(network=5)))
        self.assertLess(scheduler.bid(task, status(network=5)), 1)
        self.assertNotEqual(scheduler.bid(task, status()), MarketplaceScheduler(0, 0, 1, legacy=True).bid(task, status()))
        with self.assertRaises(ValueError):
            MarketplaceScheduler(-1, 0, 1)
        with self.assertRaises(ValueError):
            MarketplaceScheduler(float('nan'), 1, 1)

    # Pending local assignments must consume CPU, memory, and execution slots.
    def test_reservations(self):
        coordinator = Coordinator({'W1': ('127.0.0.1', 1)})
        active = {1: {'worker': 'W1', 'task': Task(1, 60, 30, 1)}}
        available = coordinator.available({'W1': status()}, active)[0]
        self.assertEqual((available.cpu_available, available.memory_available, available.active_tasks), (40, 70, 1))
        fresh = status(active=1)
        fresh.cpu_available = 40
        self.assertEqual(coordinator.available({'W1': fresh}, active)[0].cpu_available, 40)


class WorkloadTests(unittest.TestCase):
    # Repeated seeds must produce byte-for-byte equivalent task descriptions.
    def test_seed_reproducibility(self):
        self.assertEqual(WorkloadFactory.make('high', 5, 11), WorkloadFactory.make('high', 5, 11))
        self.assertNotEqual(WorkloadFactory.make('high', 5, 11), WorkloadFactory.make('high', 5, 22))

    # A burst must change arrival intensity rather than merely task duration.
    def test_burst_arrivals(self):
        tasks = WorkloadFactory.make('burst', 12, 1)
        gaps = [b.arrival_ms - a.arrival_ms for a, b in zip(tasks, tasks[1:])]
        self.assertEqual(gaps[0], 80)
        self.assertEqual(gaps[-1], 2)
        self.assertEqual(sorted(t.arrival_ms for t in tasks), [t.arrival_ms for t in tasks])

    # Invalid or excessive task fields must be rejected before allocation.
    def test_validation(self):
        for field, value in [('memory_demand', 1000000), ('cpu_demand', float('nan')), ('iterations', 1.5), ('task_id', True)]:
            data = Task(1, 10, 4, 1).to_dict()
            data[field] = value
            with self.assertRaises(ValueError):
                Task.from_dict(data)


class WorkerTests(unittest.TestCase):
    # Real CPU/memory work must complete and duplicate submissions return cached results.
    def test_execution_and_deduplication(self):
        with running_worker(seed=7) as (worker, endpoint):
            task = Task(1, 10, 4, 1, iterations=10, seed=9).to_dict()
            rpc(endpoint, {'type': 'submit', 'run_id': 'test', 'task': task})
            first = wait_result(endpoint)
            second = rpc(endpoint, {'type': 'submit', 'run_id': 'test', 'task': task})
            self.assertEqual(first, second)
            self.assertEqual(len(first['result']['checksum']), 64)
            self.assertEqual(worker.current_status()['completed_tasks'], 1)
            task['iterations'] = 11
            self.assertEqual(rpc(endpoint, {'type': 'submit', 'run_id': 'test', 'task': task})['state'], 'rejected')

    # Capacity checks must reject overload without silently queueing work.
    def test_concurrency_and_resource_limits(self):
        worker = WorkerServer('W1', max_concurrency=1)
        try:
            with patch.object(worker.pool, 'submit'):
                self.assertEqual(worker.submit('test', Task(1, 60, 60, 1).to_dict())['state'], 'running')
                self.assertEqual(worker.submit('test', Task(2, 10, 4, 1).to_dict())['state'], 'busy')
                self.assertEqual(worker.current_status()['active_tasks'], 1)
                self.assertEqual(worker.submit('test', Task(3, 101, 4, 1).to_dict())['state'], 'rejected')
        finally:
            worker.close()

    # Resource reservations must also constrain workers with unused execution slots.
    def test_memory_budget(self):
        worker = WorkerServer('W1', max_concurrency=4, memory=10)
        try:
            with patch.object(worker.pool, 'submit'):
                worker.submit('test', Task(1, 10, 8, 1).to_dict())
                self.assertEqual(worker.submit('test', Task(2, 10, 4, 1).to_dict())['state'], 'busy')
        finally:
            worker.close()

    # Durable completed IDs must survive restarts; interrupted IDs must not execute again.
    def test_restart_ledger(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / 'worker.sqlite3')
            with running_worker(state_path=path) as (_, endpoint):
                rpc(endpoint, {'type': 'submit', 'run_id': 'test', 'task': Task(1, 10, 4, 1, iterations=1).to_dict()})
                wait_result(endpoint)
            worker = WorkerServer('W1', state_path=path)
            with patch.object(worker.pool, 'submit'):
                worker.submit('test', Task(2, 10, 4, 1).to_dict())
            worker.close()
            worker = WorkerServer('W1', state_path=path)
            try:
                self.assertEqual(worker.submit('test', Task(1, 10, 4, 1, iterations=1).to_dict())['state'], 'done')
                self.assertEqual(worker.submit('test', Task(2, 10, 4, 1).to_dict())['state'], 'unknown')
                self.assertEqual(worker.current_status()['active_tasks'], 0)
            finally:
                worker.close()

    # Unauthenticated and malformed requests must not execute work.
    def test_authentication_and_validation(self):
        token = 'a-test-token-with-32-characters'
        with running_worker(token=token) as (worker, endpoint):
            self.assertEqual(rpc(endpoint, {'type': 'ping'})['error'], 'Unauthorized')
            self.assertEqual(rpc(endpoint, {'type': 'submit', 'run_id': '../bad', 'task': {}}, token)['state'], 'rejected')
            self.assertEqual(rpc(endpoint, {'type': 'submit', 'run_id': 'ok', 'task': {'oops': 1}}, token)['state'], 'rejected')
            self.assertEqual(rpc(endpoint, {'type': 'ping'}, token)['state'], 'healthy')
            self.assertEqual(worker.current_status()['completed_tasks'], 0)

    # Oversized frames must fail before JSON parsing or execution.
    def test_message_size(self):
        sender, receiver = socket.socketpair()
        with sender, receiver:
            thread = threading.Thread(target=sender.sendall, args=(b'x' * (MAX_MESSAGE + 1),))
            thread.start()
            with self.assertRaises(ValueError):
                recv_json(receiver)
            thread.join()


class RecoveryTests(unittest.TestCase):
    # Offline workers must not block successful work or disappear from fairness.
    def test_offline_worker_and_queue(self):
        with running_worker(max_concurrency=1) as (_, endpoint), tempfile.TemporaryDirectory() as output:
            with socket.socket() as unused:
                unused.bind(('127.0.0.1', 0))
                dead = unused.getsockname()
            coordinator = Coordinator({'W1': endpoint, 'W2': dead}, results_dir=output, timeout=.05)
            with patch('coordinator.WorkloadFactory.make', return_value=[Task(i, 10, 4, 1, iterations=20) for i in range(1, 7)]):
                summary = coordinator.run('burst', 6, 6, 11)
            self.assertEqual(summary['completed'], 6)
            self.assertEqual(summary['fairness_index'], .5)
            self.assertTrue(any(point['queue_length'] > 0 for point in coordinator.telemetry))
            self.assertTrue(all(w['active_tasks'] <= 1 for point in coordinator.telemetry for w in point['workers']))

    # Failure after discovery but before submission must safely reassign to another worker.
    def test_preflight_reassignment(self):
        with running_worker('W2') as (_, endpoint), tempfile.TemporaryDirectory() as output:
            coordinator = Coordinator({'W1': ('127.0.0.1', 1), 'W2': endpoint}, 'round_robin', output, timeout=.05)
            original = coordinator._rpc
            attempts = []
            # Simulate a worker disappearing only after its health snapshot was returned.
            def fail_preflight(worker_id, payload):
                if worker_id == 'W1':
                    attempts.append(payload['type'])
                    if payload['type'] == 'status_request':
                        return {'state': 'healthy', **status().to_dict()}
                    raise ConnectionError('Worker disappeared')
                return original(worker_id, payload)
            with patch.object(coordinator, '_rpc', side_effect=fail_preflight):
                summary = coordinator.run('normal', 1, 1, 11)
            self.assertEqual(summary['completed'], 1)
            self.assertNotIn('submit', attempts)
            self.assertEqual(coordinator.metrics.task_records[0].assigned_worker, 'W2')

    # Lost acceptance responses must retry the original task ID without a second execution.
    def test_lost_submit_reply(self):
        with running_worker() as (worker, endpoint), tempfile.TemporaryDirectory() as output:
            coordinator = Coordinator({'W1': endpoint}, results_dir=output)
            original, submissions = coordinator._rpc, []
            # Lose only the first response after the real worker accepted the task.
            def lose_reply(worker_id, payload):
                response = original(worker_id, payload)
                if payload['type'] == 'submit':
                    submissions.append(payload['task']['task_id'])
                    if len(submissions) == 1:
                        raise TimeoutError('Acceptance reply lost')
                return response
            with patch.object(coordinator, '_rpc', side_effect=lose_reply):
                summary = coordinator.run('normal', 1, 1, 11)
            self.assertEqual(summary['completed'], 1)
            self.assertEqual(submissions, [1, 1])
            self.assertEqual(worker.current_status()['completed_tasks'], 1)

    # Ambiguous worker loss must terminate with an unknown outcome, never run elsewhere.
    def test_ambiguous_loss_is_bounded(self):
        with running_worker() as (_, endpoint), tempfile.TemporaryDirectory() as output:
            coordinator = Coordinator({'W1': endpoint}, results_dir=output, retries=2, task_timeout=1)
            original, submissions = coordinator._rpc, []
            # Simulate a permanently lost connection after a potentially accepted submit.
            def lose_worker(worker_id, payload):
                if payload['type'] in ('submit', 'result'):
                    submissions.append(worker_id)
                    raise ConnectionError('Lost worker')
                return original(worker_id, payload)
            start = time.monotonic()
            with patch.object(coordinator, '_rpc', side_effect=lose_worker):
                summary = coordinator.run('normal', 1, 1, 11)
            self.assertEqual(summary['unknown'], 1)
            self.assertLess(time.monotonic() - start, 2)
            self.assertEqual(set(submissions), {'W1'})

    # An unavailable cluster must report finite failure instead of hanging forever.
    def test_no_healthy_workers_timeout(self):
        with tempfile.TemporaryDirectory() as output:
            coordinator = Coordinator({'W1': ('127.0.0.1', 1)}, results_dir=output, timeout=.01, task_timeout=.1)
            summary = coordinator.run('normal', 1, 1, 1)
            self.assertEqual(summary['failed'], 1)
            self.assertEqual(summary['completed'], 0)

    # A refusal after a lost reply must not allow a delayed original to execute twice.
    def test_ambiguous_refusal_stays_unknown(self):
        with running_worker('W1') as (_, endpoint), tempfile.TemporaryDirectory() as output:
            coordinator = Coordinator({'W1': endpoint}, results_dir=output)
            original, submissions = coordinator._rpc, []
            # Lose the first request and then simulate refusal of its retry.
            def refuse_retry(worker_id, payload):
                if payload['type'] == 'submit':
                    submissions.append(worker_id)
                    if len(submissions) == 1:
                        raise TimeoutError('Original request may still be in transit')
                    return {'state': 'busy'}
                return original(worker_id, payload)
            with patch.object(coordinator, '_rpc', side_effect=refuse_retry):
                summary = coordinator.run('normal', 1, 1, 11)
            self.assertEqual(summary['unknown'], 1)
            self.assertEqual(len(submissions), 2)

    # Real worker process termination after acceptance must produce a finite unknown outcome.
    def test_worker_process_crash(self):
        with tempfile.TemporaryDirectory() as directory:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', 0))
                endpoint = probe.getsockname()
            command = [sys.executable, str(Path(__file__).resolve().parents[1] / 'src/worker.py'),
                       '--worker-id', 'W1', '--port', str(endpoint[1]), '--state-dir', directory,
                       '--token-env', 'DRM_TEST_UNUSED_TOKEN']
            process = subprocess.Popen(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                from run_experiments import wait_ready
                wait_ready(process, endpoint, 'W1')
                coordinator = Coordinator({'W1': endpoint}, results_dir=str(Path(directory) / 'results'),
                                          timeout=.05, retries=2, task_timeout=2)
                original = coordinator._rpc
                # Terminate the actual worker immediately after its acceptance response.
                def crash_after_accept(worker_id, payload):
                    response = original(worker_id, payload)
                    if payload['type'] == 'submit':
                        process.terminate()
                        process.wait(timeout=5)
                    return response
                with patch.object(coordinator, '_rpc', side_effect=crash_after_accept), patch(
                        'coordinator.WorkloadFactory.make', return_value=[Task(1, 10, 4, 1, iterations=10000)]):
                    summary = coordinator.run('normal', 1, 1, 11)
                self.assertEqual(summary['unknown'], 1)
                self.assertEqual(summary['completed'], 0)
            finally:
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=5)


class ReportingTests(unittest.TestCase):
    # Multi-seed reporting must use sample variation and paired policy differences.
    def test_aggregation_and_comparison(self):
        rows = []
        for seed in (1, 2):
            for policy, latency in [('marketplace_legacy', seed * 10), ('marketplace', seed * 10 - 2)]:
                rows.append(dict(scheduler=policy, workload='normal', seed=seed, completed=2, failed=0, unknown=0,
                                 avg_latency_ms=latency, p95_latency_ms=latency, throughput_tasks_per_sec=2, fairness_index=1))
        self.assertEqual(len(aggregate(rows)), 2)
        self.assertGreater(aggregate(rows)[0]['avg_latency_ms_stdev'], 0)
        self.assertEqual(compare(rows)[0]['delta_mean'], -2)

    # Discovery must reject duplicate identities and preserve documented defaults.
    def test_worker_discovery(self):
        self.assertEqual(len(load_workers()), 3)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'workers.json'
            path.write_text(json.dumps([{'worker_id': 'W1', 'host': '127.0.0.1', 'port': 5001}] * 2))
            with self.assertRaises(ValueError):
                load_workers(path)

    # Remote connections must require authentication and trusted TLS settings.
    def test_remote_security_guard(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ValueError):
                client_settings(argparse.Namespace(token_env='DRM_TOKEN', ca=None), [('192.0.2.1', 5001)])

    # Nonfinite timeouts must be rejected rather than causing unbounded runs.
    def test_invalid_deadlines(self):
        for options in ({'timeout': float('nan')}, {'task_timeout': float('inf')}, {'retries': 0}):
            with self.assertRaises(ValueError):
                Coordinator({'W1': ('127.0.0.1', 1)}, **options)

    # Dashboard routes must serve telemetry and refuse arbitrary filesystem access.
    def test_dashboard_routes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'live.json'
            path.write_text('{"completed": 3}')
            with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
                server.telemetry_path = path
                thread = threading.Thread(target=server.serve_forever, daemon=True)
                thread.start()
                try:
                    base = f'http://127.0.0.1:{server.server_port}'
                    with urllib.request.urlopen(base + '/api/metrics') as response:
                        self.assertEqual(json.load(response)['completed'], 3)
                    with urllib.request.urlopen(base + '/') as response:
                        self.assertIn(b'DRM Dashboard', response.read())
                    with self.assertRaises(urllib.error.HTTPError) as error:
                        urllib.request.urlopen(base + '/../../requirements.txt')
                    self.assertEqual(error.exception.code, 404)
                finally:
                    server.shutdown()
                    thread.join()


class TLSTests(unittest.TestCase):
    # Generate temporary test certificates and verify trusted and untrusted TLS paths.
    def test_verified_tls(self):
        executable = shutil.which('openssl')
        if not executable:
            candidate = Path('C:/Program Files/Git/usr/bin/openssl.exe')
            executable = str(candidate) if candidate.exists() else None
        if not executable:
            self.skipTest('OpenSSL is unavailable; TLS integration was not tested')
        with tempfile.TemporaryDirectory() as directory:
            cert, key = Path(directory) / 'cert.pem', Path(directory) / 'key.pem'
            subprocess.run([executable, 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
                            '-keyout', str(key), '-out', str(cert), '-subj', '/CN=localhost',
                            '-addext', 'subjectAltName=DNS:localhost,IP:127.0.0.1',
                            '-addext', 'basicConstraints=critical,CA:TRUE'], check=True, capture_output=True)
            server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            server_context.load_cert_chain(cert, key)
            trusted = ssl.create_default_context(cafile=str(cert))
            with running_worker(token='test-token-at-least-16-chars', tls=server_context) as (_, endpoint):
                self.assertEqual(rpc(endpoint, {'type': 'ping'}, 'test-token-at-least-16-chars', trusted)['state'], 'healthy')
                self.assertEqual(rpc(endpoint, {'type': 'ping'}, 'wrong-token', trusted)['state'], 'rejected')
                with self.assertRaises(ssl.SSLError):
                    rpc(endpoint, {'type': 'ping'}, context=ssl.create_default_context())


if __name__ == '__main__':
    unittest.main()
