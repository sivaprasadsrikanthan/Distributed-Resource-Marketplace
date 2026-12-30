"""Run bounded CPU/memory jobs and persist task identities before execution.
Authenticated JSON requests expose health, submission, and result lookup over TLS.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import re
import socketserver
import sqlite3
import ssl
import threading

from common import is_loopback, recv_json, send_json
from models import Task, WorkerStatus


class WorkerServer:
    # Initialize resource accounting, execution slots, and a durable retry ledger.
    def __init__(self, worker_id, cpu=100, memory=100, network_cost=1, max_concurrency=2,
                 seed=42, state_path=':memory:', token=''):
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', worker_id):
            raise ValueError('Invalid worker ID')
        if any(not math.isfinite(v) or v <= 0 for v in (cpu, memory, network_cost)) or not 1 <= max_concurrency <= 32:
            raise ValueError('Invalid worker capacity')
        if not 0 <= seed < 2**32:
            raise ValueError('Invalid worker seed')
        self.worker_id, self.cpu, self.memory = worker_id, cpu, memory
        self.network_cost, self.limit, self.seed = network_cost, max_concurrency, seed
        self.token = token
        self.lock = threading.RLock()
        self.active = {}
        self.pool = ThreadPoolExecutor(max_workers=max_concurrency)
        if state_path != ':memory:':
            Path(state_path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(state_path, check_same_thread=False)
        self.db.execute('CREATE TABLE IF NOT EXISTS tasks (key TEXT PRIMARY KEY, payload TEXT, state TEXT, result TEXT)')
        self.db.execute("UPDATE tasks SET state='unknown' WHERE state='running'")
        self.db.commit()

    # Return actual reservations rather than random resource noise.
    def current_status(self):
        with self.lock:
            completed = self.db.execute("SELECT COUNT(*) FROM tasks WHERE state='done'").fetchone()[0]
            return WorkerStatus(self.worker_id, self.cpu - sum(t.cpu_demand for t in self.active.values()),
                                self.memory - sum(t.memory_demand for t in self.active.values()),
                                self.network_cost, len(self.active), completed,
                                self.limit, self.cpu, self.memory).to_dict()

    # Atomically deduplicate and reserve capacity before accepting a job.
    def submit(self, run_id, data):
        task = Task.from_dict(data)
        key = f'{run_id}:{task.task_id}'
        payload = json.dumps(task.to_dict(), sort_keys=True)
        with self.lock:
            old = self.db.execute('SELECT payload,state,result FROM tasks WHERE key=?', (key,)).fetchone()
            if old:
                if old[0] != payload:
                    return {'state': 'rejected', 'error': 'Task ID reused with different work'}
                return {'state': old[1], 'result': json.loads(old[2]) if old[2] else None}
            status = self.current_status()
            if task.cpu_demand > self.cpu or task.memory_demand > self.memory:
                return {'state': 'rejected', 'error': 'Task exceeds worker capacity'}
            if len(self.active) >= self.limit or task.cpu_demand > status['cpu_available'] or task.memory_demand > status['memory_available']:
                return {'state': 'busy'}
            self.db.execute('INSERT INTO tasks VALUES (?,?,?,?)', (key, payload, 'running', None))
            self.db.commit()
            self.active[key] = task
            self.pool.submit(self.execute_task, key, task)
            return {'state': 'running'}

    # Allocate requested MiB, touch every page, and perform fixed SHA-256 work.
    def execute_task(self, key, task):
        try:
            memory = bytearray(int(task.memory_demand * 1024 * 1024))
            value = (self.seed ^ task.seed) & 255
            for offset in range(0, len(memory), 4096):
                memory[offset] = value
            block = bytes(memory[:min(len(memory), 1024 * 1024)])
            digest = b''
            for _ in range(task.iterations):
                digest = hashlib.sha256(block + digest).digest()
            result = {'checksum': digest.hex(), 'worker_id': self.worker_id}
            state = 'done'
        except Exception as exc:
            result, state = {'error': type(exc).__name__}, 'failed'
        with self.lock:
            self.db.execute('UPDATE tasks SET state=?,result=? WHERE key=?', (state, json.dumps(result), key))
            self.db.commit()
            self.active.pop(key, None)

    # Authenticate and validate each operation before touching execution state.
    def request(self, message):
        provided = message.get('token', '')
        if not isinstance(provided, str) or (self.token and not hmac.compare_digest(provided, self.token)):
            return {'state': 'rejected', 'error': 'Unauthorized'}
        operation = message.get('type')
        if operation in ('ping', 'status_request'):
            if set(message) - {'type', 'token'}:
                raise ValueError('Unknown request fields')
            return {'state': 'healthy', **self.current_status()}
        if operation not in ('submit', 'result'):
            raise ValueError('Unknown request type')
        run_id = message.get('run_id', '')
        if not isinstance(run_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,80}', run_id):
            raise ValueError('Invalid run ID')
        allowed = {'type', 'token', 'run_id', 'task' if operation == 'submit' else 'task_id'}
        if set(message) != allowed:
            raise ValueError('Invalid request fields')
        if operation == 'submit':
            return self.submit(run_id, message['task'])
        task_id = message['task_id']
        if type(task_id) is not int or not 1 <= task_id <= 1000000:
            raise ValueError('Invalid task ID')
        with self.lock:
            row = self.db.execute('SELECT state,result FROM tasks WHERE key=?', (f'{run_id}:{task_id}',)).fetchone()
        return {'state': row[0], 'result': json.loads(row[1]) if row[1] else None} if row else {'state': 'missing'}

    # Finish accepted work before closing the durable state database.
    def close(self):
        self.pool.shutdown(wait=True)
        self.db.close()


class RequestHandler(socketserver.BaseRequestHandler):
    # Bound request time and return generic validation errors without secrets.
    def handle(self):
        conn = self.request
        try:
            conn.settimeout(2)
            if self.server.tls:
                conn = self.server.tls.wrap_socket(conn, server_side=True)
            with conn:
                try:
                    response = self.server.worker.request(recv_json(conn))
                except (ValueError, TypeError, KeyError):
                    response = {'state': 'rejected', 'error': 'Invalid request'}
                send_json(conn, response)
        except (OSError, ValueError):
            pass


class RPCServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = False
    block_on_close = True

    # Limit simultaneous request threads independently from execution slots.
    def __init__(self, endpoint, worker, tls=None):
        self.worker, self.tls = worker, tls
        self.connections = threading.BoundedSemaphore(32)
        super().__init__(endpoint, RequestHandler)

    # Drop excess connections so idle clients cannot create unlimited threads.
    def process_request(self, request, client_address):
        if not self.connections.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except Exception:
            self.connections.release()
            raise

    # Always release the connection slot after request processing finishes.
    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.connections.release()


# Parse worker limits, reproducibility, authentication, and TLS settings.
def parse_args():
    parser = argparse.ArgumentParser(description='Bounded DRM worker')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, required=True)
    parser.add_argument('--worker-id', required=True)
    parser.add_argument('--cpu', type=float, default=100)
    parser.add_argument('--memory', type=float, default=100, help='Memory budget in MiB')
    parser.add_argument('--network-cost', type=float, default=1)
    parser.add_argument('--max-concurrency', type=int, default=2)
    parser.add_argument('--seed', type=int, default=42)
    parser.add_argument('--state-dir', default='.state')
    parser.add_argument('--token-env', default='DRM_TOKEN')
    parser.add_argument('--cert')
    parser.add_argument('--key')
    return parser.parse_args()


# Refuse insecure remote binds and serve authenticated worker requests.
def main():
    args = parse_args()
    token = os.environ.get(args.token_env, '')
    if token and len(token) < 16:
        raise ValueError('Token must contain at least 16 characters')
    if bool(args.cert) != bool(args.key):
        raise ValueError('Provide both --cert and --key')
    if not is_loopback(args.host) and (not token or not args.cert):
        raise ValueError('Remote binds require authentication and TLS')
    context = None
    if args.cert:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(args.cert, args.key)
    worker = WorkerServer(args.worker_id, args.cpu, args.memory, args.network_cost,
                          args.max_concurrency, args.seed,
                          str(Path(args.state_dir) / f'{args.worker_id}.sqlite3'), token)
    try:
        with RPCServer((args.host, args.port), worker, context) as server:
            print(f'[Worker {args.worker_id}] Listening on {args.host}:{args.port}', flush=True)
            server.serve_forever()
    finally:
        worker.close()


if __name__ == '__main__':
    main()
