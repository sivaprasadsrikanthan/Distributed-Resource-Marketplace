from __future__ import annotations

import argparse
import random
import socket
import threading
import time
from typing import Dict, Any

from common import send_json, recv_json


class WorkerServer:
    def __init__(self, host: str, port: int, worker_id: str, base_cpu: float, base_memory: float, network_cost: float) -> None:
        self.host = host
        self.port = port
        self.worker_id = worker_id
        self.base_cpu = base_cpu
        self.base_memory = base_memory
        self.network_cost = network_cost
        self.active_tasks = 0
        self.completed_tasks = 0
        self.lock = threading.Lock()
        self.rng = random.Random(hash(worker_id) & 0xFFFFFFFF)

    def current_status(self) -> Dict[str, Any]:
        with self.lock:
            cpu_noise = self.rng.uniform(-5, 5)
            mem_noise = self.rng.uniform(-5, 5)
            cpu_available = max(5.0, self.base_cpu - self.active_tasks * 8 + cpu_noise)
            memory_available = max(5.0, self.base_memory - self.active_tasks * 10 + mem_noise)
            return {
                'worker_id': self.worker_id,
                'cpu_available': round(cpu_available, 2),
                'memory_available': round(memory_available, 2),
                'network_cost': self.network_cost,
                'active_tasks': self.active_tasks,
                'completed_tasks': self.completed_tasks,
            }

    def execute_task(self, task: Dict[str, Any]) -> Dict[str, Any]:
        duration_ms = int(task['duration_ms'])
        with self.lock:
            self.active_tasks += 1
        jitter = self.rng.randint(0, 120)
        time.sleep((duration_ms + jitter) / 1000.0)
        with self.lock:
            self.active_tasks -= 1
            self.completed_tasks += 1
        return {
            'type': 'task_complete',
            'task_id': task['task_id'],
            'worker_id': self.worker_id,
            'finished_at': time.time(),
        }

    def handle_client(self, conn: socket.socket) -> None:
        with conn:
            message = recv_json(conn)
            msg_type = message.get('type')
            if msg_type == 'status_request':
                send_json(conn, {'type': 'status_response', **self.current_status()})
            elif msg_type == 'execute_task':
                response = self.execute_task(message['task'])
                send_json(conn, response)
            elif msg_type == 'ping':
                send_json(conn, {'type': 'pong', 'worker_id': self.worker_id})
            else:
                send_json(conn, {'type': 'error', 'message': f'Unknown message type: {msg_type}'})

    def serve_forever(self) -> None:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
            server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            server.bind((self.host, self.port))
            server.listen()
            print(f'[Worker {self.worker_id}] Listening on {self.host}:{self.port}')
            while True:
                conn, _ = server.accept()
                threading.Thread(target=self.handle_client, args=(conn,), daemon=True).start()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description='Distributed Resource Marketplace worker node')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, required=True)
    parser.add_argument('--worker-id', required=True)
    parser.add_argument('--cpu', type=float, default=100.0)
    parser.add_argument('--memory', type=float, default=100.0)
    parser.add_argument('--network-cost', type=float, default=1.0)
    return parser.parse_args()


if __name__ == '__main__':
    args = parse_args()
    server = WorkerServer(
        host=args.host,
        port=args.port,
        worker_id=args.worker_id,
        base_cpu=args.cpu,
        base_memory=args.memory,
        network_cost=args.network_cost,
    )
    server.serve_forever()
