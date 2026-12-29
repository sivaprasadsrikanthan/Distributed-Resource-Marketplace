from __future__ import annotations

import json
import socket
from typing import Any, Dict

BUFFER_SIZE = 65536
ENCODING = 'utf-8'


def send_json(sock: socket.socket, payload: Dict[str, Any]) -> None:
    data = (json.dumps(payload) + "\n").encode(ENCODING)
    sock.sendall(data)


def recv_json(sock: socket.socket) -> Dict[str, Any]:
    chunks = []
    while True:
        chunk = sock.recv(BUFFER_SIZE)
        if not chunk:
            break
        chunks.append(chunk)
        if b"\n" in chunk:
            break
    if not chunks:
        raise ConnectionError('No data received')
    data = b''.join(chunks).split(b"\n", 1)[0]
    return json.loads(data.decode(ENCODING))
