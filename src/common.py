"""Provide bounded JSON transport and secure connection configuration.
One authenticated request travels per connection, optionally through verified TLS.
"""
import ipaddress
import json
import os
import socket
import ssl

MAX_MESSAGE = 65536


# Send one newline-delimited JSON object with a strict size limit.
def send_json(sock, payload):
    data = (json.dumps(payload, allow_nan=False) + '\n').encode()
    if len(data) > MAX_MESSAGE:
        raise ValueError('Message too large')
    sock.sendall(data)


# Read a bounded JSON object and reject incomplete messages.
def recv_json(sock):
    data = bytearray()
    while b'\n' not in data:
        chunk = sock.recv(min(4096, MAX_MESSAGE + 1 - len(data)))
        if not chunk:
            raise ConnectionError('Incomplete message')
        data.extend(chunk)
        if len(data) > MAX_MESSAGE:
            raise ValueError('Message too large')
    result = json.loads(data.split(b'\n', 1)[0])
    if not isinstance(result, dict):
        raise ValueError('Expected JSON object')
    return result


# Recognize literal loopback addresses without trusting remote DNS answers.
def is_loopback(host):
    if host == 'localhost':
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


# Add shared authentication and TLS client flags.
def add_client_args(parser):
    parser.add_argument('--token-env', default='DRM_TOKEN')
    parser.add_argument('--ca', help='CA certificate for server verification')


# Create a verified client context; remote workers require TLS and a token.
def client_settings(args, workers):
    token = os.environ.get(args.token_env, '')
    if any(not is_loopback(host) for host, _ in workers) and (not token or not args.ca):
        raise ValueError('Remote workers require a token and --ca')
    if token and len(token) < 16:
        raise ValueError('Authentication token must contain at least 16 characters')
    context = ssl.create_default_context(cafile=args.ca) if args.ca else None
    if context:
        context.minimum_version = ssl.TLSVersion.TLSv1_2
    return token, context


# Perform one RPC with bounded time and optional verified TLS.
def rpc(endpoint, payload, token='', context=None, timeout=1):
    host, port = endpoint
    with socket.create_connection(endpoint, timeout=timeout) as raw:
        if context:
            with context.wrap_socket(raw, server_hostname=host) as secure:
                send_json(secure, {**payload, 'token': token})
                return recv_json(secure)
        send_json(raw, {**payload, 'token': token})
        return recv_json(raw)
