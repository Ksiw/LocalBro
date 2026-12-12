"""Loopback MQTT 3.1.1 comparison with wildcard filters and one match per frame."""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import time

BINARY = Path(__file__).resolve().parents[1] / "target/release/localbro-reactor-experiment"


def string(data):
    return len(data).to_bytes(2, 'big') + data


def frame(header, body):
    if len(body) >= 128:
        raise ValueError('this benchmark uses single-byte remaining lengths')
    return bytes([header, len(body)]) + body


def exchange(sock, request, expected):
    sock.sendall(request)
    received = bytearray()
    while len(received) < len(expected):
        block = sock.recv(len(expected) - len(received))
        if not block:
            raise RuntimeError('connection closed')
        received.extend(block)
    if received != expected:
        raise RuntimeError('response or delivery sequence differs')


def rss(proc):
    for line in Path(f'/proc/{proc.pid}/status').read_text().splitlines():
        if line.startswith('VmRSS:'):
            return int(line.split()[1])


def run(mutex, count, binary, rounds):
    env = dict(os.environ, LOCALBRO_ROUTER_MUTEX=str(int(mutex)))
    proc = subprocess.Popen([binary, '127.0.0.1:0', '1'], env=env,
                            stderr=subprocess.PIPE, text=True)
    try:
        port = int(proc.stderr.readline().split('127.0.0.1:')[1].split(',')[0])
        with socket.create_connection(('127.0.0.1', port), timeout=5) as sock:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            exchange(sock, frame(16, string(b'MQTT') + bytes([4, 2, 0, 0]) + string(b'bench')),
                     bytes([32, 2, 0, 0]))
            initial = rss(proc)
            for i in range(count):
                pid = (i + 1).to_bytes(2, 'big')
                exchange(sock, frame(130, pid + string(f'{i:02}/+'.encode()) + bytes(1)),
                         frame(144, pid + bytes(1)))
            subscribed = rss(proc)
            batch = b''.join(frame(48, string(f'{i%count:02}/x'.encode()) + i.to_bytes(7, 'big'))
                             for i in range(4096))
            exchange(sock, batch, batch)
            start = time.perf_counter()
            for _ in range(rounds):
                exchange(sock, batch, batch)
            elapsed = time.perf_counter() - start
    finally:
        proc.terminate()
        _, log = proc.communicate(timeout=10)
    print(json.dumps(dict(binary=binary.name, filters=count, rounds=rounds, rss_delta_kib=subscribed-initial, mode='mutex' if mutex else 'masks', rate=round(rounds*4096/elapsed), log=log)))


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--filters', type=int, nargs='+', default=[64])
    parser.add_argument('--previous', type=Path)
    parser.add_argument('--rounds', type=int, default=128)
    args = parser.parse_args()
    for count in args.filters:
        for baseline in (True, False, False, True):
            binary = args.previous if baseline and args.previous else BINARY
            run(baseline and not args.previous, count, binary, args.rounds)
