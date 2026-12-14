"""Measure resident memory after reconnecting half the subscribers repeatedly."""
import argparse
import os
import resource
import socket
import subprocess
import time
from pathlib import Path
from stress_fanout import check_memory, connect, expect, field, packet, report, rss

def sample(proc, n, stage, cycle):
    check_memory(proc)
    info = Path(f"/proc/{proc.pid}/status").read_text()
    fields = {k: int(line.split()[1]) for line in info.splitlines()
              if (k := line.split(':')[0]) in ('VmSize', 'VmHWM', 'RssAnon')}
    report(n=n, stage=stage, cycle=cycle, rss_kib=rss(proc), **fields)

def run(proc, addr, n, cycles):
    sockets = []
    topic = b"a/f"
    pub = connect(addr, "pub")
    def fill():
        while len(sockets) < n:
            start = len(sockets)
            check_memory(proc)
            for i in range(start, min(n, start+64)):
                s = socket.create_connection(addr, timeout=30)
                name = field(f"mem{i}".encode())
                s.sendall(packet(16, b"\0\4MQTT\4\2\0\0"+name)
                          + packet(130, b"\0\1"+field(topic)+b"\2"))
                sockets.append(s)
            for s in sockets[start:]:
                expect(s, b"\x20\2\0\0\x90\3\0\1\2")

    for cycle in range(cycles+1):
        fill()
        sample(proc, n, "connected", cycle)
        burst = b"".join(packet(48, field(topic)+(cycle*64+i).to_bytes(7, 'big')) for i in range(64))
        pub.sendall(burst)
        for s in sockets:
            expect(s, burst)
        sample(proc, n, "delivered", cycle)
        for s in sockets[n//2:]:
            s.close()
        del sockets[n//2:]
    for s in sockets:
        s.close()
    pub.close()
    deadline = time.monotonic() + 60
    while len(os.listdir(f"/proc/{proc.pid}/fd")) > base_fds and time.monotonic() < deadline:
        time.sleep(.1)
    time.sleep(.5)
    sample(proc, n, "closed", cycles)
    report(n=n, base_fds=base_fds, final_fds=len(os.listdir(f"/proc/{proc.pid}/fd")))

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--broker", default="target/release/localbro-reactor-experiment")
    ap.add_argument("--count", type=int, default=10000)
    ap.add_argument("--cycles", type=int, default=3)
    args = ap.parse_args()
    assert resource.getrlimit(resource.RLIMIT_NOFILE)[0] > args.count+64
    with socket.socket() as temp:
        temp.bind(("127.0.0.1", 0))
        addr = temp.getsockname()
    proc = subprocess.Popen([args.broker, f"{addr[0]}:{addr[1]}", "8"],
        env=dict(os.environ, LOCALBRO_EXPERIMENTAL_QOS2_INBOUND="1", LOCALBRO_EXPERIMENTAL_MQTT5="1"))
    try:
        time.sleep(.4)
        assert proc.poll() is None
        base_fds = len(os.listdir(f"/proc/{proc.pid}/fd"))
        run(proc, addr, args.count, args.cycles)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise
