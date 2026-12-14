"""Loopback workload, alternating topics and live subscription changes."""
import argparse
from contextlib import contextmanager
import os
import socket
import subprocess
import time
from stress_fanout import connect, expect, field, packet, report, rss

@contextmanager
def broker(exe, capacity):
    with socket.socket() as tmp:
        tmp.bind(("127.0.0.1", 0))
        addr = tmp.getsockname()
    env = dict(os.environ, LOCALBRO_MIO_ROUTE_CACHE=str(capacity),
               LOCALBRO_EXPERIMENTAL_QOS2_INBOUND="1", LOCALBRO_EXPERIMENTAL_MQTT5="1")
    proc = subprocess.Popen([exe, f"{addr[0]}:{addr[1]}", "8"], env=env)
    try:
        time.sleep(.3)
        assert proc.poll() is None
        yield proc, addr
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise

def alternate(exe, limit, rep):
    with broker(exe, limit) as (proc, addr):
        with connect(addr, "pub") as p, connect(addr, "sub", b"a/+") as s:
            for count in (1, 4, 5, 8, 16, 32):
                frames = b"".join(packet(48, field(f"a/{i%count:02}".encode()) + i.to_bytes(7,"big"))
                                  for i in range(4096))
                p.sendall(frames)
                expect(s, frames)
                start = time.monotonic()
                for _ in range(96):
                    p.sendall(frames)
                    expect(s, frames)
                report(mode="alternate", rep=rep, limit=limit, topics=count,
                       rate=round(4096*96/(time.monotonic()-start)), rss_kib=rss(proc))

def churn(exe, limit, rep, count):
    with broker(exe, limit) as (proc, addr):
        subs = [connect(addr, f"s{i}", b"a/0") for i in range(count)]
        pub = connect(addr, "pub")
        old = b"a/0"
        for step in range(6):
            topic = b"a/1" if step%2 == 0 else b"a/0"
            change = packet(162, b"\0\1"+field(old)) + packet(130,b"\0\2"+field(topic)+b"\2")
            start = time.monotonic()
            for s in subs:
                s.sendall(change)
            for s in subs:
                expect(s, b"\xb0\2\0\1\x90\3\0\2\2")
            dur = time.monotonic()-start
            # A stale route would send the old name, duplicate a message or miss a subscriber.
            data = step.to_bytes(7, "big")
            frame = packet(48, field(topic)+data)
            pub.sendall(packet(48, field(old)+data) + frame*4)
            for s in subs:
                expect(s, frame*4)
            report(mode="churn", rep=rep, limit=limit, step=step, clients=count,
                   ms=round(dur*1000, 2), operations_s=round(2*count/dur), rss_kib=rss(proc))
            old = topic
        for s in subs:
            s.sendall(b"\xc0\0")
            expect(s, b"\xd0\0")
            s.close()
        pub.close()

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--broker", default="target/release/localbro-reactor-experiment")
    ap.add_argument("--baseline")
    ap.add_argument("--clients", type=int, default=1000)
    args = ap.parse_args()
    for rep, order in enumerate([(1,4,8,"auto"),("auto",8,1,4),(4,"auto",8,1)]):
        for limit in order:
            alternate(args.broker, limit, rep)
    for rep in range(2):
        variants = [(args.baseline, 0), (args.broker, 8)]
        for exe, limit in variants[::1 if rep == 0 else -1]:
            if exe:
                churn(exe, limit, rep, args.clients)
