"""Measure RSS after a large publication while subscribers remain connected."""
import sys
import time
from route_workloads import broker
from stress_fanout import connect, expect, field, report, rss

def frame(topic, size):
    body = field(topic) + bytes([65]) * size
    remaining = len(body)
    header = bytearray([48])
    while remaining:
        header.append(remaining % 128 + (128 if remaining >= 128 else 0))
        remaining //= 128
    return header + body

for exe in sys.argv[1:]:
    with broker(exe, 8) as (proc, addr):
        clients = [connect(addr, f"subscriber{i}", b"big") for i in range(24)]
        pub = connect(addr, "publisher")
        before = rss(proc)
        msg = frame(b"big", 2 * 1024 * 1024)
        pub.sendall(msg)
        for s in clients:
            expect(s, msg)
        peak = rss(proc)
        # A partial next packet must survive the idle maintenance passes.
        probe = frame(b"big", 7)
        pub.sendall(probe[:4])
        time.sleep(2)
        idle = rss(proc)
        pub.sendall(probe[4:])
        for s in clients:
            expect(s, probe)
            s.close()
        pub.close()
        report(build=exe, initial=before, delivered=peak, idle=idle)
