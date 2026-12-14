"""Isolated loopback fanout checks. Run with python3 scripts/stress_fanout.py."""
import argparse
import json
import os
import resource
import socket
import subprocess
import time
from pathlib import Path

def report(**values):
    print(json.dumps(values), flush=True)

def exact(s, length):
    buf = bytearray()
    while len(buf) < length:
        part = s.recv(length - len(buf))
        if not part:
            raise EOFError(f"short read {len(buf)} of {length}")
        buf.extend(part)
    return bytes(buf)

def expect(s, data):
    got = exact(s, len(data))
    if got != data:
        i = next(i for i, (x, y) in enumerate(zip(got, data)) if x != y)
        raise ValueError((i, got[i:i+12], data[i:i+12]))

def field(b):
    return len(b).to_bytes(2, "big") + b

def packet(header, body):
    assert len(body) < 128
    return bytes((header, len(body))) + body

def connect(addr, name, topic=None, slow=False):
    s = socket.create_connection(addr, 15)
    if slow:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    s.sendall(packet(16, b"\0\4MQTT\4\2\0\0" + field(name.encode())))
    expect(s, b"\x20\2\0\0")
    if topic:
        s.sendall(packet(130, b"\0\1" + field(topic) + b"\2"))
        expect(s, b"\x90\3\0\1\2")
    return s

def probe(addr):
    start = time.monotonic()
    with connect(addr, "probe", b"ctl") as c:
        msg = packet(48, field(b"ctl") + b"control")
        c.sendall(msg)
        expect(c, msg)
        c.sendall(b"\xc0\0")
        expect(c, b"\xd0\0")
    return round((time.monotonic() - start) * 1000, 2)

def rss(proc):
    return int(Path(f"/proc/{proc.pid}/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE") // 1024

def check_memory(proc):
    if rss(proc) > 3500000 or int(Path("/proc/meminfo").read_text().split("MemAvailable:")[1].split()[0]) < 2000000:
        raise MemoryError("stop before memory exhaustion")

def exercise(proc, addr, n, cycles):
    topic = b"a/f"
    subs = []
    pub = connect(addr, "pub")
    def fill():
        for i in range(len(subs), n):
            if i % 250 == 0:
                check_memory(proc)
            subs.append(connect(addr, f"s{i}", topic, i < n//10))
    fill()
    report(n=n, suback=len(subs), rss_kib=rss(proc), probe_ms=probe(addr))
    seq = 0
    def verify(q):
        nonlocal seq
        seq += 1
        data = seq.to_bytes(7, "big")
        pid = seq.to_bytes(2, "big")
        header = 48 + 2*q
        pub.sendall(packet(header, field(topic) + (pid if q else b"") + data))
        if q:
            expect(pub, packet(64 if q == 1 else 80, pid))
        if q == 2:
            pub.sendall(packet(98, pid))
            expect(pub, packet(112, pid))
        for s in subs:
            expect(s, bytes([header, 14 if q else 12]) + field(topic))
            target = exact(s, 2) if q else None
            expect(s, data)
            if q:
                s.sendall(packet(64 if q == 1 else 80, target))
            if q == 2:
                expect(s, packet(98, target))
                s.sendall(packet(112, target))
    def verify_ack_burst(q, slow, size=64):
        nonlocal seq
        header = 48 + 2*q
        ack = 64 if q == 1 else 80
        ids = [i.to_bytes(2, 'big') for i in range(1, size+1)]
        payloads = [i.to_bytes(7, 'big') for i in range(seq+1, seq+size+1)]
        seq += size
        pub.sendall(b''.join(packet(header, field(topic)+pid+payload)
                             for pid, payload in zip(ids, payloads)))
        expect(pub, b''.join(packet(ack, pid) for pid in ids))
        if q == 2:
            pub.sendall(b''.join(packet(98, pid) for pid in ids))
            expect(pub, b''.join(packet(112, pid) for pid in ids))
        # Drain the fast sockets before even reading the delayed group.
        for s in subs[slow:] + subs[:slow]:
            frames = exact(s, size*16)
            targets = [frames[i+7:i+9] for i in range(0, len(frames), 16)]
            assert len(set(targets)) == size and bytes(2) not in targets
            assert frames == b''.join(packet(header, field(topic)+pid+payload)
                                      for pid, payload in zip(targets, payloads))
            s.sendall(b''.join(packet(ack, pid) for pid in targets))
            if q == 2:
                expect(s, b''.join(packet(98, pid) for pid in targets))
                s.sendall(b''.join(packet(112, pid) for pid in targets))

    for cycle in range(cycles):
        for q in (0, 1, 2):
            verify(q)
            verify(q)
        for percent in (1, 10):
            slow = n * percent // 100
            # Pause reading from the first group while verifying each burst elsewhere.
            delayed = bytearray()
            for size in (16, 64, 256):
                frames = b"".join(packet(48, field(topic) + i.to_bytes(7, "big"))
                                  for i in range(seq+1, seq+size+1))
                seq += size
                pub.sendall(frames)
                delayed.extend(frames)
                for s in subs[slow:]:
                    expect(s, frames)
                check_memory(proc)
            latency = probe(addr)
            for s in subs[:slow]:
                expect(s, delayed)
            for q in (1, 2):
                verify_ack_burst(q, slow)
            report(n=n, cycle=cycle, ack_burst_per_qos=64, delayed_percent=percent, probe_ms=latency, rss_kib=rss(proc))
        for s in subs[n//2:]:
            s.close()
        del subs[n//2:]
        verify(0)
        fill()
        for q in (0, 1, 2):
            verify(q)
        for s in subs:
            s.sendall(b"\xc0\0")
        for s in subs:
            expect(s, b"\xd0\0")
        report(n=n, cycle=cycle, recovered=True, seq=seq, rss_kib=rss(proc), probe_ms=probe(addr))
    for s in subs + [pub]:
        s.close()

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--broker", default="target/release/localbro-reactor-experiment")
    ap.add_argument("--counts", nargs="+", type=int, default=[1000,5000,10000])
    ap.add_argument("--cycles", type=int, default=3)
    args = ap.parse_args()
    assert resource.getrlimit(resource.RLIMIT_NOFILE)[0] > max(args.counts)+64
    for n in args.counts:
        with socket.socket() as temp:
            temp.bind(("127.0.0.1", 0))
            addr = temp.getsockname()
        env = dict(os.environ, LOCALBRO_EXPERIMENTAL_QOS2_INBOUND="1", LOCALBRO_EXPERIMENTAL_MQTT5="1")
        proc = subprocess.Popen([args.broker, f"{addr[0]}:{addr[1]}", "8"], env=env)
        try:
            time.sleep(.25)
            assert proc.poll() is None
            exercise(proc, addr, n, args.cycles)
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
if __name__ == "__main__":
    main()
