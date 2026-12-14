"""Run an unlimited local fanout with periodic independent probes."""
from stress_fanout import connect, check_memory, probe, report, rss
import argparse
import json
import os
import socket
import subprocess
import time

ap = argparse.ArgumentParser()
ap.add_argument('--generator', default='../../../mqtt_bench_rs/target/release/mqtt_bench_rs')
ap.add_argument('--broker', default='target/release/localbro-reactor-experiment')
ap.add_argument('--duration', default=300, type=int)
ap.add_argument('--count', default=1000, type=int)
ap.add_argument('--qos', type=int, choices=(0,1,2), default=0)
ap.add_argument('--slow', type=int, default=0, help='additional MQTT 3.1.1 subscribers that stop reading')
ap.add_argument('--interval', type=int, default=0, help='reconnect publisher and stalled clients every N seconds')
ap.add_argument('--retry', action='store_true')
a = ap.parse_args()
if a.retry and not a.qos:
    ap.error('--retry requires QoS 1 or 2')
if a.interval < 0 or a.duration <= 0 or a.count < 1 or a.slow < 0:
    ap.error('invalid duration, interval or subscriber count')
slow = []
with socket.socket() as temp:
    temp.bind(('127.0.0.1', 0))
    addr = temp.getsockname()
children = []

def start(cmd):
    child = subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True,
        env=dict(os.environ, LOCALBRO_EXPERIMENTAL_MQTT5='1', LOCALBRO_EXPERIMENTAL_QOS2_INBOUND='1'))
    children.append(child)
    return child

def gen(mode, n, duration):
    return start([a.generator, mode, '--host', addr[0], '-p', str(addr[1]), '-V', '5',
                  '-c', str(n), '-w', str(min(4, n)), '-t', 'a/f', '-q', str(a.qos), '-k', '600',
                  '-s', '7', '-b', '32', '-d', str(duration), '--json'])

def result(child):
    output = child.communicate(timeout=25)[0]
    assert child.returncode == 0, output
    return json.loads(output.strip().splitlines()[-1])

try:
    broker = start([a.broker, f'{addr[0]}:{addr[1]}', '8'])
    time.sleep(.3)
    assert broker.poll() is None
    report(initial_ms=probe(addr))
    sub = gen('sub', a.count, a.duration+18)
    time.sleep(8)
    assert sub.poll() is None
    report(qos=a.qos, stalled=a.slow, fast=a.count)
    start_time = time.monotonic()
    interval = a.interval or a.duration
    sent = acked = 0
    for offset in range(0, a.duration, interval):
        for i in range(a.slow):
            slow.append(connect(addr, f'stalled{offset}-{i}', b'a/f', slow=True))
        seconds = min(interval, a.duration-offset)
        if a.retry:
            import sys
            pub = start([sys.executable, os.path.join(os.path.dirname(__file__), "retry_window.py"), addr[0], str(addr[1]), str(a.qos), str(seconds)])
        else:
            pub = gen('pub', 1, seconds)
        while pub.poll() is None:
            check_memory(broker)
            assert sub.poll() is None and broker.poll() is None
            try:
                latency = probe(addr)
            except OSError as e:
                latency = str(e)
            report(elapsed=round(time.monotonic()-start_time, 2), rss_kib=rss(broker), probe_ms=latency)
            try:
                pub.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
        publisher = result(pub)
        sent += publisher['pub_msgs']
        acked += publisher['pub_acks']
        if a.interval:
            report(offset=offset, window=publisher)
        for sock in slow:
            sock.close()
        slow.clear()
    assert sub.poll() is None, 'subscription ended before the final window'
    subscriber = result(sub)
    if a.interval:
        publisher = dict(pub_msgs=sent, pub_acks=acked)
    report(publisher=publisher, subscriber=subscriber, gap=sent*a.count-subscriber['recv_msgs'])
    report(recovered_ms=probe(addr), rss_kib=rss(broker))
finally:
    for sock in slow:
        sock.close()
    for child in reversed(children):
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=15)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
