"""Experimental MQTT 5 <-> 3.1.1 interoperability checks; requires mosquitto clients."""
import os
from pathlib import Path
import re
import subprocess
import time

binary = str(Path(__file__).resolve().parents[1] / 'target/release/localbro-reactor-experiment')
env = dict(os.environ, LOCALBRO_EXPERIMENTAL_MQTT5='1')
for name in ('LOCALBRO_EXPERIMENTAL_QOS2_INBOUND', 'LOCALBRO_EXPERIMENTAL_AUTH',
             'LOCALBRO_AUTH_PASSWORDS', 'LOCALBRO_AUTH_ACL', 'LOCALBRO_AUTH_ALLOW_ANONYMOUS'):
    env.pop(name, None)
broker = subprocess.Popen([binary, '127.0.0.1:0', '3'], env=env,
                          stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
subscribers = []
try:
    line = broker.stderr.readline()
    match = re.search(r'on 127\.0\.0\.1:(\d+),', line)
    assert match, line
    port = match.group(1)
    for qos in (0, 1):
        for source, destination in (('mqttv5', 'mqttv311'), ('mqttv311', 'mqttv5')):
            sub = subprocess.Popen(['mosquitto_sub', '-h', '127.0.0.1', '-p', port, '-V', destination,
                                    '-i', f'sub-{destination}-{qos}', '-q', str(qos), '-t', 'cross/topic',
                                    '-C', '1', '-W', '5'], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            subscribers.append(sub)
            time.sleep(.4)
            pub = subprocess.run(['mosquitto_pub', '-h', '127.0.0.1', '-p', port, '-V', source,
                                  '-i', f'pub-{source}-{qos}', '-q', str(qos), '-t', 'cross/topic',
                                  '-m', f'cross-qos-{qos}'], capture_output=True, text=True, timeout=5)
            assert pub.returncode == 0, (source, destination, qos, pub.stdout, pub.stderr)
            out, err = sub.communicate(timeout=6)
            assert sub.returncode == 0 and out.strip() == f'cross-qos-{qos}', (source, destination, qos, out, err)
            print(f'{source} -> {destination}, QoS {qos}: PASS', flush=True)
finally:
    for sub in subscribers:
        if sub.poll() is None:
            sub.kill(); sub.wait()
    broker.terminate(); broker.wait(timeout=5)
