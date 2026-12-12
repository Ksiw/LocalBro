#!/usr/bin/env python3
"""Compare MQTT 3.1.1 throughput with a local or remote load generator."""
import argparse
import hashlib
import json
import os
import shlex
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--broker', required=True)
    p.add_argument('--reactor', required=True)
    p.add_argument('--generator', required=True)
    p.add_argument('--config', required=True, help='LocalBro standalone JSON configuration')
    p.add_argument('--duration', type=int, default=10)
    p.add_argument('--port', type=int, default=22883)
    p.add_argument('--host', default='127.0.0.1', help='broker address reachable by generator')
    p.add_argument('--ssh-target', help='optional SSH user@host; SSHPASS supplies password')
    p.add_argument('--known-hosts', help='SSH known-hosts file')
    p.add_argument('--size', type=int, default=7, help='payload size in bytes')
    p.add_argument('--balance', action='store_true', help='enable generator rate balancing')
    p.add_argument('--worker-sweep', action='store_true',
                   help='QoS 0 only, short topics, reactor with 4/8/16 workers and reverse order')
    p.add_argument('--router-sweep', action='store_true',
                   help='compare mutex and snapshot at 1/2/4/8/16 workers twice, QoS 0')
    args = p.parse_args()
    if args.router_sweep:
        args.worker_sweep = True
    with tempfile.TemporaryDirectory(prefix='localbro-comparison-') as temp:
        config = json.loads(Path(args.config).read_text())
        config.update(auto_start=True, bind_mode='LocalNetwork' if args.ssh_target else 'LocalOnly', mqtt_port=args.port, require_auth=False,
                      persist_retained=False, users=[], websocket_enabled=False,
                      websocket_tls_enabled=False)
        config['tls']['enabled'] = False
        config['bridge']['enabled'] = False
        config_path = Path(temp) / 'config.json'
        config_path.write_text(json.dumps(config))
        ssh = ['sshpass', '-e', 'ssh', '-o', 'ConnectTimeout=8', '-o', 'StrictHostKeyChecking=yes']
        if args.known_hosts:
            ssh += ['-o', f'UserKnownHostsFile={args.known_hosts}']
        hashes = {'broker': digest(args.broker), 'reactor': digest(args.reactor)}
        if args.ssh_target:
            remote_hash = subprocess.check_output(ssh + [args.ssh_target, shlex.join(['sha256sum', args.generator])], text=True)
            hashes['generator'] = remote_hash.split()[0]
        else:
            hashes['generator'] = digest(args.generator)
        print(json.dumps({'sha256': hashes, 'host': args.host,
                          'note': 'remote generator' if args.ssh_target else 'loopback; shared CPU'}), flush=True)
        for qos in ((0,) if args.worker_sweep else (0, 1)):
            runs = [4, 8, 16, 16, 8, 4] if args.worker_sweep else [0, 4, 4, 0]
            cases = [(n, 'snapshot') for n in runs]
            if args.router_sweep:
                cases = [(n, mode) for n in (1, 2, 4, 8, 16) for mode in ('mutex', 'snapshot')]
                cases += cases[::-1]
            for workers, mode in cases:
                name = 'reactor' if workers else 'broker'
                if name == 'broker':
                    command = [args.broker, '--headless', '--config', str(config_path),
                               '--socket', str(Path(temp) / 'control.sock')]
                else:
                    command = [args.reactor, f'{args.host}:{args.port}', str(workers)]
                log_path = Path(temp) / 'broker.log'
                with log_path.open('w+') as log:
                    env = {k: v for k, v in os.environ.items() if k != 'SSHPASS'}
                    env['LOCALBRO_ROUTER_MUTEX'] = '1' if mode == 'mutex' else '0'
                    proc = subprocess.Popen(command, stdout=log, stderr=log, cwd=temp, env=env)
                    try:
                        for _ in range(100):
                            if proc.poll() is not None:
                                raise RuntimeError('broker exited before listening')
                            try:
                                with socket.create_connection((args.host, args.port), timeout=.1):
                                    break
                            except OSError:
                                time.sleep(.1)
                        else:
                            raise RuntimeError('broker did not start')
                        bench = [args.generator, 'pair', '--host', args.host, '-p', str(args.port),
                                 '-V', '4', '-c', '64', '-w', '4', '-t', 'a/%i' if args.worker_sweep else 'bench/%i', '-q', str(qos),
                                 '-s', str(args.size), '-b', '128' if qos == 0 else '32', '-F', '64',
                                 '-d', str(args.duration), '--json']
                        if args.balance:
                            bench.append('--balance')
                        invocation = ssh + [args.ssh_target, shlex.join(bench)] if args.ssh_target else bench
                        def ticks():
                            stat = Path(f'/proc/{proc.pid}/stat').read_text().split()
                            return int(stat[13]) + int(stat[14])
                        before = ticks()
                        result = subprocess.run(invocation, capture_output=True, text=True, timeout=args.duration + 30)
                        if result.returncode:
                            raise RuntimeError(f'generator failed: {result.stderr}')
                        summaries = [json.loads(line) for line in result.stdout.splitlines() if line.startswith('{')]
                        if not summaries:
                            raise RuntimeError(f'generator produced no JSON: {result.stdout}')
                        if proc.poll() is not None:
                            raise RuntimeError('broker exited during measurement')
                        cpu_s = (ticks() - before) / os.sysconf('SC_CLK_TCK')
                        proc.send_signal(signal.SIGTERM)
                        proc.wait(timeout=10)
                        log.flush()
                        print(json.dumps({'broker': name, 'workers': workers, 'qos': qos, 'command': bench,
                                          'router': mode if workers else None, 'cpu_s': cpu_s, 'result': summaries[-1], 'broker_log': log_path.read_text()}), flush=True)
                    except Exception:
                        log.flush()
                        print(log_path.read_text(), flush=True)
                        raise
                    finally:
                        if proc.poll() is None:
                            proc.send_signal(signal.SIGTERM)
                        try:
                            proc.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            proc.kill()
                            proc.wait()


if __name__ == '__main__':
    main()
