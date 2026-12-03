#!/usr/bin/env python3
"""Measure LocalBro MQTT 5/QoS 0 delivery at fixed rates, over loopback on Linux."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from typing import NamedTuple


REPO = Path(__file__).resolve().parent.parent
WORKERS = 16
TICKS_PER_SECOND = os.sysconf("SC_CLK_TCK") if sys.platform == "linux" else 1


class Usage(NamedTuple):
    cpu_seconds: float
    peak_rss_mib: float


@contextmanager
def child(command, **kwargs):
    process = subprocess.Popen(command, **kwargs)
    try:
        yield process
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        if process.stdout is not None:
            process.stdout.close()


def build():
    binaries = {}
    command = [
        "cargo", "build", "--release", "--locked", "--bin", "localbro",
        "--example", "mqtt_throughput", "--message-format=json-render-diagnostics",
    ]
    with child(command, cwd=REPO, stdout=subprocess.PIPE, text=True) as cargo:
        for line in cargo.stdout:
            event = json.loads(line)
            if event["reason"] == "compiler-artifact" and event.get("executable"):
                target = event["target"]
                binaries[(target["kind"][0], target["name"])] = REPO / event["executable"]
            elif event["reason"] == "compiler-message" and event["message"].get("rendered"):
                print(event["message"]["rendered"], file=sys.stderr, end="")
        if cargo.wait():
            raise RuntimeError("Cargo could not build LocalBro and the load generator")
    return binaries[("bin", "localbro")], binaries[("example", "mqtt_throughput")]


def process_usage(pid):
    proc = Path(f"/proc/{pid}")
    # The command name (in parentheses) can contain spaces.
    stat = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    status = dict(line.split(":", 1) for line in (proc / "status").read_text().splitlines())
    ticks = int(stat[11]) + int(stat[12])
    peak_kib = int(status["VmHWM"].split()[0])
    return Usage(ticks / TICKS_PER_SECOND, peak_kib / 1024)


def worker_count(pid):
    count = 0
    for task in Path(f"/proc/{pid}/task").glob("*/comm"):
        try:
            count += task.read_text().strip() == "tokio-rt-worker"
        except FileNotFoundError:
            pass
    return count


def wait_for_broker(broker, control, port):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if broker.poll() is not None:
            raise RuntimeError(f"LocalBro exited with code {broker.returncode}")
        if control.is_socket():
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.25):
                    return
            except OSError:
                pass
        time.sleep(0.03)
    raise RuntimeError("LocalBro did not open its test socket and TCP listener")


def measure(generator_binary, broker, port, rate, seconds, directory):
    command = [generator_binary, str(port), str(rate), str(seconds)]
    start = end = result = None
    with child(command, cwd=directory, stdout=subprocess.PIPE, text=True) as generator:
        for line in generator.stdout:
            print(line, end="", flush=True)
            marker = line.strip()
            if marker == "MEASURE_START":
                start = (time.monotonic(), process_usage(broker.pid), process_usage(generator.pid))
                print(f"WORKERS broker={worker_count(broker.pid)} "
                      f"generator={worker_count(generator.pid)}", flush=True)
            elif marker == "MEASURE_END":
                end = (time.monotonic(), process_usage(broker.pid), process_usage(generator.pid))
            elif marker.startswith("RESULT "):
                result = dict(field.split("=", 1) for field in marker.split()[1:])
        if generator.wait() or start is None or end is None or result is None:
            raise RuntimeError("Load generator did not complete the run")
    wall = end[0] - start[0]
    broker_cores = (end[1].cpu_seconds - start[1].cpu_seconds) / wall
    generator_cores = (end[2].cpu_seconds - start[2].cpu_seconds) / wall
    host_cpus = os.cpu_count() or len(os.sched_getaffinity(0))
    print(f"RESOURCES broker_cores={broker_cores:.2f} generator_cores={generator_cores:.2f} "
          f"broker_host_cpu_percent={broker_cores * 100 / host_cpus:.2f} "
          f"generator_host_cpu_percent={generator_cores * 100 / host_cpus:.2f} "
          f"broker_peak_rss_mib={end[1].peak_rss_mib:.2f} "
          f"generator_peak_rss_mib={end[2].peak_rss_mib:.2f}", flush=True)

    sent = int(result["sent_per_second"])
    delivered = int(result["deliveries_per_second"])
    passed = (
        int(result["mismatched_pairs"]) == 0
        and abs(rate - sent) <= rate * 0.01
        and abs(sent - delivered) <= rate * 0.002
        and int(result["max_interval_gap"]) <= rate / 10
    )
    print(f"QUALIFIED target={rate} passed={int(passed)}", flush=True)
    return passed


def run(broker_binary, generator_binary, rate, seconds):
    print(f"CASE target={rate} qos=0 pairs=64 batch=512 duration={seconds}", flush=True)
    with tempfile.TemporaryDirectory(prefix="localbro-bench-") as temporary:
        directory = Path(temporary)
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        config = directory / "broker.json"
        config.write_text(json.dumps({
            "language": "en",
            "bind_mode": "LocalOnly",
            "mqtt_port": port,
            "persist_retained": False,
        }))
        control = directory / "control.sock"
        env = dict(os.environ, TOKIO_WORKER_THREADS=str(WORKERS))
        env.pop("STATE_DIRECTORY", None)
        command = [broker_binary, "--headless", "--config", config, "--socket", control]
        with (directory / "broker.log").open("w+") as log:
            try:
                with child(command, cwd=directory, env=env, stdout=log, stderr=log) as broker:
                    wait_for_broker(broker, control, port)
                    return measure(generator_binary, broker, port, rate, seconds, directory)
            except (OSError, RuntimeError):
                log.seek(0)
                if content := log.read().strip():
                    print(content, file=sys.stderr)
                raise


def positive_int(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("expected a positive integer")
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=positive_int, default=180,
                        help="seconds per measured run after warm-up (default: 180)")
    parser.add_argument("--rates", type=positive_int, nargs="+", metavar="MESSAGES_PER_SECOND",
                        help="run just these publish rates, in order; omit for the automatic series")
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("Linux is required to read CPU and RSS from /proc")
    broker, generator = build()
    version = subprocess.check_output([broker, "--lang", "en", "--version"], text=True).strip()
    print(f"{version} | MQTT 5 over TCP loopback | "
          f"{os.cpu_count()} host logical CPUs, {len(os.sched_getaffinity(0))} available", flush=True)

    def run_rate(rate):
        return run(broker, generator, rate, args.seconds)

    if args.rates:
        for rate in args.rates:
            run_rate(rate)
        return

    passed = [rate for rate in (650_000, 800_000, 900_000) if run_rate(rate)]
    if 900_000 in passed:
        next_rate = 1_000_000
    elif 800_000 in passed:
        next_rate = 850_000
    elif not passed:
        next_rate = 500_000
    else:
        next_rate = 750_000
    if run_rate(next_rate):
        passed.append(next_rate)
    for rate in sorted(passed, reverse=True):
        print(f"REPEAT target={rate}", flush=True)
        if run_rate(rate):
            print(f"HIGHEST_REPEATED target={rate}", flush=True)
            return
    print("HIGHEST_REPEATED target=none", flush=True)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        raise SystemExit(130)
    except (OSError, RuntimeError) as error:
        raise SystemExit(f"Benchmark failed: {error}")
