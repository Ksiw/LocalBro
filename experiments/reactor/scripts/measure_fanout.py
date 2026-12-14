"""Read actual delivery rates during publication, excluding startup and drain."""
import argparse
import json
import re
import statistics
import subprocess
import time

def main():
    p = argparse.ArgumentParser()
    p.add_argument("host")
    p.add_argument("build")
    p.add_argument("--port", type=int, default=22884)
    p.add_argument("--generator", default="../../../mqtt_bench_rs/target/release/mqtt_bench_rs")
    p.add_argument("--count", type=int, default=128)
    args = p.parse_args()
    for q in range(3):
        common = ["--host", args.host, "-p", str(args.port), "-V", "5", "-t", "a/f",
                  "-q", str(q), "-b", "32", "-F", "64", "-s", "7"]
        sub = subprocess.Popen([args.generator, "sub", *common, "-c", str(args.count),
                                "-w", "4", "-d", "18"], stdout=subprocess.PIPE, text=True)
        try:
            time.sleep(2)
            pub = subprocess.check_output([args.generator, "pub", *common, "-c", "1", "-w", "1",
                                           "-d", "8", "--json"], timeout=18, text=True)
            sender = json.loads(pub.strip().splitlines()[-1])
            log = sub.communicate(timeout=20)[0]
            assert sub.returncode == 0 and sender["conn_ok"] == 1
            assert f"conn_ok={args.count} conn_err=0" in log, log
            samples = [(int(t), int(n)) for t, n in re.findall(
                r"\[\s*(\d+)s\] conn=\d+/\d+ recv=(\d+)/s", log)]
            # Seconds 4 through 9 are wholly inside the active period.
            active = [n for t, n in samples if 4 <= t <= 9]
            assert len(active) == 6 and min(active) > 0, log
            total = int(re.search(r"recv_total=(\d+)", log)[1])
            print(json.dumps(dict(build=args.build, n=args.count, qos=q, samples=samples,
                                  median=statistics.median(active), published=sender["pub_msgs"],
                                  received=total, gap=sender["pub_msgs"]*args.count-total)), flush=True)
        finally:
            if sub.poll() is None:
                sub.kill()
                sub.wait()

if __name__ == "__main__":
    main()
