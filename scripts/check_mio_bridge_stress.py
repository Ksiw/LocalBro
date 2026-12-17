"""Stress and edge-case tests for Mio MQTT bridges using real localbro processes."""
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

HOST = "127.0.0.1"


def free_port():
    with socket.socket() as s:
        s.bind((HOST, 0))
        return s.getsockname()[1]


def encode_remaining_length(n):
    out = bytearray()
    while True:
        b = n % 128
        n //= 128
        if n > 0:
            b |= 0x80
        out.append(b)
        if n == 0:
            break
    return bytes(out)


def send_packet(sock, header, body):
    sock.sendall(bytes([header]) + encode_remaining_length(len(body)) + body)


def recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("socket closed")
        buf.extend(chunk)
    return bytes(buf)


def recv_packet(sock):
    header = recv_exact(sock, 1)[0]
    mult = 1
    rem_len = 0
    while True:
        b = recv_exact(sock, 1)[0]
        rem_len += (b & 0x7F) * mult
        if (b & 0x80) == 0:
            break
        mult *= 128
    body = recv_exact(sock, rem_len) if rem_len > 0 else b""
    return header, body


def mqtt_connect(port, client_id, username=None, password=None):
    sock = socket.create_connection((HOST, port), timeout=10)
    flags = 0x02  # Clean Start
    payload = len(client_id).to_bytes(2, "big") + client_id.encode()
    if username is not None:
        flags |= 0x80
        payload += len(username).to_bytes(2, "big") + username.encode()
    if password is not None:
        flags |= 0x40
        payload += len(password).to_bytes(2, "big") + password.encode()
    body = b"\x00\x04MQTT\x04" + bytes([flags]) + b"\x00\x3c" + payload
    send_packet(sock, 0x10, body)
    h, b = recv_packet(sock)
    assert h == 0x20 and b[1] == 0, f"CONNACK failed: {h:#x} {b!r}"
    return sock


def mqtt_subscribe(sock, pid, topic, qos=1):
    body = pid.to_bytes(2, "big") + len(topic).to_bytes(2, "big") + topic.encode() + bytes([qos])
    send_packet(sock, 0x82, body)
    h, b = recv_packet(sock)
    assert h == 0x90 and b[:2] == pid.to_bytes(2, "big"), f"SUBACK failed: {h:#x} {b!r}"


def mqtt_publish_qos1(sock, pid, topic, payload_bytes):
    t = topic.encode()
    body = len(t).to_bytes(2, "big") + t + pid.to_bytes(2, "big") + payload_bytes
    send_packet(sock, 0x32, body)
    while True:
        h, b = recv_packet(sock)
        if h == 0x40 and b == pid.to_bytes(2, "big"):
            return


def parse_publish(header, body):
    qos = (header >> 1) & 0x03
    tlen = int.from_bytes(body[:2], "big")
    topic = body[2:2 + tlen].decode()
    pos = 2 + tlen
    pid = None
    if qos > 0:
        pid = int.from_bytes(body[pos:pos + 2], "big")
        pos += 2
    return qos, topic, pid, body[pos:]


class TcpProxy:
    """Interruptible TCP proxy to simulate bridge disconnects/reconnects."""

    def __init__(self, target_port):
        self.target_port = target_port
        self.listener = socket.socket()
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind((HOST, 0))
        self.listener.listen(8)
        self.listener.settimeout(0.5)
        self.port = self.listener.getsockname()[1]
        self._stop = threading.Event()
        self._drop = threading.Event()
        self._conns = []
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def drop_connections(self):
        self._drop.set()
        with self._lock:
            for c in self._conns:
                try:
                    c.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                try:
                    c.close()
                except OSError:
                    pass
            self._conns.clear()

    def resume(self):
        self._drop.clear()

    def close(self):
        self._stop.set()
        self.drop_connections()
        try:
            self.listener.close()
        except OSError:
            pass
        self._thread.join(timeout=2)

    def _pipe(self, src, dst):
        try:
            while not self._stop.is_set() and not self._drop.is_set():
                data = src.recv(4096)
                if not data:
                    break
                dst.sendall(data)
        except OSError:
            pass
        finally:
            try:
                dst.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def _run(self):
        while not self._stop.is_set():
            try:
                client, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            if self._drop.is_set():
                client.close()
                continue
            try:
                server = socket.create_connection((HOST, self.target_port), timeout=5)
            except OSError:
                client.close()
                continue
            with self._lock:
                self._conns.extend([client, server])
            threading.Thread(target=self._pipe, args=(client, server), daemon=True).start()
            threading.Thread(target=self._pipe, args=(server, client), daemon=True).start()


def start_broker(binary, root, name, cfg):
    bdir = root / name
    bdir.mkdir(parents=True, exist_ok=True)
    cfg_path = bdir / "broker.json"
    cfg_path.write_text(json.dumps(cfg))
    proc = subprocess.Popen(
        [str(binary), "--headless", "--config", str(cfg_path)],
        cwd=bdir,
        env=dict(os.environ, XDG_CONFIG_HOME=str(bdir), XDG_RUNTIME_DIR=str(bdir), HOME=str(bdir)),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    # Wait for port
    port = cfg["mqtt_port"]
    deadline = time.time() + 10
    while time.time() < deadline:
        if proc.poll() is not None:
            out = proc.stdout.read().decode(errors="replace")
            raise RuntimeError(f"Broker {name} exited ({proc.returncode}): {out}")
        try:
            with socket.create_connection((HOST, port), timeout=0.5):
                return proc
        except OSError:
            time.sleep(0.1)
    out = proc.stdout.read().decode(errors="replace") if proc.poll() is not None else ""
    raise RuntimeError(f"Broker {name} failed to start on {port}: {out}")


def stop_broker(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def test_bidirectional_load_and_reconnects(binary, root):
    print("1. Testing bidirectional load with disconnects and reconnects...")
    port_b = free_port()
    proxy = TcpProxy(port_b)
    port_a = free_port()

    proc_b = start_broker(binary, root, "b1", dict(
        bind_mode="LocalOnly", mqtt_port=port_b, require_auth=False, persist_retained=False
    ))
    proc_a = start_broker(binary, root, "a1", dict(
        bind_mode="LocalOnly", mqtt_port=port_a, require_auth=False, persist_retained=False,
        bridge=dict(enabled=True, host=HOST, port=proxy.port,
                    forward_topic="out/#", subscription_topic="in/#", proto="Mqtt311")
    ))
    try:
        sub_b = mqtt_connect(port_b, "sub_b")
        mqtt_subscribe(sub_b, 1, "out/#", qos=1)
        sub_a = mqtt_connect(port_a, "sub_a")
        mqtt_subscribe(sub_a, 1, "in/#", qos=1)

        pub_a = mqtt_connect(port_a, "pub_a")
        pub_b = mqtt_connect(port_b, "pub_b")

        time.sleep(1.0)  # Let bridge connect and subscribe

        total = 300
        received_b = []
        received_a = []
        stop_recv = threading.Event()

        def reader(sock, out_list):
            sock.settimeout(0.5)
            while not stop_recv.is_set():
                try:
                    h, b = recv_packet(sock)
                except socket.timeout:
                    continue
                except OSError:
                    break
                if (h & 0xF0) == 0x30:
                    qos, topic, pid, payload = parse_publish(h, b)
                    if qos == 1 and pid is not None:
                        send_packet(sock, 0x40, pid.to_bytes(2, "big"))
                    out_list.append(int(payload.decode()))

        tb = threading.Thread(target=reader, args=(sub_b, received_b), daemon=True)
        ta = threading.Thread(target=reader, args=(sub_a, received_a), daemon=True)
        tb.start()
        ta.start()

        for i in range(total):
            mqtt_publish_qos1(pub_a, (i % 65000) + 1, "out/data", str(i).encode())
            mqtt_publish_qos1(pub_b, (i % 65000) + 1, "in/data", str(i).encode())
            if i in (75, 150, 225):
                proxy.drop_connections()
                time.sleep(0.3)
                proxy.resume()
                time.sleep(1.5)

        deadline = time.time() + 15
        while time.time() < deadline:
            if len(set(received_b)) >= total and len(set(received_a)) >= total:
                break
            time.sleep(0.2)

        stop_recv.set()
        tb.join(timeout=2)
        ta.join(timeout=2)

        set_b = set(received_b)
        set_a = set(received_a)
        print(f"   outbound {len(received_b)} msgs ({len(set_b)} unique), inbound {len(received_a)} msgs ({len(set_a)} unique)")
        assert len(set_b) == total, f"Outbound missing: got {len(set_b)}/{total}"
        assert len(set_a) == total, f"Inbound missing: got {len(set_a)}/{total}"
    finally:
        proxy.close()
        stop_broker(proc_a)
        stop_broker(proc_b)
        if proc_a.stdout:
            out = proc_a.stdout.read().decode(errors="replace")
            if "0/1200" in out or len(out) > 0:
                print("--- a3 stdout ---")
                print(out[-2000:])


def test_identical_publications_overlapping_filters(binary, root):
    print("2. Testing legitimate identical publications with overlapping filters...")
    port_b = free_port()
    port_a = free_port()
    proc_b = start_broker(binary, root, "b2", dict(
        bind_mode="LocalOnly", mqtt_port=port_b, require_auth=False, persist_retained=False
    ))
    proc_a = start_broker(binary, root, "a2", dict(
        bind_mode="LocalOnly", mqtt_port=port_a, require_auth=False, persist_retained=False,
        bridge=dict(enabled=True, host=HOST, port=port_b,
                    forward_topic="shared/#", subscription_topic="shared/#", proto="Mqtt311")
    ))
    try:
        sub_b = mqtt_connect(port_b, "sub_b2")
        mqtt_subscribe(sub_b, 1, "shared/sensor", qos=1)
        pub_a = mqtt_connect(port_a, "pub_a2")
        time.sleep(1.0)

        for i in range(3):
            mqtt_publish_qos1(pub_a, i + 1, "shared/sensor", b"20.0")
            time.sleep(0.1)

        got = []
        sub_b.settimeout(2.0)
        deadline = time.time() + 3.0
        while time.time() < deadline and len(got) < 3:
            try:
                h, b = recv_packet(sub_b)
                if (h & 0xF0) == 0x30:
                    qos, topic, pid, payload = parse_publish(h, b)
                    if qos == 1 and pid is not None:
                        send_packet(sub_b, 0x40, pid.to_bytes(2, "big"))
                    got.append(payload)
            except socket.timeout:
                break

        print(f"   Received {len(got)}/3 identical publications: {got}")
        assert len(got) == 3, f"Legitimate identical publications suppressed! Got {len(got)}/3"
    finally:
        stop_broker(proc_a)
        stop_broker(proc_b)


def test_queue_overflow_and_order(binary, root):
    print("3. Testing queue overflow (>1024 msgs) and message order...")
    port_b = free_port()
    proxy = TcpProxy(port_b)
    port_a = free_port()
    proc_b = start_broker(binary, root, "b3", dict(
        bind_mode="LocalOnly", mqtt_port=port_b, require_auth=False, persist_retained=False
    ))
    proc_a = start_broker(binary, root, "a3", dict(
        bind_mode="LocalOnly", mqtt_port=port_a, require_auth=False, persist_retained=False,
        bridge=dict(enabled=True, host=HOST, port=proxy.port,
                    forward_topic="ovf/#", subscription_topic="ovf_in/#", proto="Mqtt311")
    ))
    try:
        sub_b = mqtt_connect(port_b, "sub_b3")
        mqtt_subscribe(sub_b, 1, "ovf/#", qos=1)
        pub_a = mqtt_connect(port_a, "pub_a3")

        # Wait for bridge to be active by sending a warmup message
        warmup_ok = False
        sub_b.settimeout(0.5)
        for attempt in range(20):
            mqtt_publish_qos1(pub_a, 65000, "ovf/warmup", b"w")
            try:
                h, b = recv_packet(sub_b)
                if (h & 0xF0) == 0x30:
                    qos, topic, pid, payload = parse_publish(h, b)
                    if qos == 1 and pid is not None:
                        send_packet(sub_b, 0x40, pid.to_bytes(2, "big"))
                    if topic == "ovf/warmup":
                        warmup_ok = True
                        break
            except socket.timeout:
                continue
        assert warmup_ok, "Bridge did not become active for warmup"

        proxy.drop_connections()
        time.sleep(0.3)

        total = 1200
        for i in range(total):
            mqtt_publish_qos1(pub_a, (i % 65000) + 1, "ovf/seq", str(i).encode())

        proxy.resume()

        got = []
        sub_b.settimeout(1.0)
        deadline = time.time() + 20.0
        while time.time() < deadline and len(set(got)) < total:
            try:
                h, b = recv_packet(sub_b)
                if (h & 0xF0) == 0x30:
                    qos, topic, pid, payload = parse_publish(h, b)
                    if qos == 1 and pid is not None:
                        send_packet(sub_b, 0x40, pid.to_bytes(2, "big"))
                    if topic == "ovf/seq":
                        got.append(int(payload.decode()))
            except socket.timeout:
                continue

        unique = set(got)
        print(f"   Received {len(got)} msgs ({len(unique)}/{total} unique)")
        assert len(unique) == total, f"Missing after overflow: {len(unique)}/{total}"
        # Verify order of first appearance
        first_seen = []
        seen = set()
        for x in got:
            if x not in seen:
                seen.add(x)
                first_seen.append(x)
        assert first_seen == list(range(total)), "Order violated after overflow/reconnect!"
        print("   OK: all 1200 messages delivered in exact order")
    finally:
        proxy.close()
        stop_broker(proc_a)
        stop_broker(proc_b)
        if proc_a.stdout:
            out = proc_a.stdout.read().decode(errors="replace")
            if "0/1200" in out or len(out) > 0:
                print("--- a3 stdout ---")
                print(out[-2000:])


def test_acl_denial_and_cyclic_routing(binary, root):
    print("4. Testing ACL denial on remote broker and cyclic routing (A <-> B)...")
    port_b = free_port()
    port_a = free_port()

    proc_b = start_broker(binary, root, "b4", dict(
        bind_mode="LocalOnly", mqtt_port=port_b, require_auth=True, persist_retained=False,
        users=[
            dict(username="bridge_user", password="secret", can_read=True, can_write=False),
            dict(username="client_b", password="secret", can_read=True, can_write=True),
        ],
    ))
    proc_a = start_broker(binary, root, "a4", dict(
        bind_mode="LocalOnly", mqtt_port=port_a, require_auth=False, persist_retained=False,
        bridge=dict(enabled=True, host=HOST, port=port_b,
                    username="bridge_user", password="secret",
                    forward_topic="out/#", subscription_topic="in/#", proto="Mqtt311")
    ))
    try:
        sub_b = mqtt_connect(port_b, "sub_b4", "client_b", "secret")
        mqtt_subscribe(sub_b, 1, "out/#", qos=1)
        pub_b = mqtt_connect(port_b, "pub_b4", "client_b", "secret")

        sub_a = mqtt_connect(port_a, "sub_a4")
        mqtt_subscribe(sub_a, 1, "in/#", qos=1)
        pub_a = mqtt_connect(port_a, "pub_a4")
        time.sleep(1.5)

        # Publish to out/denied (bridge_user has can_write=False on b4)
        mqtt_publish_qos1(pub_a, 1, "out/denied", b"nope")
        # Publish to in/allowed from b4 (bridge_user has can_read=True on b4)
        mqtt_publish_qos1(pub_b, 2, "in/allowed", b"ok")

        got_b = []
        sub_b.settimeout(1.5)
        try:
            while True:
                h, b = recv_packet(sub_b)
                if (h & 0xF0) == 0x30:
                    qos, topic, pid, payload = parse_publish(h, b)
                    if qos == 1 and pid is not None:
                        send_packet(sub_b, 0x40, pid.to_bytes(2, "big"))
                    got_b.append((topic, payload))
        except socket.timeout:
            pass

        got_a = []
        sub_a.settimeout(2.0)
        deadline = time.time() + 5.0
        while time.time() < deadline:
            try:
                h, b = recv_packet(sub_a)
                if (h & 0xF0) == 0x30:
                    qos, topic, pid, payload = parse_publish(h, b)
                    if qos == 1 and pid is not None:
                        send_packet(sub_a, 0x40, pid.to_bytes(2, "big"))
                    got_a.append((topic, payload))
                    if topic == "in/allowed":
                        break
            except socket.timeout:
                break

        assert ("out/denied", b"nope") not in got_b, f"ACL denied topic leaked: {got_b}"
        assert ("in/allowed", b"ok") in got_a, f"Inbound after ACL denial failed: {got_a}"
        print("   OK: ACL denied out/denied without stalling inbound in/allowed")
    finally:
        stop_broker(proc_a)
        stop_broker(proc_b)


if __name__ == "__main__":
    executable = Path(sys.argv[1] if len(sys.argv) > 1 else "target/debug/localbro").resolve()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        test_bidirectional_load_and_reconnects(executable, root)
        test_identical_publications_overlapping_filters(executable, root)
        test_queue_overflow_and_order(executable, root)
        test_acl_denial_and_cyclic_routing(executable, root)
