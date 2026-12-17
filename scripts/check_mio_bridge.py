"""Exercise both bridge directions on loopback with a password-protected LocalBro."""
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile

HOST = "127.0.0.1"


def send(sock, header, body):
    assert len(body) < 128
    sock.sendall(bytes([header, len(body)]) + body)


def receive(sock, header):
    prefix = sock.recv(2, socket.MSG_WAITALL)
    assert len(prefix) == 2 and prefix[0] == header, (header, prefix)
    return sock.recv(prefix[1], socket.MSG_WAITALL)


def check(remote, port):
    remote.settimeout(6)
    request = receive(remote, 0x10)
    assert request[7] & 0xc0 == 0, "local credentials leaked to remote"
    send(remote, 0x20, bytes(2))
    subscription = receive(remote, 0x82)
    assert subscription[2:] == b"\0\x02in\x01"
    send(remote, 0x90, subscription[:2] + b"\x01")
    with socket.create_connection((HOST, port), timeout=6) as local:
        send(local, 0x10, b"\0\x04MQTT\x04\xc2\0\0\0\x01s\0\x03dev\0\x04test")
        assert receive(local, 0x20) == bytes(2)
        send(local, 0x82, b"\0\x01\0\x02in\0")
        assert receive(local, 0x90) == b"\0\x01\0"
        send(remote, 0x32, b"\0\x02in\0\x01x")
        assert receive(remote, 0x40) == b"\0\x01"
        assert receive(local, 0x30) == b"\0\x02inx"
        send(local, 0x32, b"\0\x03out\0\x02y")
        assert receive(local, 0x40) == b"\0\x02"
        packet = receive(remote, 0x32)
        assert packet[:5] == b"\0\x03out" and packet[7:] == b"y"
        send(remote, 0x40, packet[5:7])


def run(binary, root):
    with socket.socket() as listener, socket.socket() as reserve:
        listener.bind((HOST, 0))
        listener.listen()
        listener.settimeout(15)
        reserve.bind((HOST, 0))
        port = reserve.getsockname()[1]
        config = root / "broker.json"
        config.write_text(json.dumps(dict(
            bind_mode="LocalOnly", mqtt_port=port, require_auth=True, persist_retained=False,
            users=[dict(username="dev", password="test")],
            bridge=dict(enabled=True, host=HOST, port=listener.getsockname()[1],
                        forward_topic="out", subscription_topic="in", proto="Mqtt311"))))
        reserve.close()
        proc = subprocess.Popen([binary, "--headless", "--config", config], cwd=root,
                                env=dict(os.environ, XDG_CONFIG_HOME=str(root), HOME=str(root)))
        try:
            with listener.accept()[0] as remote:
                check(remote, port)
                proc.send_signal(signal.SIGTERM)
                assert proc.wait(timeout=8) == 0
            print("Authenticated local bridge, inbound and outbound QoS 1, shutdown OK")
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()


if __name__ == "__main__":
    executable = Path(sys.argv[1] if len(sys.argv) > 1 else "target/debug/localbro").resolve()
    with tempfile.TemporaryDirectory() as tmp:
        run(executable, Path(tmp))
