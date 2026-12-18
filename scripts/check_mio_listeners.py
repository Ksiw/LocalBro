"""Smoke-test a built LocalBro on loopback with an ephemeral certificate."""
import json
import os
from pathlib import Path
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack

HOST = "127.0.0.1"
CONNECT = b"\x10\x0d\0\x04MQTT\x04\x02\0\0\0\x01"


def check(sock, websocket, client):
    sock.settimeout(5)
    stream = sock.makefile("rb")
    with stream:
        if websocket:
            sock.sendall(b"GET /mqtt HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n"
                         b"Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"
                         b"Sec-WebSocket-Protocol: mqtt\r\n"
                         b"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n")
            assert stream.readline().startswith(b"HTTP/1.1 101")
            while (line := stream.readline()) != b"\r\n":
                assert line, "incomplete handshake"
        for data, expected in [(CONNECT + bytes([client]), b"\x20\x02\0\0"), (b"\xc0\0", b"\xd0\0")]:
            if websocket:
                mask = os.urandom(4)
                data = bytes([130, 128 + len(data)]) + mask + bytes(
                    b ^ mask[i % 4] for i, b in enumerate(data))
                expected = bytes([130, len(expected)]) + expected
            sock.sendall(data)
            actual = stream.read(len(expected))
            assert actual == expected, (client, actual, expected)


def run(binary, root, ws, mtls=False):
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(4)]
        for sock in sockets:
            sock.bind((HOST, 0))
        ports = [s.getsockname()[1] for s in sockets]
    cfg = root / "broker.json"
    cert = root / "cert.pem"
    cfg.write_text(json.dumps(dict(
        bind_mode="LocalOnly", mqtt_port=ports[0], websocket_enabled=ws,
        websocket_port=ports[1], websocket_tls_enabled=True, websocket_tls_port=ports[3],
        tls=dict(enabled=True, port=ports[2], certfile=str(cert), keyfile=str(root / "key.pem"),
                 cacertfile=str(cert), verify_peer=mtls, fail_if_no_peer_cert=mtls),
        persist_retained=False, require_auth=False, users=[])))
    ctx = ssl.create_default_context(cafile=str(cert))
    if mtls:
        ctx.load_cert_chain(root / "client.pem", root / "client.key")
    with ExitStack() as peers:
        proc = subprocess.Popen([binary, "--headless", "--config", cfg], cwd=root,
                                env=dict(os.environ, XDG_CONFIG_HOME=str(root), HOME=str(root)))
        try:
            for _ in range(100):
                assert proc.poll() is None, "broker exited during startup"
                try:
                    tcp = socket.create_connection((HOST, ports[0]), timeout=2)
                    break
                except ConnectionRefusedError:
                    time.sleep(.05)
            else:
                raise TimeoutError("TCP listener")
            check(peers.enter_context(tcp), False, 65)
            for i in ([1, 2, 3] if ws else [2, 3]):
                sock = peers.enter_context(socket.create_connection((HOST, ports[i]), timeout=5))
                if i >= 2:
                    sock = peers.enter_context(ctx.wrap_socket(sock, server_hostname="localhost"))
                check(sock, i in (1, 3), 65 + i)
            if mtls:
                for port in [ports[2], ports[3]]:
                    anonymous = ssl.create_default_context(cafile=str(cert))
                    with socket.create_connection((HOST, port), timeout=3) as raw:
                        try:
                            with anonymous.wrap_socket(raw, server_hostname="localhost") as tls:
                                tls.sendall(CONNECT + b"X" if port == ports[2] else b"GET /mqtt HTTP/1.1\r\n")
                                assert not tls.recv(1), "missing client certificate accepted"
                        except (ssl.SSLError, ConnectionResetError, BrokenPipeError):
                            pass
            # Stop while both TLS and WebSocket upgrade are incomplete.
            peers.enter_context(socket.create_connection((HOST, ports[2]), timeout=2))
            if ws:
                pending = peers.enter_context(socket.create_connection((HOST, ports[1]), timeout=2))
                pending.sendall(b"GET /mqtt HTTP/1.1\r\n")
            proc.send_signal(signal.SIGTERM)
            assert proc.wait(timeout=8) == 0
            print(f"WS enabled={ws}, mTLS={mtls}, TCP/TLS/WSS and shutdown OK")
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()


if __name__ == "__main__":
    executable = Path(sys.argv[1] if len(sys.argv) > 1 else "target/debug/localbro").resolve()
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                        "-keyout", "key.pem", "-out", "cert.pem", "-days", "1",
                        "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost"],
                       cwd=tmp, check=True, stderr=subprocess.PIPE)
        subprocess.run(["openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes",
                        "-keyout", "client.key", "-out", "client.csr", "-subj", "/CN=localbro-test"],
                       cwd=tmp, check=True, stderr=subprocess.PIPE)
        (Path(tmp) / "client.ext").write_text(
            "basicConstraints=critical,CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=clientAuth\n")
        subprocess.run(["openssl", "x509", "-extfile", "client.ext", "-req", "-in", "client.csr", "-CA", "cert.pem",
                        "-CAkey", "key.pem", "-CAcreateserial", "-out", "client.pem", "-days", "1"],
                       cwd=tmp, check=True, stderr=subprocess.PIPE)
        for enabled, mtls in [(True, False), (False, False), (True, True)]:
            run(executable, Path(tmp), enabled, mtls)
