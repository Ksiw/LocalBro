"""Opt-in TLS interprocess checks. Requires openssl and a security-preparation build."""
import os
from pathlib import Path
import re
import socket
import ssl
import subprocess
import tempfile
import threading
import time

BIN = str(Path(__file__).resolve().parents[1] / 'target/debug/localbro-reactor-experiment')
TLS_VARS = ('LOCALBRO_EXPERIMENTAL_AUTH', 'LOCALBRO_AUTH_PASSWORDS', 'LOCALBRO_AUTH_ACL', 'LOCALBRO_AUTH_ALLOW_ANONYMOUS', 'LOCALBRO_EXPERIMENTAL_TLS_ANONYMOUS', 'LOCALBRO_EXPERIMENTAL_TLS_AUTHENTICATED', 'LOCALBRO_TLS_CERT', 'LOCALBRO_TLS_KEY',
            'LOCALBRO_TLS_BIND', 'LOCALBRO_TLS_CLIENT_CA', 'LOCALBRO_TLS_REQUIRE_CLIENT_CERT')
BASE_ENV = {key: value for key, value in os.environ.items() if key not in TLS_VARS}
CONNECT = b'\x10\x0c\x00\x04MQTT\x04\x02\x00\x00\x00\x00'


def packet(stream):
    first = stream.recv(1)
    if not first:
        raise EOFError('empty MQTT packet')
    encoded = bytearray()
    length = 0
    multiplier = 1
    while True:
        byte = stream.recv(1)
        if not byte:
            raise EOFError('truncated length')
        encoded += byte
        length += (byte[0] & 127) * multiplier
        multiplier *= 128
        if byte[0] & 128 == 0:
            break
        assert len(encoded) < 4
    body = bytearray()
    while len(body) < length:
        chunk = stream.recv(length - len(body))
        if not chunk:
            raise EOFError('truncated body')
        body.extend(chunk)
    return first + encoded + body


def make_publish(payload):
    body = b'\x00\x03a/b\x00\x01' + payload
    length = len(body)
    out = bytearray([0x32])
    while True:
        byte = length % 128
        length //= 128
        out.append(byte | (128 if length else 0))
        if not length:
            return bytes(out) + body


def env_for(cert, key, **extra):
    return dict(BASE_ENV, LOCALBRO_EXPERIMENTAL_TLS_ANONYMOUS='1',
                LOCALBRO_TLS_CERT=cert, LOCALBRO_TLS_KEY=key,
                LOCALBRO_TLS_BIND='127.0.0.1:0', **extra)


def start(env):
    broker = subprocess.Popen([BIN, '127.0.0.1:0', '2'], env=env,
                              stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    plain = broker.stderr.readline()
    tls = broker.stderr.readline()
    match = re.search(r'on 127\.0\.0\.1:(\d+)', tls)
    if not match:
        broker.terminate()
        broker.wait(timeout=5)
        raise AssertionError((plain, tls))
    return broker, int(match.group(1))


def connect(port, context):
    raw = socket.create_connection(('127.0.0.1', port), timeout=3)
    stream = context.wrap_socket(raw, server_hostname='127.0.0.1')
    stream.settimeout(5)
    stream.sendall(CONNECT)
    assert packet(stream) == b'\x20\x02\x00\x00'
    return stream


def stop(broker):
    broker.terminate()
    broker.wait(timeout=5)
    assert broker.returncode == 0


with tempfile.TemporaryDirectory(prefix='localbro-tls-test-') as temp:
    cert = str(Path(temp) / 'cert.pem')
    key = str(Path(temp) / 'key.pem')
    other_cert = str(Path(temp) / 'other-cert.pem')
    other_key = str(Path(temp) / 'other-key.pem')
    for c, k in ((cert, key), (other_cert, other_key)):
        subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
                        '-keyout', k, '-out', c, '-days', '1', '-subj', '/CN=localhost',
                        '-addext', 'subjectAltName=IP:127.0.0.1'], check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    client_key = str(Path(temp) / 'client-key.pem')
    client_csr = str(Path(temp) / 'client.csr')
    client_cert = str(Path(temp) / 'client-cert.pem')
    extensions = Path(temp) / 'client.ext'
    extensions.write_text('basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=clientAuth\n')
    subprocess.run(['openssl', 'req', '-new', '-newkey', 'rsa:2048', '-nodes', '-keyout', client_key,
                    '-out', client_csr, '-subj', '/CN=client'], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(['openssl', 'x509', '-req', '-in', client_csr, '-CA', cert, '-CAkey', key,
                    '-CAcreateserial', '-out', client_cert, '-days', '1', '-extfile', str(extensions)],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    bad = dict(BASE_ENV, LOCALBRO_TLS_CERT=cert, LOCALBRO_TLS_KEY=key)
    result = subprocess.run([BIN, '127.0.0.1:0', '2'], env=bad, capture_output=True, text=True, timeout=5)
    assert result.returncode != 0, 'TLS must require explicit anonymous opt-in'
    bad = env_for(cert, key, LOCALBRO_TLS_REQUIRE_CLIENT_CERT='1')
    result = subprocess.run([BIN, '127.0.0.1:0', '2'], env=bad, capture_output=True, text=True, timeout=5)
    assert result.returncode != 0, 'mTLS must reject missing CA'
    bad = env_for(cert, other_key)
    result = subprocess.run([BIN, '127.0.0.1:0', '2'], env=bad, capture_output=True, text=True, timeout=5)
    assert result.returncode != 0, 'mismatched certificate and key must fail startup'
    bad = env_for(cert, str(Path(temp) / 'missing-key.pem'))
    result = subprocess.run([BIN, '127.0.0.1:0', '2'], env=bad, capture_output=True, text=True, timeout=5)
    assert result.returncode != 0, 'invalid key must fail startup'
    print('TLS invalid configuration fails closed: PASS', flush=True)

    broker, port = start(env_for(cert, key))
    try:
        trusted = ssl.create_default_context(cafile=cert)
        trusted.set_alpn_protocols(['mqtt'])
        untrusted = ssl.create_default_context(cafile=other_cert)
        try:
            connect(port, untrusted)
            raise AssertionError('untrusted server certificate accepted')
        except ssl.SSLError:
            pass
        with socket.create_connection(('127.0.0.1', port), timeout=3) as raw:
            raw.settimeout(3)
            raw.sendall(CONNECT)
            try:
                reply = raw.recv(4)
                assert reply != b'\x20\x02\x00\x00', 'plaintext was accepted by TLS listener'
            except (ConnectionResetError, BrokenPipeError):
                pass
        with connect(port, trusted) as subscriber, connect(port, trusted) as publisher:
            assert subscriber.selected_alpn_protocol() == 'mqtt'
            subscriber.sendall(b'\x82\x08\x00\x01\x00\x03a/b\x01')
            assert packet(subscriber) == b'\x90\x03\x00\x01\x01'
            payload = bytes(range(256)) * 400
            publisher.sendall(make_publish(payload))
            assert packet(publisher) == b'\x40\x02\x00\x01'
            delivered = packet(subscriber)
            assert delivered[-len(payload):] == payload
            assert (delivered[0] >> 1) & 3 == 1
        print('TLS verification, plaintext rejection, 102400-byte QoS 1: PASS', flush=True)

        # Fragment each client TLS record into byte-sized writes through a local
        # TCP proxy, including the initial handshake and later MQTT frames.
        listen = socket.socket()
        listen.bind(('127.0.0.1', 0)); listen.listen(1)
        proxy_port = listen.getsockname()[1]
        def proxy():
            incoming, _ = listen.accept()
            outgoing = socket.create_connection(('127.0.0.1', port), timeout=5)
            def forward(src, dst, fragment):
                try:
                    while True:
                        data = src.recv(8192)
                        if not data: break
                        if fragment:
                            for byte in data: dst.sendall(bytes([byte]))
                        else: dst.sendall(data)
                except OSError: pass
                finally:
                    try: dst.shutdown(socket.SHUT_WR)
                    except OSError: pass
            first = threading.Thread(target=forward, args=(incoming,outgoing,True), daemon=True)
            second = threading.Thread(target=forward, args=(outgoing,incoming,False), daemon=True)
            first.start(); second.start(); first.join(); second.join()
            incoming.close(); outgoing.close(); listen.close()
        thread = threading.Thread(target=proxy, daemon=True); thread.start()
        with connect(proxy_port, trusted) as client:
            client.sendall(b'\xc0\x00')
            assert packet(client) == b'\xd0\x00'
        thread.join(timeout=5); assert not thread.is_alive()
        print('byte-fragmented TLS handshake and MQTT frames: PASS', flush=True)

        # Keep a QoS 1 subscriber from reading while several TLS records are
        # written; then drain and compare every payload and packet ID.
        raw = socket.socket()
        raw.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32768)
        raw.settimeout(5); raw.connect(('127.0.0.1', port))
        slow = trusted.wrap_socket(raw, server_hostname='127.0.0.1')
        slow.settimeout(10); slow.sendall(CONNECT); assert packet(slow) == b'\x20\x02\x00\x00'
        slow.sendall(b'\x82\x08\x00\x01\x00\x03a/b\x01'); assert packet(slow) == b'\x90\x03\x00\x01\x01'
        with connect(port, trusted) as publisher:
            payload = bytes(range(256)) * 2048
            for _ in range(3):
                publisher.sendall(make_publish(payload))
                assert packet(publisher) == b'\x40\x02\x00\x01'
            time.sleep(.25)
            slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1048576)
            ids = []
            for _ in range(3):
                delivered = packet(slow)
                assert delivered[-len(payload):] == payload
                # Remaining Length occupies three bytes for this payload.
                ids.append(delivered[9:11])
                slow.sendall(b'\x40\x02' + ids[-1])
            assert len(set(ids)) == 3
        slow.close()
        print('TLS slow-reader backpressure, three 512 KiB messages: PASS', flush=True)
    finally:
        stop(broker)

    broker, port = start(env_for(cert, key, LOCALBRO_TLS_CLIENT_CA=cert,
                                 LOCALBRO_TLS_REQUIRE_CLIENT_CERT='1'))
    try:
        context = ssl.create_default_context(cafile=cert)
        try:
            connect(port, context)
            raise AssertionError('mTLS allowed missing client certificate')
        except (ssl.SSLError, ConnectionResetError, EOFError):
            pass
        wrong = ssl.create_default_context(cafile=cert)
        wrong.load_cert_chain(other_cert, other_key)
        try:
            connect(port, wrong)
            raise AssertionError('mTLS accepted untrusted client certificate')
        except (ssl.SSLError, ConnectionResetError, EOFError):
            pass
        context.load_cert_chain(client_cert, client_key)
        with connect(port, context) as client:
            client.sendall(b'\xc0\x00')
            assert packet(client) == b'\xd0\x00'
        print('mTLS rejects missing certificate, accepts trusted client: PASS', flush=True)
    finally:
        stop(broker)
