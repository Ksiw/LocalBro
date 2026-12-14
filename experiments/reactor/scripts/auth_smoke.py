"""External auth/ACL + authenticated TLS smoke. Requires mosquitto, openssl and libargon2."""
import ctypes
import ctypes.util
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

BIN = str(Path(__file__).resolve().parents[1] / 'target/debug/localbro-reactor-experiment')
VARS = ('LOCALBRO_EXPERIMENTAL_AUTH', 'LOCALBRO_AUTH_PASSWORDS', 'LOCALBRO_AUTH_ACL',
        'LOCALBRO_AUTH_ALLOW_ANONYMOUS', 'LOCALBRO_EXPERIMENTAL_TLS_ANONYMOUS',
        'LOCALBRO_EXPERIMENTAL_TLS_AUTHENTICATED', 'LOCALBRO_TLS_CERT', 'LOCALBRO_TLS_KEY',
        'LOCALBRO_TLS_BIND', 'LOCALBRO_TLS_CLIENT_CA', 'LOCALBRO_TLS_REQUIRE_CLIENT_CERT',
        'LOCALBRO_EXPERIMENTAL_QOS2_INBOUND')
BASE = {key: value for key, value in os.environ.items() if key not in VARS}


def hash_password(password):
    library = ctypes.util.find_library('argon2')
    if not library:
        raise RuntimeError('libargon2 is required for the external authentication smoke test')
    argon = ctypes.CDLL(library)
    fn = argon.argon2id_hash_encoded
    fn.argtypes = [ctypes.c_uint32, ctypes.c_uint32, ctypes.c_uint32,
                   ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t,
                   ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t]
    fn.restype = ctypes.c_int
    salt = os.urandom(16)
    encoded = ctypes.create_string_buffer(256)
    code = fn(2, 19456, 1, password, len(password), salt, len(salt), 32, encoded, len(encoded))
    if code != 0:
        raise RuntimeError(f'argon2id_hash_encoded failed: {code}')
    return encoded.value.decode()


def mosq(program, port, *args):
    return [program, '-h', '127.0.0.1', '-p', str(port), '-V', 'mqttv311', *args]


with tempfile.TemporaryDirectory(prefix='localbro-auth-smoke-') as temp:
    root = Path(temp)
    cert, key = root / 'cert.pem', root / 'key.pem'
    subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
                    '-keyout', str(key), '-out', str(cert), '-days', '1', '-subj', '/CN=localhost',
                    '-addext', 'subjectAltName=IP:127.0.0.1'], check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    (root / 'passwords.txt').write_text('alice:' + hash_password(b'test-password') + '\n')
    (root / 'acl.txt').write_text('user alice topic allowed/# permission readwrite\n')
    env = dict(BASE, LOCALBRO_EXPERIMENTAL_AUTH='1', LOCALBRO_AUTH_PASSWORDS=str(root / 'passwords.txt'),
               LOCALBRO_AUTH_ACL=str(root / 'acl.txt'), LOCALBRO_EXPERIMENTAL_TLS_AUTHENTICATED='1',
               LOCALBRO_TLS_CERT=str(cert), LOCALBRO_TLS_KEY=str(key), LOCALBRO_TLS_BIND='127.0.0.1:0')
    broker = subprocess.Popen([BIN, '127.0.0.1:0', '2'], env=env, stdout=subprocess.DEVNULL,
                              stderr=subprocess.PIPE, text=True)
    subscribers = []
    try:
        plain_line = broker.stderr.readline()
        tls_line = broker.stderr.readline()
        plain = re.search(r'on 127\.0\.0\.1:(\d+),', plain_line)
        tls = re.search(r'on 127\.0\.0\.1:(\d+);', tls_line)
        assert plain and tls, (plain_line, tls_line)
        plain, tls = plain.group(1), tls.group(1)
        credentials = ['-u', 'alice', '-P', 'test-password']
        invalid = subprocess.run(mosq('mosquitto_pub', plain, '-q', '1', '-t', 'allowed/test',
                                     '-m', 'invalid', '-u', 'alice', '-P', 'wrong'),
                                 capture_output=True, text=True, timeout=10)
        assert invalid.returncode != 0, 'invalid credentials were accepted'
        sub = subprocess.Popen(mosq('mosquitto_sub', plain, '-q', '1', '-t', 'allowed/test',
                                    '-C', '1', '-W', '10', *credentials),
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        subscribers.append(sub)
        time.sleep(.8)
        valid = subprocess.run(mosq('mosquitto_pub', plain, '-q', '1', '-t', 'allowed/test',
                                   '-m', 'plain-authorized', *credentials),
                               capture_output=True, text=True, timeout=10)
        assert valid.returncode == 0, (valid.stdout, valid.stderr)
        out, err = sub.communicate(timeout=10)
        assert sub.returncode == 0 and out.strip() == 'plain-authorized', (out, err)
        denied = subprocess.run(mosq('mosquitto_pub', plain, '-q', '1', '-t', 'blocked/test',
                                    '-m', 'denied', *credentials), capture_output=True, text=True, timeout=10)
        assert denied.returncode != 0, 'ACL denied publish was acknowledged'
        print('mosquitto username/password, ACL allow and deny: PASS', flush=True)

        tls_args = ['--cafile', str(cert), *credentials]
        sub = subprocess.Popen(mosq('mosquitto_sub', tls, '-q', '1', '-t', 'allowed/tls',
                                    '-C', '1', '-W', '10', *tls_args),
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        subscribers.append(sub)
        time.sleep(.8)
        valid = subprocess.run(mosq('mosquitto_pub', tls, '-q', '1', '-t', 'allowed/tls',
                                   '-m', 'tls-authorized', *tls_args), capture_output=True, text=True, timeout=10)
        assert valid.returncode == 0, (valid.stdout, valid.stderr)
        out, err = sub.communicate(timeout=10)
        assert sub.returncode == 0 and out.strip() == 'tls-authorized', (out, err)
        print('mosquitto authenticated TLS and ACL: PASS', flush=True)
    finally:
        for sub in subscribers:
            if sub.poll() is None:
                sub.kill()
                sub.wait()
        broker.terminate()
        broker.wait(timeout=5)
