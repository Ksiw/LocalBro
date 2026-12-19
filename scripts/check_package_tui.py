"""Check that an ordinary `localbro` launch attaches to the system broker."""

import errno
import fcntl
import json
import os
from pathlib import Path
import pty
import re
import select
import struct
import subprocess
import sys
import tempfile
import termios
import time


def check_tui(port: int, error: str = "", command=("localbro",)) -> None:
    terminal_escape = re.compile(rb"\x1b\[[0-?]*[ -/]*[@-~]")
    expected = f"0.0.0.0:{port}".encode()

    with tempfile.TemporaryDirectory(prefix="localbro-package-tui-") as directory:
        Path(directory, "broker.json").write_text(
            json.dumps({"mqtt_port": 1884 if port == 1883 else 1883, "auto_start": False}),
            encoding="utf-8",
        )
        master, slave = pty.openpty()
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 40, 180, 0, 0))
        process = subprocess.Popen(
            command,
            cwd=directory,
            env=dict(os.environ, TERM="xterm-256color"),
            stdin=slave,
            stdout=slave,
            stderr=slave,
        )
        os.close(slave)
        output = b""
        try:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                if not select.select([master], [], [], 0.1)[0]:
                    continue
                try:
                    output += os.read(master, 65536)
                except OSError as error:
                    if error.errno != errno.EIO:
                        raise
                    break
                screen = terminal_escape.sub(b"", output)
                if expected in screen and error.encode() in screen:
                    print(f"Plain localbro attached to the system broker on port {port}.")
                    return
            raise AssertionError(terminal_escape.sub(b"", output).decode(errors="replace"))
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=5)
            os.close(master)


if __name__ == "__main__":
    check_tui(int(sys.argv[1]), *sys.argv[2:])
