"""Losing the parent while opening the database must release the endpoint."""
import errno
import socket
import sqlite3
import subprocess
import tempfile
import time
from pathlib import Path

from direct import command, port, post

with tempfile.TemporaryDirectory() as work:
    owner = Path(work) / "owner"
    admin = Path(work) / "admin"
    command("key", admin)
    addr = port()
    invite = command("invite", admin, "a", command("key", owner), addr, "machine")
    (owner / "invite").write_text(invite)
    db = sqlite3.connect(owner / "owners.db")
    db.execute("BEGIN EXCLUSIVE")
    child = subprocess.Popen([post, "serve", owner, "--attached"], stdin=subprocess.PIPE)
    try:
        # Interrupt after binding UDP but before the local socket is ready.
        deadline = time.monotonic() + 5
        while not (owner / "node.sock").exists():
            assert child.poll() is None and time.monotonic() < deadline
            try:
                with socket.socket(type=socket.SOCK_DGRAM) as probe:
                    probe.bind(("127.0.0.1", int(addr.split(":")[1])))
            except OSError as err:
                if err.errno != errno.EADDRINUSE:
                    raise
                break
            time.sleep(.005)
        else:
            raise AssertionError("startup was not blocked")
        child.stdin.close()
        assert child.wait(timeout=1) == 0
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
        db.close()
    with subprocess.Popen([post, "serve", owner, "--attached"], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE) as restart:
        assert restart.stdout.readline()
        restart.stdin.close()
        assert restart.wait(timeout=2) == 0
print("Interrupted startup released the endpoint for an immediate restart")
