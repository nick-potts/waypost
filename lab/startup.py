"""An interrupted startup releases the journal and leaves the other listener alone."""
import fcntl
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
    path = owner / "node.sock"
    listener = socket.socket(socket.AF_UNIX)
    listener.bind(str(path))
    listener.listen()
    child = subprocess.Popen([post, "serve", owner, "--attached"], stdin=subprocess.PIPE)
    try:
        deadline = time.monotonic() + 5
        while True:
            assert child.poll() is None and time.monotonic() < deadline
            try:
                with (owner / "owners.lock").open("r+") as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except FileNotFoundError:
                pass
            except BlockingIOError:
                break
            time.sleep(.005)
        child.stdin.close()
        assert child.wait(timeout=1) == 0
        with socket.socket(socket.AF_UNIX) as probe:
            probe.connect(str(path))
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
        listener.close()
        db.close()
    with subprocess.Popen([post, "serve", owner, "--attached"], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE) as restart:
        assert restart.stdout.readline()
        restart.stdin.close()
        assert restart.wait(timeout=2) == 0
        assert not path.exists()
print("Interrupted startup released the journal for an immediate restart")
