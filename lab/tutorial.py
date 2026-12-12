"""A Go writer and two embedded Rust readers. Run from the repository root."""

from contextlib import ExitStack
from pathlib import Path
import json, socket, subprocess, tempfile, time

with tempfile.TemporaryDirectory() as work, ExitStack() as stack:
    root = Path(work)
    members = {}
    for name in ["cli", "east", "west"]:
        key = subprocess.check_output(
            ["target/debug/waypost", "init", root / name], text=True
        )
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.bind(("127.0.0.1", 0))
            members[name] = dict(
                key=key.strip(),
                addr=f"127.0.0.1:{sock.getsockname()[1]}",
                topics=["banner"],
            )
    for name in members:
        directory = root / name
        config = dict(name=name, members=members, writers={"banner": "cli"})
        (directory / "network.json").write_text(json.dumps(config))
        cmd = (
            ["target/debug/waypost", "serve"]
            if name == "cli"
            else ["target/debug/examples/reader"]
        )
        proc = subprocess.Popen([*cmd, directory])
        stack.callback(proc.wait)
        stack.callback(proc.kill)
    path = root / "cli/node.sock"
    end = time.monotonic() + 5
    while not path.exists():
        if time.monotonic() > end:
            raise TimeoutError("writer did not start")
        time.sleep(0.01)
    subprocess.run(["go", "run", "./example", path], cwd="go", check=True)
    for name in ["east", "west"]:
        assert (root / name / "banner.txt").read_text() == "Open for business"
