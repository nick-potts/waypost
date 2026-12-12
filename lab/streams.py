"""One shared reader follows two environments. Operators control only their own."""

from pathlib import Path
import tempfile, subprocess as sp, socket, time, select, shutil

post = Path("target/debug/post").resolve()
go = post.parent / "streams"
rust = post.parent / "examples/streams"


def start(*args):
    p = sp.Popen(args, stdout=sp.PIPE, stdin=sp.PIPE, text=True)
    ps.append(p)
    return p


def run(*args, body=""):
    return sp.check_output(args, text=True, input=body, timeout=8).strip()


def line(proc, expected):
    assert select.select([proc.stdout], [], [], 8)[0], expected
    value = proc.stdout.readline().strip()
    assert value == expected, (value, expected)


def wait(path):
    for _ in range(500):
        if path.exists():
            return
        time.sleep(0.01)
    raise TimeoutError(path)


ps = []
with tempfile.TemporaryDirectory() as root:
    try:
        shared = Path(root) / "shared"
        shared_key = run(post, "key", shared)
        for env in ["prod", "stage"]:
            d = Path(root) / env
            admin, host, reader = [d / x for x in ["admin", "host", "reader"]]
            admin_key = run(post, "key", admin)
            key = run(post, "key", host)
            reader.mkdir()
            shutil.copy(shared / "key", reader / "key")
            with socket.socket(type=socket.SOCK_DGRAM) as sock:
                sock.bind(("127.0.0.1", 0))
                addr = "127.0.0.1:" + str(sock.getsockname()[1])
            invite = run(
                post,
                "invite",
                admin,
                env,
                key,
                addr,
                "machine",
                "shared",
                shared_key,
                "127.0.0.1:0",
                "reader",
            )
            (host / "invite").write_text(invite)
            start(go, host, "host", env)
            wait(host / "operator.sock")
            start(post, "serve", host)
            run(post, "join", reader, admin_key, key, addr)
            start(post, "visit", reader, env)
            wait(reader / "dial.sock")
            watcher = start(go, reader, env, "watch")
            line(watcher, env)
            assert run(rust, reader, env, env, "session", body="bad\n") == ""
            assert (
                run(rust, admin, env, env, "session", body="green\n")
                == "installed green"
            )
            line(watcher, "green")
            assert run(go, reader, env, "inspect") == "green"
            start(post, "visit", admin, env)
            wait(admin / "dial.sock")
            watcher = start(rust, reader, env, env, "watch")
            line(watcher, "green")
            assert (
                run(go, admin, env, "session", body=env + "-2\n")
                == "installed " + env + "-2"
            )
            line(watcher, env + "-2")
        assert run(go, Path(root) / "prod/reader", "prod", "inspect") == "prod-2"
        print(
            "Both readers followed both owners. Shared reader could inspect but could not publish."
        )
    finally:
        for p in ps:
            p.kill()
            p.wait()
