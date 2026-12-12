#!/usr/bin/env bash
# Keep the owner benchmark and its deadlines unchanged. A private network
# gives the 100 concurrent processes distinct fixed addresses for this trial.
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build --locked --release --bin post
sudo -n timeout 90 unshare --net --pid --fork --kill-child --mount-proc sh -ec '
    ip link set lo up
    exec runuser -u "$1" -- env BATCH_READS="$2" POST=target/release/post PYTHONPATH=lab python3 - 100
' sh "$(id -un)" "${BATCH_READS:-}" <<'PY'
import direct
import runpy
import resource

# runuser lowers the soft limit. The driver opens 9,900 simultaneous reads.
_, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
resource.setrlimit(resource.RLIMIT_NOFILE, (32768, hard))

ports = iter(range(10000, 10100))
direct.port = lambda: f"127.0.0.1:{next(ports)}"
runpy.run_path("lab/owners.py", run_name="__main__")
PY
