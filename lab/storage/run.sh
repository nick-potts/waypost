#!/usr/bin/env bash
# Compare three implementations of the same Node API in an empty network namespace.
set -euo pipefail
cd "$(dirname "$0")/../.."

if [[ ${1:-} == --isolated ]]; then
    d=$2
    for order in 'sql files topics' 'topics files sql' 'files topics sql' 'sql topics files' 'topics sql files' 'files sql topics'; do
        for arm in $order; do
            export POST="$d/post-$arm"
            python3 lab/storage.py
            BATCH_READS=1 python3 lab/owners.py 2 3 10 | jq --unbuffered -c --arg arm "post-$arm" '. + {arm:$arm}'
        done
    done
    exit
fi
d=$(mktemp -d)
trap 'rm -rf "$d"' EXIT
export CARGO_TARGET_DIR="$d/target"
for arm in sql files topics; do
    mkdir "$d/$arm"
    git archive 8875054 | tar -x -C "$d/$arm"
    if [[ $arm != sql ]]; then
        patch --quiet -d "$d/$arm" -p1 <"lab/storage/$arm.patch"
    fi
    cargo build --locked --release --bin post --manifest-path "$d/$arm/Cargo.toml"
    cp "$CARGO_TARGET_DIR/release/post" "$d/post-$arm"
done
sudo -n unshare -n sh -ec 'ip link set lo up; exec runuser -u "$1" -- "$2" --isolated "$3"' \
    sh "$(id -un)" "$PWD/lab/storage/run.sh" "$d"
