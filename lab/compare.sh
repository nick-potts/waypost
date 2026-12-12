#!/bin/bash
set -euo pipefail
out=$(realpath -m "${1:?pass an empty output directory}")
mkdir -p "$out"
previous=$(mktemp -d)
trap 'rm -rf "$previous"' EXIT
git archive 19bcc8c | tar -x -C "$previous"
export CARGO_TARGET_DIR="$PWD/target"
cargo build --locked --release --no-default-features --manifest-path "$previous/Cargo.toml" --bin post
cp target/release/post "$previous/post"
cargo build --locked --release --bin post
for trial in 1 2 3 4 5; do
 for delay in 0 10 50 125; do
  for variant in streams owners; do
   binary=$PWD/target/release/post
   if [ "$variant" = streams ]; then binary=$previous/post; fi
   file="$out/$trial-$delay-$variant"
   [[ -f $file.jsonl ]] && continue
   sudo -n unshare -n sh -ec '
    ip link set lo up
    if [ "$1" -gt 0 ]; then tc qdisc add dev lo root netem delay "${1}ms" loss 0.1%; fi
    exec runuser -u "$2" -- env POST="$3" python3 lab/direct.py 1
   ' sh "$delay" "$(id -un)" "$binary" > "$file.tmp" 2>"$file.err" && mv "$file.tmp" "$file.jsonl" || echo "failed $file"
  done
 done
done
test "$(find "$out" -name '*.jsonl'|wc -l)" = 40
