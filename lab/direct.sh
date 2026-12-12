#!/bin/sh
set -eu
# Pass the post binary from commit 6392717 as the first argument.
checked=$(realpath "$1")
direct=$(realpath target/debug/post)
out=$(mktemp -d)
echo "$out"
for i in 1 2 3 4 5; do
 for network in local delay; do
  for variant in checked direct; do
   binary=$direct
   if [ "$variant" = checked ]; then binary=$checked; fi
   sudo -n unshare -n sh -ec '
    ip link set lo up
    if [ "$1" = delay ]; then tc qdisc add dev lo root netem delay 10ms loss 0.1%; fi
    exec runuser -u "$2" -- env POST="$3" python3 lab/direct.py 1
   ' sh "$network" "$(id -un)" "$binary" >> "$out/$network-$variant.jsonl"
  done
 done
done
