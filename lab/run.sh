#!/bin/bash
# Invoked from the Waypost root. Only change loopback inside a fresh namespace.
set -eu
export WAYPOST=target/release/waypost
trial() {
  sudo -n unshare -n sh -ec '
    ip link set lo up
    if [ "$1" -gt 0 ]; then tc qdisc add dev lo root netem delay "${1}ms"; fi
    shift
    exec runuser -u "$1" -- env WAYPOST="$2" python3 lab/scale.py "$3" "$4" "$5" "$6"
  ' sh "$1" "$(id -un)" "$WAYPOST" "${@:2}"
}
for i in {1..5}; do
  trial 0 3 auto 3 50
  trial 0 3 line 3 50
  trial 20 3 line 3 10
done
trial 0 100 auto 100 30
trial 0 1000 auto 8 5
