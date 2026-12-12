#!/usr/bin/env bash
# Run only in an empty namespace. The development relay speaks plain HTTP.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ $$ != 1 ]]; then
    exec sudo -n timeout 180 unshare --mount --pid --fork --kill-child --mount-proc --net \
        env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin HOME=/tmp POST="${POST:-$PWD/target/debug/post}" \
        bash lab/relay.sh "${IROH_RELAY:-$(command -v iroh-relay)}" "$(id -un)"
fi
[[ -x $1 && -x $POST && $(ip -o link show | wc -l) == 1 ]]
ip link set lo up
iptables -A OUTPUT -p udp -j DROP
mount -t tmpfs tmpfs /run
runuser -u "$2" -- "$1" --dev >/run/relay.log 2>&1 &
relay=$!
for _ in {1..100}; do
    if curl --max-time 1 -s -o /dev/null http://127.0.0.1:3340/; then break; fi
    kill -0 "$relay"
    sleep .1
done
# A literal local address cannot rescue a direct call with UDP blocked.
if runuser -u "$2" -- python3 -B lab/owners.py 2 >/run/direct.log 2>&1; then
    echo "Expected the direct join to fail" >&2
    exit 1
fi
grep -E 'deadline has elapsed|timed out' /run/direct.log
export WAYPOST_RELAY=http://127.0.0.1:3340
runuser -u "$2" -- python3 -B lab/owners.py 2 3
runuser -u "$2" -- python3 -B lab/direct.py 1
iptables -vnL OUTPUT | awk '/DROP/ && $1 > 0 {ok=1;print} END{exit !ok}'
