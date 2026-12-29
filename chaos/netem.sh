#!/usr/bin/env bash
# Adds delay and packet loss to everything this machine sends, SSH included,
# then removes it.
#   sudo ./netem.sh <delay> <loss> [seconds]     e.g. 200ms 5% 60
set -euo pipefail
delay=${1:?usage: sudo $0 <delay> <loss> [seconds]}
loss=${2:?usage: sudo $0 <delay> <loss> [seconds]}
secs=${3:-60}
dev=$(ip route show default | awk '{print $5; exit}')

trap 'tc qdisc del dev "$dev" root; echo "$(date +%T) back to normal"' EXIT
tc qdisc add dev "$dev" root netem delay "$delay" 20ms loss "$loss"
echo "$(date +%T) $dev: delay $delay, loss $loss for ${secs}s"
sleep "$secs"
