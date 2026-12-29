#!/usr/bin/env bash
# Cuts this machine off from another one, then heals it.
#   sudo ./partition.sh <ip> [seconds]
set -euo pipefail
ip=${1:?usage: sudo $0 <ip> [seconds]}
secs=${2:-30}

heal() {
  iptables -D OUTPUT -d "$ip" -j DROP 2>/dev/null || true
  iptables -D INPUT -s "$ip" -j DROP 2>/dev/null || true
  echo "$(date +%T) healed"
}
trap heal EXIT
iptables -I OUTPUT -d "$ip" -j DROP
iptables -I INPUT -s "$ip" -j DROP
echo "$(date +%T) cut off from $ip for ${secs}s"
sleep "$secs"
