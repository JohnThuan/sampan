#!/usr/bin/env bash
# Turns this machine off instantly, with no clean shutdown, like pulling
# the plug. Only run it on a VM you're willing to lose.
#   sudo ./poweroff.sh yes
set -euo pipefail
[ "${1:-}" = yes ] || { echo "usage: sudo $0 yes"; exit 1; }
sync
echo o >/proc/sysrq-trigger
