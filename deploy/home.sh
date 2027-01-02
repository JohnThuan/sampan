#!/usr/bin/env bash
# Runs Sampan on this machine and keeps it running in the background: one
# control plane, three nodes and a load balancer on http://localhost:8080.
# Needs Linux or WSL2 with Docker.
#
#   ./home.sh up          start everything
#   ./home.sh status      show nodes and tasks
#   ./home.sh kill B      pull the plug on node A, B or C
#   ./home.sh start B     bring it back
#   ./home.sh logs        follow the logs
#   ./home.sh down        stop everything (jobs come back on the next up)
#
# SERVICE picks the job behind the load balancer (default: twistd).
set -euo pipefail
cd "$(dirname "$0")/.."

dir=${SAMPAN_HOME:-$HOME/.sampan}
mkdir -p "$dir"

alive() { [ -f "$dir/$1.pid" ] && kill -0 "$(cat "$dir/$1.pid")" 2>/dev/null; }

run() { # name, command...
  local name=$1
  shift
  if alive "$name"; then
    echo "$name is already running"
    return
  fi
  setsid nohup "$@" >>"$dir/$name.log" 2>&1 </dev/null &
  echo $! >"$dir/$name.pid"
}

node() {
  local gpu=()
  case $1 in
    A) ip=127.0.0.2 ;; # the only one that offers the GPU, if there is one
    B) ip=127.0.0.3 gpu=(-gpu 0) ;;
    C) ip=127.0.0.4 gpu=(-gpu 0) ;;
    *) echo "nodes are A, B and C" >&2; exit 1 ;;
  esac
  run "node-$1" bin/agent -node "$1" -ip "$ip" -cpu 2000 -mem 2048 "${gpu[@]}"
}

end() {
  alive "$1" && kill -9 "$(cat "$dir/$1.pid")"
  rm -f "$dir/$1.pid"
}

containers() { docker ps -aq --filter "label=sampan.node=$1"; }

case ${1:-} in
  up)
    docker info >/dev/null 2>&1 || { echo "can't reach Docker, is it running?" >&2; exit 1; }
    go build -o bin/ ./cmd/...
    run control bin/controlplane -db "$dir/state.db"
    sleep 3
    for n in A B C; do node "$n"; done
    run lb bin/lb -tcp "127.0.0.1:8080=${SERVICE:-twistd}" -hash-port
    sleep 2
    bin/sampan status
    echo
    echo "dashboard: http://localhost:7070   your app: http://localhost:8080"
    ;;
  status) bin/sampan status ;;
  kill)
    node_name=${2:?which node? A, B or C}
    end "node-$node_name" || true
    containers "$node_name" | xargs -r docker kill >/dev/null 2>&1 || true
    echo "node $node_name is down"
    ;;
  start) node "${2:?which node? A, B or C}" ;;
  logs) tail -n 20 -F "$dir"/*.log ;;
  down)
    for p in lb node-A node-B node-C control; do end "$p" || true; done
    for n in A B C; do containers "$n" | xargs -r docker rm -f >/dev/null; done
    echo "stopped"
    ;;
  *) sed -n '2,/^set/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 1 ;;
esac
