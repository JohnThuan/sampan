#!/usr/bin/env bash
# Runs 3 control planes and 3 nodes on this machine and breaks them under load.
# Needs Linux (or WSL2) with Docker. Numbers from here are only a sanity
# check: every "node" shares one machine.
set -euo pipefail
cd "$(dirname "$0")/.."

go build -o bin/ ./cmd/...
docker image inspect hello >/dev/null 2>&1 || docker build -t hello examples/hello

run=$(mktemp -d)
cleanup() {
  kill $(jobs -p) 2>/dev/null || true
  for n in A B C; do
    docker ps -aq --filter "label=sampan.node=$n" | xargs -r docker rm -f >/dev/null
  done
  echo "logs are in $run"
}
trap cleanup EXIT

export SAMPAN_SERVER=http://127.0.0.1:7001,http://127.0.0.1:7002,http://127.0.0.1:7003
declare -A pids
control() { # id
  local peers=""
  for p in 1 2 3; do
    [ "$p" = "$1" ] || peers+="${peers:+,}$p=http://127.0.0.1:700$p"
  done
  bin/controlplane -id "$1" -peers "$peers" -addr "127.0.0.1:700$1" -db "$run/state$1.db" >>"$run/control$1.log" 2>&1 &
  pids[$1]=$!
}
leader() {
  for p in 1 2 3; do
    curl -sf -m 1 "127.0.0.1:700$p/status" >/dev/null && { echo "$p"; return; }
  done
}
agent() { bin/agent -server "$SAMPAN_SERVER" -node "$1" -ip "$2" -cpu 2000 -mem 2048 >>"$run/$1.log" 2>&1 & pids[$1]=$!; }
load() { bin/load -rate 200 -duration "$1" & load_pid=$!; sleep 3; }
job() {
  bin/sampan run hello --image hello --replicas 3 --port 8000 --health /healthz --cpu 0.5 --mem 256 "$@"
}

control 1; control 2; control 3
sleep 4
agent A 127.0.0.2
agent B 127.0.0.3
agent C 127.0.0.4
bin/lb -server "$SAMPAN_SERVER" -tcp 127.0.0.1:8080=hello -hash-port >"$run/lb.log" 2>&1 &
sleep 2
job
sleep 10
bin/sampan status

echo; echo "== drain B"
load 20s; bin/sampan drain B; wait $load_pid; bin/sampan undrain B

echo; echo "== rolling update"
load 20s; job --env START_DELAY=2s; wait $load_pid

old=$(leader)
echo; echo "== the leader (control plane $old) dies, then a node drains"
load 20s; kill -9 "${pids[$old]}"
start=$(date +%s%N)
until [ -n "$(leader)" ]; do sleep 0.05; done
echo "control plane $(leader) took over after $((($(date +%s%N) - start) / 1000000)) ms"
bin/sampan drain C; wait $load_pid; bin/sampan undrain C
control "$old"

victim=$(bin/sampan status | awk '$2 == "hello" && $4 == "running" {print $3; exit}')
echo; echo "== node $victim dies"
load 15s; kill -9 "${pids[$victim]}"
docker ps -q --filter "label=sampan.node=$victim" | xargs -r docker kill >/dev/null
wait $load_pid

echo; bin/sampan status
