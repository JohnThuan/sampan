#!/usr/bin/env bash
# Runs the cluster on 3 small GCP VMs. They cost money while they exist, so
# set a budget alert first and run "down" when you're finished.
#
#   ./gcp.sh up       create the VMs
#   ./gcp.sh deploy   build and install everything (run again to update)
#   ./gcp.sh status   show nodes and tasks
#   ./gcp.sh tunnel   dashboard on http://localhost:7070
#   ./gcp.sh stop     turn the VMs off (disks still cost a little)
#   ./gcp.sh start    turn them back on
#   ./gcp.sh down     delete the VMs and the firewall rule
#
# Every VM runs a control plane and an agent, so you can lose any one of
# them. sampan-1 also runs the load balancer, so kill sampan-2 or sampan-3.
set -euo pipefail
cd "$(dirname "$0")/.."

ZONE=${ZONE:-us-east1-b}
MACHINE=${MACHINE:-e2-small}
LB_ARGS=${LB_ARGS:--tcp :80=hello}
NODES=(sampan-1 sampan-2 sampan-3)
TOKEN_FILE=deploy/token
KEY_FILE=deploy/key # encrypts secrets, so losing it means losing them

on() { gcloud compute ssh "$1" --zone "$ZONE" --command "$2"; }
ip_of() { gcloud compute instances describe "$1" --zone "$ZONE" --format "get(networkInterfaces[0].networkIP)"; }

unit() { # name, command
  cat <<UNIT
[Unit]
Description=Sampan $1
After=network-online.target docker.service
Wants=network-online.target

[Service]
EnvironmentFile=/etc/sampan.env
WorkingDirectory=/var/lib/sampan
ExecStart=$2
Restart=always
RestartSec=1

[Install]
WantedBy=multi-user.target
UNIT
}

up() {
  gcloud compute instances create "${NODES[@]}" --zone "$ZONE" --machine-type "$MACHINE" \
    --image-family debian-12 --image-project debian-cloud \
    --metadata startup-script='command -v docker || (apt-get update && apt-get install -y docker.io)'
  gcloud compute instances add-tags sampan-1 --zone "$ZONE" --tags sampan-lb
  # Only the load balancer is public. The default network already lets the
  # VMs talk to each other and blocks the rest.
  gcloud compute firewall-rules create sampan-lb --allow tcp:80,tcp:443 --target-tags sampan-lb
  echo "Give Docker a minute or two to install, then run: $0 deploy"
}

deploy() {
  [ -f "$TOKEN_FILE" ] || (umask 077; openssl rand -hex 32 >"$TOKEN_FILE")
  [ -f "$KEY_FILE" ] || (umask 077; openssl rand -hex 32 >"$KEY_FILE")
  local out servers="" ips=() i j peers node
  out=$(mktemp -d)
  trap 'rm -rf "$out"' RETURN
  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o "$out/" ./cmd/...
  cp chaos/partition.sh chaos/netem.sh chaos/poweroff.sh "$out/"
  (umask 077; printf "SAMPAN_TOKEN=%s\nSAMPAN_KEY=%s\n" "$(cat "$TOKEN_FILE")" "$(cat "$KEY_FILE")" >"$out/sampan.env")
  for node in "${NODES[@]}"; do ips+=("$(ip_of "$node")"); done
  for i in "${!NODES[@]}"; do servers+="${servers:+,}http://${ips[$i]}:7070"; done

  for i in "${!NODES[@]}"; do
    node=${NODES[$i]}
    peers=""
    for j in "${!NODES[@]}"; do
      [ "$i" = "$j" ] || peers+="${peers:+,}$((j + 1))=http://${ips[$j]}:7070"
    done
    rm -f "$out"/*.service
    # Leave some memory for the system.
    unit agent "/opt/sampan/agent -node $node -ip ${ips[$i]} -server $servers -mem 1300" >"$out/sampan-agent.service"
    unit "control plane" "/opt/sampan/controlplane -id $((i + 1)) -url http://${ips[$i]}:7070 -peers $peers -addr 0.0.0.0:7070 -db /var/lib/sampan/raft.db" >"$out/sampan-controlplane.service"
    if [ "$node" = sampan-1 ]; then
      unit "load balancer" "/opt/sampan/lb -server $servers $LB_ARGS" >"$out/sampan-lb.service"
    fi
    on "$node" "rm -rf /tmp/sampan"
    gcloud compute scp --recurse "$out" "$node:/tmp/sampan" --zone "$ZONE"
    on "$node" "sudo sh -ec '
      mkdir -p /opt/sampan /var/lib/sampan
      install -m 600 /tmp/sampan/sampan.env /etc/sampan.env
      install -m 644 /tmp/sampan/*.service /etc/systemd/system/
      rm /tmp/sampan/sampan.env /tmp/sampan/*.service
      install -m 755 /tmp/sampan/* /opt/sampan/
      rm -rf /tmp/sampan
      systemctl daemon-reload
      cd /etc/systemd/system
      systemctl enable sampan-*.service
      systemctl restart sampan-*.service
    '"
  done
}

leader() {
  for node in "${NODES[@]}"; do
    if on "$node" "curl -sf -m 2 localhost:7070/status >/dev/null" 2>/dev/null; then
      echo "$node"
      return
    fi
  done
  echo "no leader found" >&2
  return 1
}

case ${1:-} in
  up) up ;;
  deploy) deploy ;;
  status) node=$(leader); echo "leader: $node"; on "$node" "/opt/sampan/sampan status" ;;
  tunnel) node=$(leader); gcloud compute ssh "$node" --zone "$ZONE" -- -N -L 7070:localhost:7070 ;;
  stop) gcloud compute instances stop "${NODES[@]}" --zone "$ZONE" ;;
  start) gcloud compute instances start "${NODES[@]}" --zone "$ZONE" ;;
  down)
    gcloud compute instances delete "${NODES[@]}" --zone "$ZONE"
    gcloud compute firewall-rules delete sampan-lb
    ;;
  *) sed -n '2,/^set/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 1 ;;
esac
