# Sampan

A small cluster manager in Go. You tell it how many copies of a container you want, and it keeps that many running across your machines, even when one dies. I built it to understand what Kubernetes and Borg do underneath.

```
sampan run ... ──► control plane ──► SQLite (what should be running)
                     ▲       │         (3 copies, kept the same with Raft)
   "here's what I'm  │       │ "here's what you
    running", 1/s    │       ▼  should be running"
              agent A    agent B    agent C ──► Docker
                 ▲          ▲          ▲
                 └──────────┼──────────┘
 users ─────────────► load balancer (asks the control plane where tasks are)
```

- **Scheduler:** bin-packing by CPU, memory and GPU. Copies of one job avoid sharing a node, and normal jobs stay off GPU nodes when they can.
- **Failure handling:** dead nodes, crashed containers, stuck starts and crash loops.
- **Singletons:** jobs that must never run twice get a lease. A node that's cut off stops its copy before a new one starts.
- **Raft, written from scratch:** three control planes agree on every change, so any one can die without losing anything.
- **Load balancer:** layer 4, with consistent hashing, health checks, draining, retries and routing by TLS hostname.
- **Rolling updates and node draining** with no dropped requests in local tests.

How it works: [docs/walkthrough.md](docs/walkthrough.md). Raft: [docs/raft.md](docs/raft.md). Measurements: [docs/results.md](docs/results.md).

## Set up

Needs Go 1.22 or newer. The first time:

```
go get modernc.org/sqlite
go mod tidy
go test ./...
go build -o bin/ ./cmd/...
```

## Try it

On Linux or WSL2 with Docker, this starts three control planes and three nodes on one machine and breaks them under load:

```
./chaos/local.sh
```

By hand, with one terminal for each of the first four:

```
bin/controlplane                     # one is enough to try it
bin/agent -node A -ip 127.0.0.2
bin/agent -node B -ip 127.0.0.3
bin/lb -tcp 127.0.0.1:8080=hello

docker build -t hello examples/hello
bin/sampan run hello --image hello --replicas 2 --port 8000 --health /healthz
bin/sampan status
curl localhost:8080
```

The dashboard is at http://localhost:7070. No Docker? Add `-fake` to the agents to run just the scheduling part.

## On real machines

`deploy/gcp.sh` sets up three GCP VMs. They cost money while they exist, so read the top of the script first. To add a laptop with a GPU, see [docs/gpu-node.md](docs/gpu-node.md).

The control plane won't listen outside localhost unless `SAMPAN_TOKEN` is set. The token isn't encrypted on the way, so keep port 7070 on a private network.

## What it doesn't do

- The load balancer is a single point of failure.
- Raft has no snapshots, so its log grows forever. Heartbeats aren't in it, so it grows slowly. The set of control planes is also fixed when they start.
- If two of three control planes are down, running tasks keep serving, but nothing new gets scheduled and singletons stop after 10 seconds.
- No private image registries, volumes or secrets. Environment variables sit in SQLite as plain text.
- On a full cluster, a rolling update stops an old copy before starting its replacement, one at a time. A job with one copy is down while that happens.
