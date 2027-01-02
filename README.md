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

To keep one running in the background instead, use `deploy/home.sh up`. It can also kill a node and bring it back.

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

## More than one load balancer

Run a load balancer on two or more machines, as root, with the same floating address:

```
sudo -E bin/lb -tcp :80=hello -floating 10.0.0.100/24 -dev eth0
```

One of them holds the address. If it dies, another one takes it over about 5 seconds later. If you stop it cleanly, it hands over right away. This needs `ip` and `arping` installed, and a different hostname on each machine.

## Volumes

```
bin/sampan run db --image postgres:17 --singleton --volume pgdata:/var/lib/postgresql/data ...
```

The first start picks a node, and the job stays there with its data. If that node dies, the job waits for it to come back rather than starting somewhere else with nothing. If it's never coming back, `sampan volume free pgdata` lets it start over empty.

## Secrets and private images

Give every control plane the same `SAMPAN_KEY` (make one with `openssl rand -hex 32`). Keep a copy somewhere safe, because without it the secrets are gone.

```
bin/sampan secret set db-password < password.txt
bin/sampan run queueoke --image me/queueoke --secret DB_PASSWORD=db-password ...
bin/sampan login ghcr.io myname < token.txt
```

After changing a secret, restart the job to pick it up: run it with `--replicas 0`, then again as before.

## Changing the control planes

You can add, remove or replace them while everything runs. Start the new one with `-join` and an empty database, then add it:

```
bin/controlplane -id 4 -addr 10.0.0.4:7070 -join
bin/sampan control add 4 http://10.0.0.4:7070
bin/sampan control remove 2
```

Only one changes at a time. Don't reuse the id of one you removed unless you delete its database first.

## What it doesn't do

- Sharing an IP between load balancers needs a normal network, like the one at home. Clouds such as GCP ignore it, so there you'd put several load balancers in DNS or use the cloud's own.
- With two of three control planes down, running tasks keep serving, but nothing new gets scheduled and singletons stop after 10 seconds. That one can't be fixed: without a majority, there's no telling whether the others are dead or just cut off. Run five to survive losing two.
- Volumes live on one node's disk and aren't copied anywhere. A job with a volume can't move, and if its node dies for good, the data is gone. Back it up.
- Secrets are encrypted in the database, but travel to the node over plain HTTP, and anyone who can run `docker inspect` there can read them. Plain `--env` values aren't encrypted at all.
- On a full cluster, a rolling update stops an old copy before starting its replacement, one at a time. A job with one copy is down while that happens.
