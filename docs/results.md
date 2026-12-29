# Results

## Local sanity checks

**Don't quote these as cluster numbers.** Everything ran on one 2-core cloud VM (Intel Xeon, 2.1 GHz): the "nodes", the load balancer and the load generator. There was no real network in between. They show the logic works, not how fast it is.

Date: Dec 27, 2026. Load: `cmd/load`, 200 requests/s, a new connection each time. App: `examples/hello`, 3 copies. SQLite driver: mattn/go-sqlite3, not the modernc one in `go.mod`.

| Test | Requests | Errors | Notes |
|---|---|---|---|
| Drain a node | 4,000 | 0 | |
| Rolling update, 2 s app startup | 4,000 | 0 | |
| Leading control plane killed (1 of 3) | 4,000 | 0 | a new leader answered after 0.8 s, one run |
| Node killed, 2 of 3 copies on it | 3,000 | 43 | all within 0.34 s |
| Node killed, 2 of 4 copies on it | 3,000 | 28 | all within 0.23 s |
| Node killed, 1 of 3 copies on it | 3,000 | 1 | |
| Node goes silent (packets dropped) | 3,000 | 0 | slowest request about 300 ms, the dial timeout |

**twistd on the cluster:** 2 copies on 3 nodes, 20 real cube solves per second, every answer checked. The image was put together by hand, not with twistd's own Dockerfile.

| Test | Solves | Errors | Wrong answers |
|---|---|---|---|
| Nothing broken | 200 | 0 | 0 |
| Drain a node | 500 | 0 | 0 |
| Rolling update | 600 | 0 | 0 |
| Leading control plane killed | 300 | 0 | 0 |
| Node killed, 1 of 2 copies on it | 400 | 0 | 0 |

| Other | Result |
|---|---|
| Latency through the LB, 300/s | p50 about 0.95 ms, against 0.73 ms direct |
| Clients that move when 1 of 4 backends leaves | 25.5% |
| Nodes used for 8 small jobs on 6 nodes | 2 packing, 6 spreading |
| Lost task running again after its agent was killed (no Docker, one run) | 5.1 s |
| Singleton cut off from the control plane | old copy gone at about 10 s, new one at about 15 s, never two |
| Same, but the leader is cut off along with it | old copy gone at about 12 s, new one at about 18 s, never two |
| Raft random failure test, long run | 60,000 clusters, 494,699 crashes, 1,535,618 entries committed, no rule broken |
| Same, with members joining and leaving | 60,000 clusters, 619,757 crashes, 201,622 member changes, no rule broken |
| Load balancer's machine cut off, 100 requests/s | the other one had the address after about 5 s, 397 of 1,400 requests failed |
| Load balancer stopped cleanly, 100 requests/s | 0 of 800 requests failed |

## GCP

Not run yet. Record the VM type, zone and date for each.

| Test | How | Result |
|---|---|---|
| Drain | `sampan drain sampan-2` under load | |
| Hard kill | `sudo /opt/sampan/poweroff.sh yes` on sampan-2 under load | |
| Leader killed | power off the VM that `./gcp.sh status` calls the leader, if it isn't sampan-1 | |
| Partition | `sudo /opt/sampan/partition.sh <sampan-1 internal IP> 40` on sampan-3 | |
| LB overhead | `load` direct and through the LB, run from a VM | |
| Heartbeat timeout sweep | see below | |

Repeat each at least 5 times and report the median and the worst.

**Timeout sweep:** set `-node-timeout` on the control plane to 1s, 2s, 3s and 5s. For each, run `netem.sh 200ms 5% 120` on a worker and count how often it's marked dead without being dead. Then power it off and time the recovery. Lower should recover faster and give more false alarms. `netem.sh` needs `sudo apt install iproute2` if `tc` is missing.
