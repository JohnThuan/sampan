# How it works

Read this next to the code. Each part says what it does, why it's done that way, and what a simpler version gets wrong.

## 1. The control loop (`internal/scheduler`)

Once a second, `Plan` compares what should be running with what is, and writes down the changes.

```
want 3:  A:t1  B:t2  C:t3
B dies:  A:t1        C:t3        2 alive, start 1
         A:t1        C:t3,t4     3, good
B back:  A:t1  B:t2  C:t3,t4     4, stop 1
```

**Why not react to "node died" events?** If you miss an event, or crash halfway through handling one, the cluster stays wrong. Recomputing from scratch means the next tick fixes it.

**Pending counts as running.** A container takes seconds to start. If only running tasks counted, every tick would start another one. `TestSlowStartDoesNotDoubleStart` covers this. With the bug put back, it made 30 tasks instead of 3.

## 2. Heartbeats (`internal/agent`, `internal/api`)

Each agent says "here's what I'm running" and gets back "here's what you should be running". It starts what's missing and stops what's extra.

**Why not send "start t4"?** A lost command needs its own retry logic. A full list doesn't, since the next one says the same thing. The control plane also never has to connect to an agent, which helps with a laptop behind NAT.

- **Slow work runs in the background.** If the agent waited for an image pull, it would miss heartbeats and look dead.
- **A crash** is a task that was running and is now missing from the list.
- **Heartbeats are numbered.** During a network split, one can get stuck and arrive late. Its old list made healthy tasks look crashed, until late ones were ignored. A partition test found this.

## 3. Placement (`place.go`)

First drop nodes without enough CPU, memory or GPU. Then prefer, in order:

1. non-GPU nodes for jobs that don't need a GPU
2. nodes that aren't running this job already
3. the fullest node that still fits

**Why pack instead of spread?** Eight small jobs on six nodes use 2 nodes packed and 6 spread. Packing costs less, but one dead node takes out more. Rule 2 limits that, and it's only a preference: with 3 copies on 3 nodes, a strict rule would leave nowhere to put the replacement.

## 4. Singletons and leases

If a node goes silent, it might be dead, or it might be fine and just cut off. For twistd, an extra copy is harmless. For Queueoke, two copies is a bug.

```
 0 s   node cut off, copy still running
10 s   node: "my lease ran out", kills its copy
15 s   control plane: "it must be gone by now", starts a new one
```

The 5 second gap covers slow kills and clocks that run at different speeds. The node counts from when it *sent* its last good heartbeat, so it always gives up first.

**The hole:** if the agent itself dies but the machine doesn't, nobody kills the container. systemd restarts the agent within about a second, which mostly covers it. The real fix is the epoch. Each task gets `SAMPAN_EPOCH`, a number that only goes up. If the app sends it with every write, the database can reject anything older than the highest it has seen. **Queueoke has to do that part itself.**

## 5. Load balancer (`internal/lb`)

It copies bytes between the client and a backend without looking inside.

**Consistent hashing:** backends and clients are hashed onto a circle, and a client goes to the next backend along. When one of four leaves, 25.5% of clients move in the test, and only the ones that were on it. With `hash % N`, about 75% would.

Each backend gets 100 points on the circle, so a lost one's clients spread over all the others instead of landing on one neighbor.

**When a backend fails**, there are two cases:

- **Process dead, machine alive:** connecting fails instantly, so the LB tries the next one.
- **Machine gone:** nothing answers. The LB waits 300 ms, then tries the next one. Clients see a slow request, not an error.

Connections already open to a dead machine are lost. A layer 4 proxy can't replay them, because it doesn't know what was in them.

**Draining:** a stopping task leaves the list first, keeps serving for 5 seconds, then gets SIGTERM. That order is why drains drop nothing.

**Sticky or spread?** Hashing on client IP keeps a person on one backend. But everyone on one WiFi network can share an IP, and then they all land on the same backend. `-hash-port` spreads them out and gives up the stickiness.

**Two load balancers, one address:** a floating IP belongs to whichever load balancer holds its lease. It works like a singleton's lease, just faster: 3 seconds, plus 2 of margin. Renewals stay in the leader's memory, and only a new holder goes through Raft. The new one also announces itself on the network (a gratuitous ARP), or other machines would keep sending to the old one's network card until their cache ran out.

## 6. Three control planes

Every change goes through Raft (see [raft.md](raft.md)) before it touches SQLite. `internal/cluster` runs it: `Update` works out the changes, sends them to the others, and returns once two of three have them on disk.

**Heartbeats don't go through Raft.** Saving each one on three machines would be a lot of writes for something that's stale a second later. The leader keeps them in memory, so a new leader starts out knowing nothing about who's alive. It treats everyone as alive until they've had 3 seconds to check in. An earlier version treated them as dead, told the LB there were no backends, and dropped 276 of 3,000 requests.

**An old leader can't renew leases.** Say the leader and the singleton's node get cut off together. The node can still talk to the old leader, so its lease would keep renewing while the new leader starts a second copy. So a leader only answers if a majority replied to it in the last 2 seconds. A new leader also waits the full 15 seconds, counted from when it took over. In the test of exactly this case, the old copy was gone after about 12 seconds, and the new one started at about 18.

## Try explaining these

1. Node B loses its network for 10 seconds. What happens to its twistd copy? To a singleton?
2. Failover takes about 5 seconds. Where does it go, and what breaks if you make the timeout 1 second?
3. Why does the agent count its lease from the send time and not the reply?
4. Two of three control planes die for a minute. What still works?
