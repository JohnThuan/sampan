# Raft

Three control planes have to agree on what the cluster looks like, even when one dies or the network splits. Raft does that by keeping one list of changes, the log, identical on all of them. The code is in `internal/raft`, and follows the paper "In Search of an Understandable Consensus Algorithm".

## Electing a leader (`election.go`)

```
tick 0    1: follower   2: follower   3: follower      all term 0
tick 12   2 hears no leader for too long
          2: candidate, term 1, votes for itself, asks 1 and 3
tick 13   1: yes   3: yes
tick 14   2 has a majority, so it's the leader
          2 dies
tick 31   3: candidate, term 2, asks 1 and 2
tick 33   3 has 2 of 3 votes, so it's the leader
```

- **Terms** go up with every election, so an old message or an old leader is easy to spot.
- **One vote per term.** Two leaders in one term would need two majorities, and any two majorities share a node that only voted once.
- **Pre-vote.** Before a real election, a node asks "would you vote for me?". Without this, a node that can't win still keeps raising the term, and voting for itself each time. A random test once got stuck that way: a node with an outdated list of members kept using up its own vote, which was the one the right candidate needed.
- **Random timeouts,** or everyone would stand at the same moment, vote for themselves, and nobody would win.

## Copying the log (`replicate.go`)

```
leader:    [1:a] [1:b] [2:c]
follower:  [1:a] [1:x]              x came from a leader that died

leader: "after entry 2 (term 1), add c"    entry 2 has the same term? then add it
leader: "after entry 1 (term 1), add b c"  no match? go back and try again
```

An entry is **committed** once a majority has it on disk. Only then is it applied to SQLite.

- **A candidate needs an up-to-date log to win.** A committed entry is on a majority, so at least one voter has it, and won't vote for anyone who doesn't.
- **A leader only counts entries from its own term.** An older entry can be on a majority and still get replaced (figure 8 in the paper). That's why a new leader adds an empty entry right away.
- **Vote and log are saved before replying.** If a node forgot its vote in a restart, it could vote twice.

## Snapshots (`snapshot.go`)

The log can't grow forever, so once it's 2,000 entries long, all but the last 1,000 are dropped. They're already applied, and SQLite holds the result.

A control plane that was away too long needs entries nobody has anymore. The leader sends it the whole state instead, which here is just the rows of four tables.

- **Don't throw away newer entries.** If a late snapshot arrives and our log already goes past it, the rest has to stay. The leader may have counted on us having it.
- **SQLite's counters are in the snapshot too.** Task epochs come from one. A restored copy that started counting from a different number would give the same task a different epoch than everyone else.

## Changing members (`members.go`)

Going straight from 3 members to 5 is unsafe. For a moment some nodes know the old group and some the new one, and each could elect its own leader:

```
old group:  1 2 3        1 and 2 are a majority
new group:  1 2 3 4 5    3, 4 and 5 are a majority too, and share nobody
```

With one change at a time, any two majorities always share a node.

- **A change counts as soon as it's in the log,** not when it's committed. If the entry gets cut off again, so does the change.
- **A new leader can't change members until it has committed an entry of its own.** Otherwise two leaders in a row could each build on a different unfinished change.
- **A removed leader doesn't count itself,** and steps down once its removal is final.

## How it's tested

A node has no clock, network or goroutines, only `Tick` and `Step`. So a test can run a whole cluster in one loop, and the same seed gives the same run every time. etcd's Raft is built this way too.

`TestRandomFailures` does 3,000 runs with crashes, splits, and lost, late and repeated messages. After every step it checks that no term has two leaders, and that nothing committed ever changes.

## Learn it by breaking it

Make one change, run `go test ./internal/raft`, and explain why it fails before you undo it. All of these get caught.

| Break this | In |
|---|---|
| Set `free` to `true` | `onVoteRequest` |
| Ignore `upToDate` | `onVoteRequest` (the pre-vote alone isn't enough) |
| Delete `n.saveVote()` | `onVoteRequest` |
| Skip the `term != m.LogTerm` check | `onAppend` |
| Use `n.last()` instead of `match` for `Commit` | `onAppend` |
| Always cut and replace, even entries that match | `onAppend` |
| Drop `n.log[index].Term == n.Term` | `advanceCommit` |

Then delete the body of `election.go` and write it again yourself.

## What's missing

- **Learners:** a new member counts toward the majority before it has caught up. Adding one while another is down can stall changes until it has.
