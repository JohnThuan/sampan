package raft

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"testing"
)

// disk is what survives when a node crashes. The state is just the list of
// everything that was applied.
type disk struct {
	saved Saved
	state []string
}

func (d *disk) SaveVote(term, votedFor int) error {
	d.saved.Term, d.saved.VotedFor = term, votedFor
	return nil
}

func (d *disk) SaveLog(index int, entries []Entry) error {
	keep := index - d.saved.Base - 1
	d.saved.Log = append(d.saved.Log[:keep:keep], entries...)
	return nil
}

func (d *disk) Compact(index, term int, members map[int]string) error {
	d.saved.Log = append([]Entry(nil), d.saved.Log[index-d.saved.Base:]...)
	d.saved.Base, d.saved.BaseTerm, d.saved.Members = index, term, members
	return nil
}

func (d *disk) Snapshot() (int, []byte, error) {
	data, err := json.Marshal(d.state)
	return d.saved.Applied, data, err
}

func (d *disk) Restore(m Message, keepRest bool) error {
	if !keepRest {
		d.saved.Log, d.saved.Base = nil, m.Index
	}
	d.Compact(m.Index, m.LogTerm, m.Members)
	d.saved.Applied, d.state = m.Index, nil
	return json.Unmarshal(m.State, &d.state)
}

// group returns members 1 to size.
func group(size int) map[int]string {
	members := map[int]string{}
	for id := 1; id <= size; id++ {
		members[id] = "x"
	}
	return members
}

// network runs a set of nodes and can lose, delay, repeat and block messages.
type network struct {
	t        *testing.T
	seed     int64
	size     int
	rand     *rand.Rand
	now      int
	nodes    map[int]*Node
	disks    map[int]*disk
	inFlight map[int][]Message // by arrival time
	down     map[int]bool
	group    map[int]int // nodes in different groups can't talk
	messy    bool

	leaders   map[int]int    // term -> who led it
	committed map[int]string // index -> what some node committed there
	proposed  int
	compact   bool // drop applied entries now and then
	restored  int
	changed   int
}

func newNetwork(t *testing.T, size int, seed int64) *network {
	net := &network{
		t: t, seed: seed, size: size, rand: rand.New(rand.NewSource(seed)),
		nodes: map[int]*Node{}, disks: map[int]*disk{}, inFlight: map[int][]Message{},
		down: map[int]bool{}, group: map[int]int{}, leaders: map[int]int{}, committed: map[int]string{},
	}
	for id := 1; id <= size; id++ {
		net.disks[id] = &disk{saved: Saved{Members: group(size)}}
		net.start(id)
	}
	return net
}

// start boots a node from its disk, so everything in memory is lost.
func (net *network) start(id int) {
	net.down[id] = false
	net.nodes[id] = New(id, net.disks[id].saved, net.disks[id], net.rand.Int63())
}

func (net *network) run(ticks int) {
	net.t.Helper()
	for i := 0; i < ticks; i++ {
		net.now++
		for _, m := range net.inFlight[net.now] {
			if !net.down[m.To] && net.group[m.From] == net.group[m.To] {
				before := net.nodes[m.To].Base()
				net.nodes[m.To].Step(m)
				if net.nodes[m.To].Base() > before {
					net.restored++
					net.checkState(m.To, 0)
				}
				net.after(m.To)
			}
		}
		delete(net.inFlight, net.now)
		for id := 1; id <= net.size; id++ {
			if !net.down[id] {
				net.nodes[id].Tick()
				net.after(id)
			}
		}
	}
}

// after checks the rules on a node that just did something, then puts its
// messages in flight.
func (net *network) after(id int) {
	net.t.Helper()
	n := net.nodes[id]
	if n.Role == Leader {
		if other := net.leaders[n.Term]; other != 0 && other != id {
			net.t.Fatalf("seed %d: nodes %d and %d both led term %d", net.seed, other, id, n.Term)
		}
		net.leaders[n.Term] = id
	}
	d := net.disks[id]
	for d.saved.Applied < n.Commit {
		d.saved.Applied++
		e := n.Entry(d.saved.Applied)
		d.state = append(d.state, fmt.Sprintf("%d:%s%v", e.Term, e.Data, e.Members))
		net.checkState(id, len(d.state)-1)
	}
	if net.compact && d.saved.Applied > n.Base() && net.rand.Intn(20) == 0 {
		n.Compact(n.Base() + 1 + net.rand.Intn(d.saved.Applied-n.Base()))
	}

	for _, m := range n.Outbox() {
		copies, delay := 1, 1
		if net.messy {
			delay += net.rand.Intn(8)
			switch r := net.rand.Intn(100); {
			case r < 10:
				copies = 0
			case r < 20:
				copies = 2
			}
		}
		for c := 0; c < copies; c++ {
			at := net.now + delay + c*3
			net.inFlight[at] = append(net.inFlight[at], m)
		}
	}
}

// checkState compares a node's state from one position on with what was
// committed there before.
func (net *network) checkState(id, from int) {
	net.t.Helper()
	for i, got := range net.disks[id].state[from:] {
		index := from + i + 1
		if want, ok := net.committed[index]; ok && want != got {
			net.t.Fatalf("seed %d: entry %d was committed as %q, node %d has %q", net.seed, index, want, id, got)
		}
		net.committed[index] = got
	}
}

// propose gives new entries to everyone who thinks they're the leader.
func (net *network) propose() {
	net.t.Helper()
	for id := 1; id <= net.size; id++ {
		if n := net.nodes[id]; !net.down[id] && n.Role == Leader {
			net.proposed++
			n.Propose([]byte(fmt.Sprint("p", net.proposed)))
			net.after(id)
		}
	}
}

// changeMembers has every leader try to add or remove a random node.
func (net *network) changeMembers() {
	net.t.Helper()
	for id := 1; id <= net.size; id++ {
		n := net.nodes[id]
		if net.down[id] || n.Role != Leader {
			continue
		}
		members, who := n.Members(), 1+net.rand.Intn(net.size)
		if _, ok := members[who]; ok {
			delete(members, who)
		} else {
			members[who] = "x"
		}
		if len(members) < 2 {
			continue
		}
		if _, err := n.ProposeMembers(members); err == nil {
			net.changed++
		}
		net.after(id)
	}
}

// leader returns the only leader, and fails if there isn't exactly one.
func (net *network) leader() int {
	net.t.Helper()
	found := 0
	for id, n := range net.nodes {
		if n.Role == Leader && !net.down[id] {
			if found != 0 {
				net.t.Fatalf("seed %d: both %d and %d are leader", net.seed, found, id)
			}
			found = id
		}
	}
	if found == 0 {
		net.t.Fatalf("seed %d: no leader", net.seed)
	}
	return found
}

func TestKeepsItsLeader(t *testing.T) {
	net := newNetwork(t, 3, 1)
	net.run(200)
	id := net.leader()
	term := net.nodes[id].Term
	net.run(500)
	if now := net.leader(); now != id || net.nodes[now].Term != term {
		t.Fatalf("leader changed from %d to %d for no reason", id, now)
	}
}

func TestLeaderDiesAndNothingIsLost(t *testing.T) {
	net := newNetwork(t, 3, 2)
	net.run(100)
	old := net.leader()
	net.propose()
	net.run(10)

	net.down[old] = true
	net.run(100)
	net.propose()
	net.run(10)
	net.start(old)
	net.run(50)

	for id, n := range net.nodes {
		var got string
		for i := 1; i <= n.Commit; i++ {
			got += string(n.Entry(i).Data)
		}
		if got != "p1p2" {
			t.Errorf("node %d has %q, want p1p2", id, got)
		}
	}
}

func TestMinorityCannotCommit(t *testing.T) {
	net := newNetwork(t, 5, 3)
	net.run(100)
	old := net.leader()
	net.group[old] = 1
	net.group[old%5+1] = 1

	before := net.nodes[old].Commit
	net.propose()
	net.run(100)
	if net.nodes[old].Commit != before {
		t.Fatal("two of five nodes committed an entry")
	}
	if net.nodes[old].Role == Leader {
		t.Fatal("a leader without a majority never stepped down")
	}
}

func TestSnapshotKeepsOnlyWhatMatches(t *testing.T) {
	for _, tc := range []struct{ term, last int }{
		{1, 3}, // same entry 2 as ours, so entry 3 stays
		{2, 2}, // different history, so everything goes
	} {
		d := &disk{saved: Saved{Term: 2, Members: group(3), Log: []Entry{{Term: 1}, {Term: 1}, {Term: 1}}}}
		n := New(1, d.saved, d, 1)
		n.Step(Message{Type: Snapshot, From: 2, To: 1, Term: 2, Index: 2, LogTerm: tc.term, State: []byte("[]")})
		if n.last() != tc.last || len(d.saved.Log) != tc.last-2 {
			t.Errorf("snapshot with term %d left %d entries on disk and last=%d, want last=%d",
				tc.term, len(d.saved.Log), n.last(), tc.last)
		}
	}
}

func TestVoteRules(t *testing.T) {
	d := &disk{saved: Saved{Term: 1, Members: group(3), Log: []Entry{{Term: 1}}}}
	n := New(1, d.saved, d, 1)
	ask := func(from, index int) bool {
		n.Outbox()
		n.Step(Message{Type: VoteRequest, From: from, To: 1, Term: 2, Index: index, LogTerm: index})
		return n.Outbox()[0].OK
	}
	if ask(2, 0) {
		t.Fatal("voted for a node that's missing an entry")
	}
	if !ask(2, 1) || !ask(2, 1) {
		t.Fatal("no vote, or a different answer the second time")
	}
	n = New(1, d.saved, d, 1)
	if ask(3, 1) {
		t.Fatal("voted twice in one term by restarting")
	}
}

func TestMemberChangeRules(t *testing.T) {
	d := &disk{saved: Saved{Members: group(3)}}
	n := New(1, d.saved, d, 1)
	for n.Role != Candidate {
		n.Tick()
	}
	n.Step(Message{Type: PreVoteReply, From: 2, Term: n.Term, OK: true})
	n.Step(Message{Type: VoteReply, From: 2, Term: n.Term, OK: true})
	n.Step(Message{Type: AppendReply, From: 2, Term: n.Term, Index: 1, OK: true})
	if n.Role != Leader || n.Commit != 1 {
		t.Fatalf("setup went wrong: %s, commit %d", n.Role, n.Commit)
	}

	if _, err := n.ProposeMembers(group(5)); err != errOneByOne {
		t.Fatalf("adding two members at once: %v", err)
	}
	// Remove ourselves. That takes both of the others, since we don't count.
	if _, err := n.ProposeMembers(map[int]string{2: "x", 3: "x"}); err != nil {
		t.Fatal(err)
	}
	n.Step(Message{Type: AppendReply, From: 2, Term: n.Term, Index: 2, OK: true})
	if n.Commit != 1 {
		t.Fatal("a removed leader counted itself")
	}
	n.Step(Message{Type: AppendReply, From: 3, Term: n.Term, Index: 2, OK: true})
	if n.Commit != 2 || n.Role == Leader {
		t.Fatalf("commit %d, %s after being removed", n.Commit, n.Role)
	}
}

// Random crashes, splits and message loss. after checks two rules on every
// step: one leader per term, and nothing committed ever changes.
func TestRandomFailures(t *testing.T) {
	randomFailures(t, false)
}

// The same, while nodes also join and leave all the time.
func TestRandomFailuresWithChangingMembers(t *testing.T) {
	randomFailures(t, true)
}

func randomFailures(t *testing.T, changing bool) {
	defer func(old int) { maxEntries = old }(maxEntries)
	const runs = 3000
	entries, elections, crashes, restored, changed := 0, 0, 0, 0, 0
	for seed := int64(1); seed <= runs; seed++ {
		net := newNetwork(t, 3+2*int(seed%2), seed)
		if changing {
			// Start with 2 of 5, and the others waiting to be added.
			net = newNetwork(t, 5, seed)
			for id := 1; id <= net.size; id++ {
				net.disks[id].saved.Members = nil
				if id <= 2 {
					net.disks[id].saved.Members = group(2)
				}
				net.start(id)
			}
		}
		net.messy = true
		net.compact = seed%4 != 0
		// Tiny messages leave followers half caught up, which is where the
		// subtle bugs hide.
		maxEntries = []int{1, 1, 100}[seed%3]
		for i := 0; i < 12; i++ {
			for id := 1; id <= net.size; id++ {
				net.group[id] = net.rand.Intn(3) / 2
				switch up := net.rand.Intn(4) > 0; {
				case !up:
					net.down[id] = true
				case net.down[id]:
					net.start(id)
					crashes++
				}
			}
			for j := 0; j < 5; j++ {
				net.run(10)
				net.propose()
				if changing {
					net.changeMembers()
				}
			}
		}

		// Heal everything. All members have to end up with the same log.
		net.messy, net.group = false, map[int]int{}
		for id := 1; id <= net.size; id++ {
			if net.down[id] {
				net.start(id)
			}
		}
		net.run(400)
		leader := net.leader()
		net.propose()
		net.run(50)
		for id := range net.nodes[leader].Members() {
			n := net.nodes[id]
			if n.Commit != len(net.committed) || n.last() != n.Commit || len(net.disks[id].state) != n.Commit {
				t.Fatalf("seed %d: node %d stopped at %d of %d", seed, id, n.Commit, len(net.committed))
			}
		}
		entries += len(net.committed)
		elections += len(net.leaders)
		restored += net.restored
		changed += net.changed
	}
	t.Logf("%d runs: %d entries committed, %d leaders, %d crashes, %d snapshots restored, %d member changes",
		runs, entries, elections, crashes, restored, changed)
}
