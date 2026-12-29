package raft

import (
	"fmt"
	"math/rand"
	"testing"
)

// disk is what survives when a node crashes.
type disk struct{ saved Saved }

func (d *disk) SaveVote(term, votedFor int) error {
	d.saved.Term, d.saved.VotedFor = term, votedFor
	return nil
}

func (d *disk) SaveLog(index int, entries []Entry) error {
	d.saved.Log = append(d.saved.Log[:index-1:index-1], entries...)
	return nil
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
}

func newNetwork(t *testing.T, size int, seed int64) *network {
	net := &network{
		t: t, seed: seed, size: size, rand: rand.New(rand.NewSource(seed)),
		nodes: map[int]*Node{}, disks: map[int]*disk{}, inFlight: map[int][]Message{},
		down: map[int]bool{}, group: map[int]int{}, leaders: map[int]int{}, committed: map[int]string{},
	}
	for id := 1; id <= size; id++ {
		net.disks[id] = &disk{}
		net.start(id)
	}
	return net
}

// start boots a node from its disk, so everything in memory is lost.
func (net *network) start(id int) {
	var peers []int
	for p := 1; p <= net.size; p++ {
		if p != id {
			peers = append(peers, p)
		}
	}
	net.down[id] = false
	net.nodes[id] = New(id, peers, net.disks[id].saved, net.disks[id], net.rand.Int63())
}

func (net *network) run(ticks int) {
	net.t.Helper()
	for i := 0; i < ticks; i++ {
		net.now++
		for _, m := range net.inFlight[net.now] {
			if !net.down[m.To] && net.group[m.From] == net.group[m.To] {
				net.nodes[m.To].Step(m)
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
	for d := &net.disks[id].saved; d.Applied < n.Commit; {
		d.Applied++
		e := n.Entry(d.Applied)
		got := fmt.Sprintf("%d:%s", e.Term, e.Data)
		if want, ok := net.committed[d.Applied]; ok && want != got {
			net.t.Fatalf("seed %d: entry %d was committed as %q, node %d has %q", net.seed, d.Applied, want, id, got)
		}
		net.committed[d.Applied] = got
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

// Random crashes, splits and message loss. after checks two rules on every
// step: one leader per term, and nothing committed ever changes.
func TestRandomFailures(t *testing.T) {
	defer func(old int) { maxEntries = old }(maxEntries)
	entries, elections, crashes := 0, 0, 0
	for seed := int64(1); seed <= 3000; seed++ {
		net := newNetwork(t, 3+2*int(seed%2), seed)
		net.messy = true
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
			}
		}

		// Heal everything. All nodes have to end up with the same log.
		net.messy, net.group = false, map[int]int{}
		for id := 1; id <= net.size; id++ {
			if net.down[id] {
				net.start(id)
			}
		}
		net.run(300)
		net.leader()
		net.propose()
		net.run(50)
		for id, n := range net.nodes {
			if n.Commit != len(net.committed) || n.last() != n.Commit {
				t.Fatalf("seed %d: node %d stopped at %d of %d", seed, id, n.Commit, len(net.committed))
			}
		}
		entries += len(net.committed)
		elections += len(net.leaders)
	}
	t.Logf("3000 runs: %d entries committed, %d leaders, %d crashes", entries, elections, crashes)
}
