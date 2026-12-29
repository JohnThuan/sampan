// Package raft keeps a list of entries identical on several machines, as
// long as a majority of them is up. It follows the Raft paper, minus
// membership changes.
package raft

import (
	"fmt"
	"math/rand"
)

type Role string

const (
	Follower  Role = "follower"
	Candidate Role = "candidate"
	Leader    Role = "leader"
)

type MsgType string

const (
	VoteRequest MsgType = "vote request"
	VoteReply   MsgType = "vote reply"
	Append      MsgType = "append" // also the heartbeat, when it has no entries
	AppendReply MsgType = "append reply"
	Snapshot    MsgType = "snapshot" // answered with an AppendReply
)

type Entry struct {
	Term int    `json:"term"`
	Data []byte `json:"data"` // nil for the empty entry a new leader adds
}

type Message struct {
	Type MsgType `json:"type"`
	From int     `json:"from"`
	To   int     `json:"to"`
	Term int     `json:"term"`

	// VoteRequest: the candidate's last entry.
	// Append: the entry right before Entries.
	// AppendReply: how far the logs match, or where to try next.
	// Snapshot: the last entry it covers.
	Index   int `json:"index"`
	LogTerm int `json:"log_term"`

	Entries []Entry `json:"entries,omitempty"`
	Commit  int     `json:"commit"`
	OK      bool    `json:"ok"`
	State   []byte  `json:"state,omitempty"` // only for Snapshot
}

// Saved is what has to survive a restart. Applied is how far the caller got
// with applying entries.
type Saved struct {
	Term     int
	VotedFor int
	Log      []Entry // starts right after Base
	Applied  int
	Base     int // last entry that was dropped from the log
	BaseTerm int
}

// Storage must have the data on disk by the time it returns.
type Storage interface {
	SaveVote(term, votedFor int) error
	// SaveLog replaces everything from index on.
	SaveLog(index int, entries []Entry) error

	// Compact drops the entries up to index, which have all been applied.
	Compact(index, term int) error
	// Snapshot returns the state after applying everything up to index.
	Snapshot() (index int, data []byte, err error)
	// Restore replaces the state, and drops the log up to index. With
	// keepRest false it drops the entries after that too.
	Restore(index, term int, data []byte, keepRest bool) error
}

// Times are in ticks. Followers wait several missed heartbeats before they
// start an election.
const (
	heartbeatEvery = 2
	minTimeout     = 10
	maxTimeout     = 20
	snapshotEvery  = 10 // per peer, at most
)

// maxEntries is per message. It's a variable so tests can make it tiny.
var maxEntries = 100

// Node has no goroutines, clock or network. Tick moves its time forward,
// Step hands it a message, and Outbox returns what it wants to send. That
// lets a test replay the exact same run from a seed.
type Node struct {
	ID       int // starts at 1
	Role     Role
	Term     int
	VotedFor int // who got our vote this term, 0 for nobody
	Commit   int // entries up to here are safe on a majority

	log     []Entry // log[0] stands in for entry number base
	base    int
	peers   []int
	votes   map[int]bool
	elapsed int
	timeout int
	rand    *rand.Rand
	storage Storage
	out     []Message

	// Only used by the leader.
	first  int          // the empty entry added when it took over
	next   map[int]int  // next entry to send to each peer
	match  map[int]int  // how far each peer's log is known to match
	heard  map[int]bool // peers that replied since the last check
	quorum int          // ticks since that check
	wait   map[int]int  // ticks until a peer may get another snapshot
}

func New(id int, peers []int, saved Saved, storage Storage, seed int64) *Node {
	n := &Node{
		ID: id, Role: Follower, Term: saved.Term, VotedFor: saved.VotedFor, Commit: saved.Applied,
		base: saved.Base,
		log:  append([]Entry{{Term: saved.BaseTerm}}, saved.Log...), peers: peers, storage: storage,
		rand: rand.New(rand.NewSource(seed)),
	}
	n.resetTimer()
	return n
}

// Tick is called once per unit of time.
func (n *Node) Tick() {
	n.elapsed++
	if n.Role != Leader {
		if n.elapsed >= n.timeout {
			n.startElection()
		}
		return
	}

	// A leader that can't reach a majority may already have been replaced.
	n.quorum++
	if n.quorum >= maxTimeout {
		if len(n.heard)+1 < n.majority() {
			n.becomeFollower(n.Term)
			n.resetTimer()
			return
		}
		n.quorum, n.heard = 0, map[int]bool{}
	}
	for p := range n.wait {
		n.wait[p]--
	}
	if n.elapsed >= heartbeatEvery {
		n.broadcast()
	}
}

// Step handles one message. The term rules are done here, so the on...
// functions only ever see messages from the current term.
func (n *Node) Step(m Message) {
	if m.Term > n.Term {
		// Someone is ahead of us, so whatever we were doing is out of date.
		n.becomeFollower(m.Term)
	}
	if m.Term < n.Term {
		// They're behind. Replying with our term makes them catch up.
		switch m.Type {
		case VoteRequest:
			n.send(Message{Type: VoteReply, To: m.From})
		case Append, Snapshot:
			n.send(Message{Type: AppendReply, To: m.From})
		}
		return
	}

	switch m.Type {
	case VoteRequest:
		n.onVoteRequest(m)
	case VoteReply:
		n.onVoteReply(m)
	case Append:
		n.onAppend(m)
	case AppendReply:
		n.onAppendReply(m)
	case Snapshot:
		n.onSnapshot(m)
	}
}

// Outbox returns the messages to send and clears them.
func (n *Node) Outbox() []Message {
	out := n.out
	n.out = nil
	return out
}

func (n *Node) Entry(index int) Entry {
	return n.log[index-n.base]
}

// Base is the last entry that's no longer in the log.
func (n *Node) Base() int {
	return n.base
}

// CaughtUp reports whether a leader's state is current once everything up
// to applied has been applied. Until its own first entry commits, a new
// leader can't tell which older ones did.
func (n *Node) CaughtUp(applied int) bool {
	return n.Role == Leader && applied >= n.first
}

func (n *Node) becomeFollower(term int) {
	if term > n.Term {
		n.Term = term
		n.VotedFor = 0
		n.saveVote()
	}
	n.Role = Follower
	n.votes = nil
}

func (n *Node) resetTimer() {
	n.elapsed = 0
	n.timeout = minTimeout + n.rand.Intn(maxTimeout-minTimeout)
}

// send fills in From and Term.
func (n *Node) send(m Message) {
	m.From, m.Term = n.ID, n.Term
	n.out = append(n.out, m)
}

func (n *Node) majority() int {
	return (len(n.peers)+1)/2 + 1
}

func (n *Node) last() int {
	return n.base + len(n.log) - 1
}

// If saving fails, carrying on could mean voting twice or losing an entry
// we said we had, so stop instead.
func (n *Node) saveVote() {
	if err := n.storage.SaveVote(n.Term, n.VotedFor); err != nil {
		panic(fmt.Sprintf("raft: saving vote: %v", err))
	}
}

func (n *Node) saveLog(index int) {
	if err := n.storage.SaveLog(index, n.log[index-n.base:]); err != nil {
		panic(fmt.Sprintf("raft: saving log: %v", err))
	}
}
