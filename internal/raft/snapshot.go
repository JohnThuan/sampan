package raft

import "fmt"

// Compact drops entries up to index from the log. The caller must have
// applied them already.
func (n *Node) Compact(index int) {
	if index <= n.base {
		return
	}
	term, members := n.Entry(index).Term, n.membersAsOf(index)
	if err := n.storage.Compact(index, term, members); err != nil {
		panic(fmt.Sprintf("raft: compacting: %v", err))
	}
	// Copy, so the old entries can be freed.
	n.log = append([]Entry{{Term: term}}, n.log[index+1-n.base:]...)
	n.base, n.baseMembers = index, members
}

// sendSnapshot is for a peer that needs entries we no longer have. It gets
// the whole state instead of the steps that led to it.
func (n *Node) sendSnapshot(peer int) {
	if n.wait[peer] > 0 {
		// It may still be working on the last one. An empty append keeps it
		// from starting an election meanwhile.
		n.send(Message{Type: Append, To: peer, Index: n.last(), LogTerm: n.Entry(n.last()).Term, Commit: n.Commit})
		return
	}
	n.wait[peer] = snapshotEvery
	index, data, err := n.storage.Snapshot()
	if err != nil {
		panic(fmt.Sprintf("raft: taking a snapshot: %v", err))
	}
	n.send(Message{Type: Snapshot, To: peer, Index: index, LogTerm: n.Entry(index).Term, State: data, Members: n.membersAsOf(index)})
}

func (n *Node) onSnapshot(m Message) {
	n.becomeFollower(m.Term)
	n.leader = m.From
	n.resetTimer()

	if m.Index > n.Commit {
		// If our log already goes past the snapshot and agrees with it, keep
		// the rest. We may have told a leader that we have those entries.
		keep := m.Index <= n.last() && n.Entry(m.Index).Term == m.LogTerm
		if err := n.storage.Restore(m, keep); err != nil {
			panic(fmt.Sprintf("raft: restoring a snapshot: %v", err))
		}
		log := []Entry{{Term: m.LogTerm}}
		if keep {
			log = append(log, n.log[m.Index+1-n.base:]...)
		}
		n.log, n.base, n.Commit, n.baseMembers = log, m.Index, m.Index, m.Members
		n.updateMembers()
	}
	n.send(Message{Type: AppendReply, To: m.From, Index: n.Commit, OK: true})
}
