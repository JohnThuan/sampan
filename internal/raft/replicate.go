package raft

import "sort"

// Propose adds an entry to the leader's log and returns its index. It isn't
// safe until Commit reaches that index with the same term.
func (n *Node) Propose(data []byte) (index int, ok bool) {
	if n.Role != Leader {
		return 0, false
	}
	return n.append(Entry{Data: data}), true
}

func (n *Node) append(e Entry) int {
	e.Term = n.Term
	n.log = append(n.log, e)
	index := n.last()
	n.saveLog(index)
	if e.Members != nil {
		n.updateMembers()
	}
	n.broadcast()
	n.advanceCommit()
	return index
}

func (n *Node) broadcast() {
	n.elapsed = 0
	for _, p := range n.peers {
		n.sendAppend(p)
	}
}

func (n *Node) sendAppend(peer int) {
	if n.next[peer] <= n.base {
		n.sendSnapshot(peer)
		return
	}
	prev := n.next[peer] - 1
	end := min(n.last(), prev+maxEntries)
	n.send(Message{
		Type: Append, To: peer, Index: prev, LogTerm: n.Entry(prev).Term,
		Entries: append([]Entry(nil), n.log[prev+1-n.base:end+1-n.base]...), Commit: n.Commit,
	})
}

// onAppend copies the leader's entries, but only if our log matches the
// leader's right up to where they start.
func (n *Node) onAppend(m Message) {
	n.becomeFollower(m.Term)
	n.leader = m.From
	n.resetTimer()

	if m.Index > n.last() {
		n.send(Message{Type: AppendReply, To: m.From, Index: n.last()})
		return
	}
	if m.Index < n.base {
		// Everything we dropped was committed, so skip to where our log
		// starts.
		n.send(Message{Type: AppendReply, To: m.From, Index: n.Commit, OK: true})
		return
	}
	if term := n.Entry(m.Index).Term; term != m.LogTerm {
		// Skip back over the whole bad term instead of one entry at a time.
		i := m.Index
		for i > n.Commit && n.Entry(i).Term == term {
			i--
		}
		n.send(Message{Type: AppendReply, To: m.From, Index: i})
		return
	}

	for i, e := range m.Entries {
		at := m.Index + 1 + i
		if at <= n.last() && n.Entry(at).Term == e.Term {
			continue // already have it; an old message must not cut off newer ones
		}
		if at <= n.Commit {
			panic("raft: leader tried to replace a committed entry")
		}
		keep := at - n.base
		n.log = append(n.log[:keep:keep], m.Entries[i:]...)
		n.saveLog(at)
		n.updateMembers() // the entries we cut off may have changed them too
		break
	}

	match := m.Index + len(m.Entries)
	n.Commit = max(n.Commit, min(m.Commit, match))
	n.send(Message{Type: AppendReply, To: m.From, Index: match, OK: true})
}

func (n *Node) onAppendReply(m Message) {
	if n.Role != Leader || !n.isMember(m.From) {
		return
	}
	n.heard[m.From] = true

	if !m.OK {
		n.next[m.From] = max(n.match[m.From]+1, min(n.next[m.From], m.Index+1))
		if n.next[m.From] > n.base || n.wait[m.From] <= 0 {
			n.sendAppend(m.From)
		}
		return
	}
	if m.Index <= n.match[m.From] {
		return
	}
	n.match[m.From] = m.Index
	n.next[m.From] = m.Index + 1
	n.advanceCommit()
	if n.next[m.From] <= n.last() {
		n.sendAppend(m.From)
	}
}

// advanceCommit finds the newest entry that a majority has.
func (n *Node) advanceCommit() {
	var have []int
	if n.isMember(n.ID) {
		have = append(have, n.last())
	}
	for _, p := range n.peers {
		have = append(have, n.match[p])
	}
	sort.Sort(sort.Reverse(sort.IntSlice(have)))
	index := have[n.majority()-1]

	// An older term's entry can still be replaced even when a majority has
	// it (figure 8 in the paper), so only count entries from our own term.
	if index > n.Commit && n.Entry(index).Term == n.Term {
		n.Commit = index
		if !n.isMember(n.ID) && n.membersAt <= n.Commit {
			// We were removed, and that's now final. Pass on the news first.
			n.broadcast()
			n.becomeFollower(n.Term)
		}
	}
}
