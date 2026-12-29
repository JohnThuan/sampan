package raft

// startElection asks everyone for their vote in a new term.
func (n *Node) startElection() {
	n.Role = Candidate
	n.leader = 0
	n.Term++
	n.VotedFor = n.ID
	n.votes = map[int]bool{n.ID: true}
	n.saveVote()
	n.resetTimer()
	for _, p := range n.peers {
		n.send(Message{Type: VoteRequest, To: p, Index: n.last(), LogTerm: n.Entry(n.last()).Term})
	}
	n.countVotes()
}

// onVoteRequest gives out at most one vote per term, and only to a node
// whose log is at least as up to date as ours. Committed entries are on a
// majority, so a candidate that's missing one can't win.
func (n *Node) onVoteRequest(m Message) {
	free := n.VotedFor == 0 || n.VotedFor == m.From
	ours := n.Entry(n.last()).Term
	upToDate := m.LogTerm > ours || (m.LogTerm == ours && m.Index >= n.last())

	ok := free && upToDate
	if ok {
		if n.VotedFor == 0 {
			n.VotedFor = m.From
			n.saveVote()
		}
		n.resetTimer()
	}
	n.send(Message{Type: VoteReply, To: m.From, OK: ok})
}

func (n *Node) onVoteReply(m Message) {
	if n.Role != Candidate || !m.OK {
		return
	}
	n.votes[m.From] = true
	n.countVotes()
}

func (n *Node) countVotes() {
	if n.count(n.votes) >= n.majority() {
		n.becomeLeader()
	}
}

func (n *Node) becomeLeader() {
	n.Role = Leader
	n.votes = nil
	n.quorum = 0
	n.heard, n.next, n.match, n.wait = map[int]bool{n.ID: true}, map[int]int{}, map[int]int{}, map[int]int{}
	for _, p := range n.peers {
		n.next[p] = n.last() + 1
	}
	// Entries from older terms only count as committed once one from this
	// term is on top of them, so add an empty one right away.
	n.first = n.last() + 1
	n.append(Entry{})
}
