package raft

// startPreVote asks if we'd win an election before really calling one. A node
// that can't win then never raises the term, which would interrupt the others
// or use up its own vote.
func (n *Node) startPreVote() {
	n.Role = Candidate
	n.asking = true
	n.leader = 0
	n.votes = map[int]bool{n.ID: true}
	n.resetTimer()
	n.askForVotes(PreVoteRequest)
	n.countVotes()
}

// onPreVoteRequest is only a question, so nothing changes on our side.
func (n *Node) onPreVoteRequest(m Message) {
	n.send(Message{Type: PreVoteReply, To: m.From, OK: n.upToDate(m) && !n.hasLeader()})
}

func (n *Node) askForVotes(kind MsgType) {
	for _, p := range n.peers {
		n.send(Message{Type: kind, To: p, Index: n.last(), LogTerm: n.Entry(n.last()).Term})
	}
}

// upToDate reports whether the sender's log is at least as new as ours.
func (n *Node) upToDate(m Message) bool {
	ours := n.Entry(n.last()).Term
	return m.LogTerm > ours || (m.LogTerm == ours && m.Index >= n.last())
}

// startElection asks everyone for their vote in a new term.
func (n *Node) startElection() {
	n.asking = false
	n.Term++
	n.VotedFor = n.ID
	n.votes = map[int]bool{n.ID: true}
	n.saveVote()
	n.resetTimer()
	n.askForVotes(VoteRequest)
	n.countVotes()
}

// onVoteRequest gives out at most one vote per term, and only to a node
// whose log is at least as up to date as ours. Committed entries are on a
// majority, so a candidate that's missing one can't win.
func (n *Node) onVoteRequest(m Message) {
	free := n.VotedFor == 0 || n.VotedFor == m.From
	ok := free && n.upToDate(m)
	if ok {
		if n.VotedFor == 0 {
			n.VotedFor = m.From
			n.saveVote()
		}
		n.resetTimer()
	}
	n.send(Message{Type: VoteReply, To: m.From, OK: ok})
}

func (n *Node) onVoteReply(m Message, pre bool) {
	if n.Role != Candidate || n.asking != pre || !m.OK {
		return
	}
	n.votes[m.From] = true
	n.countVotes()
}

func (n *Node) countVotes() {
	if n.count(n.votes) < n.majority() {
		return
	}
	if n.asking {
		n.startElection()
	} else {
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
