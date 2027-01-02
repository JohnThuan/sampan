package raft

// Step 1. Run for leader in a new term.
//
// Before asking anyone, update this node: Role, asking (false), leader (0),
// Term, VotedFor and votes. Who does a candidate vote for? Then save the vote
// and reset the timer.
//
// After that, askForVotes(VoteRequest) and countVotes().
func (n *Node) startElection() {
}

// Also step 1. Send this kind of message to everyone in n.peers, with Index
// and LogTerm set to our last entry. n.last() is its index, n.Entry(i) gets it.
func (n *Node) askForVotes(kind MsgType) {
}

// Step 2. Is the sender's log at least as new as ours?
//
// A higher last term wins. If the terms are the same, the longer log wins.
func (n *Node) upToDate(m Message) bool {
	return false
}

// Also step 2. Decide if m.From gets our vote, and always send a VoteReply.
//
// One vote per term, and only for a node that's up to date. What if the same
// node asks twice? What has to happen before we reply yes, in case we crash
// right after? And should we still be about to start our own election?
func (n *Node) onVoteRequest(m Message) {
}

// Step 3. Count a yes. pre is true if it answers a pre-vote (ignore the reply
// if that's not what we're asking for right now).
//
// Replies can come twice, or after the election is already over.
func (n *Node) onVoteReply(m Message, pre bool) {
}

// Also step 3. With a majority, become leader. In step 4 there's one more
// case here. n.count(n.votes) only counts votes from current members.
func (n *Node) countVotes() {
}

// This one is given, since it's mostly setting up the leader's lists. Be able
// to say why it adds an empty entry, though.
func (n *Node) becomeLeader() {
	n.Role = Leader
	n.votes = nil
	n.quorum = 0
	n.heard, n.next, n.match, n.wait = map[int]bool{n.ID: true}, map[int]int{}, map[int]int{}, map[int]int{}
	for _, p := range n.peers {
		n.next[p] = n.last() + 1
	}
	n.first = n.last() + 1
	n.append(Entry{})
}

// Step 4. Ask "would you vote for me?" before a real election.
//
// Like startElection, but asking is true, and Term and VotedFor don't change.
// A majority of yes answers then starts the real election.
func (n *Node) startPreVote() {
	n.startElection() // replace this
}

// Also step 4. Answer a pre-vote with a PreVoteReply. Nothing on this node
// changes. Say no if we still have a leader (n.hasLeader()).
func (n *Node) onPreVoteRequest(m Message) {
}
