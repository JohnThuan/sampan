package raft

import "testing"

// A node in a group of three with two entries from term 1.
func stepNode() (*Node, *disk) {
	d := &disk{saved: Saved{Term: 1, Members: group(3), Log: []Entry{{Term: 1}, {Term: 1}}}}
	return New(1, d.saved, d, 1), d
}

func TestStep1(t *testing.T) {
	n, d := stepNode()
	n.elapsed = 99
	n.startElection()
	if n.Role != Candidate || n.Term != 2 {
		t.Fatalf("got %s in term %d, want candidate in term 2", n.Role, n.Term)
	}
	if n.VotedFor != 1 || !n.votes[1] {
		t.Fatal("a candidate votes for itself")
	}
	if d.saved.Term != 2 || d.saved.VotedFor != 1 {
		t.Fatal("the vote isn't on disk, so a restart could vote twice")
	}
	if n.elapsed != 0 {
		t.Fatal("the timer wasn't reset")
	}
	out := n.Outbox()
	if len(out) != 2 {
		t.Fatalf("sent %d messages, want one to each of the 2 others", len(out))
	}
	for _, m := range out {
		if m.Type != VoteRequest || m.Term != 2 || m.Index != 2 || m.LogTerm != 1 {
			t.Fatalf("wrong request: %+v", m)
		}
	}
}

func TestStep2(t *testing.T) {
	for _, tc := range []struct {
		name           string
		index, logTerm int
		want           bool
	}{
		{"same log", 2, 1, true},
		{"longer log", 5, 1, true},
		{"shorter log", 1, 1, false},
		{"shorter but newer term", 1, 2, true},
		{"longer but older term", 9, 0, false},
	} {
		n, d := stepNode()
		n.Step(Message{Type: VoteRequest, From: 2, Term: 3, Index: tc.index, LogTerm: tc.logTerm})
		out := n.Outbox()
		if len(out) != 1 || out[0].Type != VoteReply || out[0].To != 2 {
			t.Fatalf("%s: always reply once, got %+v", tc.name, out)
		}
		if out[0].OK != tc.want {
			t.Fatalf("%s: voted %v, want %v", tc.name, out[0].OK, tc.want)
		}
		if tc.want && d.saved.VotedFor != 2 {
			t.Fatalf("%s: said yes without saving it", tc.name)
		}
	}

	n, _ := stepNode()
	vote := func(from int) bool {
		n.elapsed = 5
		n.Step(Message{Type: VoteRequest, From: from, Term: 3, Index: 2, LogTerm: 1})
		return n.Outbox()[0].OK
	}
	if !vote(2) {
		t.Fatal("first vote refused")
	}
	if n.elapsed != 0 {
		t.Fatal("voting for someone should reset the timer")
	}
	if !vote(2) {
		t.Fatal("same node asked again, so the answer should still be yes")
	}
	if vote(3) {
		t.Fatal("voted for two nodes in one term")
	}
}

func TestStep3(t *testing.T) {
	n, _ := stepNode()
	n.startElection()
	yes := Message{Type: VoteReply, From: 2, Term: 2, OK: true}

	n.Step(Message{Type: VoteReply, From: 2, Term: 2})
	if n.Role != Candidate {
		t.Fatal("counted a no")
	}
	n.Step(Message{Type: PreVoteReply, From: 2, Term: 2, OK: true})
	if n.Role != Candidate {
		t.Fatal("counted a pre-vote as a real vote")
	}
	n.Step(yes)
	if n.Role != Leader {
		t.Fatal("2 of 3 votes should be enough")
	}
	last := n.last()
	n.Step(Message{Type: VoteReply, From: 3, Term: 2, OK: true})
	if n.Role != Leader || n.last() != last {
		t.Fatal("a late vote made it become leader again")
	}

	// In a group of five, the same vote twice isn't two votes.
	d := &disk{saved: Saved{Members: group(5)}}
	n = New(1, d.saved, d, 1)
	n.startElection()
	yes.Term = 1
	n.Step(yes)
	n.Step(yes)
	if n.Role != Candidate {
		t.Fatal("counted one node's vote twice")
	}
}

func TestStep4(t *testing.T) {
	n, d := stepNode()
	n.startPreVote()
	if n.Role != Candidate || n.Term != 1 || d.saved.Term != 1 || n.VotedFor != 0 {
		t.Fatalf("a pre-vote is only a question, but now: %s, term %d, voted for %d", n.Role, n.Term, n.VotedFor)
	}
	if out := n.Outbox(); len(out) != 2 || out[0].Type != PreVoteRequest {
		t.Fatalf("want 2 pre-vote requests, got %+v", out)
	}
	n.Step(Message{Type: PreVoteReply, From: 2, Term: 1, OK: true})
	if n.Role != Candidate || n.Term != 2 {
		t.Fatalf("a won pre-vote should start the real election, got %s in term %d", n.Role, n.Term)
	}

	n, _ = stepNode()
	ask := Message{Type: PreVoteRequest, From: 2, Term: 1, Index: 2, LogTerm: 1}
	n.Step(ask)
	if out := n.Outbox(); len(out) != 1 || out[0].Type != PreVoteReply || !out[0].OK || n.VotedFor != 0 {
		t.Fatalf("want a yes that uses up no vote, got %+v", out)
	}
	n.Step(Message{Type: Append, From: 3, Term: 1, Index: 2, LogTerm: 1})
	n.Outbox()
	n.Step(ask)
	if n.Outbox()[0].OK {
		t.Fatal("said yes while there's a working leader")
	}
}
