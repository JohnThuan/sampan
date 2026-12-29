package raft

import (
	"errors"
	"maps"
	"sort"
)

var (
	errNotLeader = errors.New("not the leader")
	errBusy      = errors.New("the last change of members isn't finished yet")
	errOneByOne  = errors.New("members can only be added or removed one at a time")
)

// Members returns who's in the cluster, with their addresses.
func (n *Node) Members() map[int]string {
	return maps.Clone(n.members)
}

// ProposeMembers changes who's in the cluster, by one member at a time. Any
// majority of the old group and any majority of the new one then share a
// node, so the two can't each elect a leader.
func (n *Node) ProposeMembers(members map[int]string) (index int, err error) {
	if n.Role != Leader {
		return 0, errNotLeader
	}
	// A new leader has to commit an entry of its own first. Without that, two
	// leaders in a row could each start from a different change that never
	// finished, and then their groups may not overlap.
	if n.Commit < n.first || n.membersAt > n.Commit {
		return 0, errBusy
	}
	changed := 0
	for id := range members {
		if !n.isMember(id) {
			changed++
		}
	}
	for id, addr := range n.members {
		if members[id] != addr {
			changed++
		}
	}
	if changed != 1 || len(members) == 0 {
		return 0, errOneByOne
	}
	return n.append(Entry{Members: maps.Clone(members)}), nil
}

func (n *Node) isMember(id int) bool {
	_, ok := n.members[id]
	return ok
}

// count returns how many of these are members right now.
func (n *Node) count(ids map[int]bool) int {
	c := 0
	for id := range ids {
		if n.isMember(id) {
			c++
		}
	}
	return c
}

func (n *Node) membersAsOf(index int) map[int]string {
	for i := index; i > n.base; i-- {
		if m := n.Entry(i).Members; m != nil {
			return m
		}
	}
	return n.baseMembers
}

// updateMembers has to run whenever entries are added to or cut from the log.
func (n *Node) updateMembers() {
	n.members, n.membersAt = n.baseMembers, n.base
	for i := n.last(); i > n.base; i-- {
		if m := n.Entry(i).Members; m != nil {
			n.members, n.membersAt = m, i
			break
		}
	}
	n.peers = nil
	for id := range n.members {
		if id == n.ID {
			continue
		}
		n.peers = append(n.peers, id)
		if n.Role == Leader && n.next[id] == 0 {
			n.next[id] = n.last() + 1
		}
	}
	sort.Ints(n.peers)
}
