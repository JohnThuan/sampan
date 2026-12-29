// Package cluster runs Raft over HTTP and applies what it agrees on to the
// store. With no peers it's a majority of one, and everything still works.
package cluster

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/JohnThuan/sampan/internal/raft"
	"github.com/JohnThuan/sampan/internal/state"
)

const (
	tickEvery = 100 * time.Millisecond // so elections start after 1 to 2 s
	// A leader answers only while a majority replied this recently.
	freshFor      = 2 * time.Second
	commitTimeout = 2 * time.Second
	sendTimeout   = time.Second
)

// The log is cut back to keepEntries once it's twice that long. What's left
// lets a control plane that was only gone briefly catch up without needing
// a whole snapshot. It's a variable so tests can make it tiny.
var keepEntries = 1000

var (
	ErrNotLeader = errors.New("not the leader")
	errLost      = errors.New("lost the leadership before the change was saved")
	errTimeout   = errors.New("no majority to save the change")
)

type Cluster struct {
	Store *state.Store

	node    *raft.Node
	applied int
	token   string
	outbox  map[int]chan raft.Message
	inbox   chan raft.Message
	propose chan proposal
	waiting map[int]proposal
	stop    chan struct{}
	stopped chan struct{}

	update sync.Mutex // one Update at a time

	mu      sync.Mutex // everything below
	leading bool
	since   time.Time
	acked   map[int]time.Time
	seen    map[string]time.Time
	size    int
}

type proposal struct {
	data []byte
	term int
	done chan error
}

// Start runs the control plane with this id. peers maps the others' ids to
// their URLs.
func Start(id int, peers map[int]string, token string, store *state.Store) (*Cluster, error) {
	saved, err := store.LoadRaft()
	if err != nil {
		return nil, err
	}
	c := &Cluster{
		Store: store, applied: saved.Applied, token: token, size: len(peers) + 1,
		outbox: map[int]chan raft.Message{}, inbox: make(chan raft.Message, 256),
		propose: make(chan proposal), waiting: map[int]proposal{},
		acked: map[int]time.Time{}, seen: map[string]time.Time{},
		stop: make(chan struct{}), stopped: make(chan struct{}),
	}
	var ids []int
	for peer, url := range peers {
		ids = append(ids, peer)
		c.outbox[peer] = make(chan raft.Message, 64)
		go c.deliver(url, c.outbox[peer])
	}
	c.node = raft.New(id, ids, saved, store, time.Now().UnixNano())
	go c.run()
	return c, nil
}

// Stop ends the control plane. Nothing touches the store after it returns.
func (c *Cluster) Stop() {
	close(c.stop)
	<-c.stopped
}

// run is the only goroutine that touches the raft node.
func (c *Cluster) run() {
	defer close(c.stopped)
	ticks := time.NewTicker(tickEvery)
	defer ticks.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-ticks.C:
			c.node.Tick()
		case m := <-c.inbox:
			c.node.Step(m)
			if m.Type == raft.AppendReply && c.node.Role == raft.Leader && m.Term == c.node.Term {
				c.mu.Lock()
				c.acked[m.From] = time.Now()
				c.mu.Unlock()
			}
		case p := <-c.propose:
			index, ok := c.node.Propose(p.data)
			if !ok {
				p.done <- ErrNotLeader
				break
			}
			p.term = c.node.Term
			c.waiting[index] = p
		}
		c.after()
	}
}

// after deals with whatever the last step changed.
func (c *Cluster) after() {
	for _, m := range c.node.Outbox() {
		select {
		case c.outbox[m.To] <- m:
		default: // that peer is slow or gone, and raft will try again
		}
	}

	if c.applied < c.node.Base() {
		log.Printf("control plane %d: caught up from a snapshot at entry %d", c.node.ID, c.node.Base())
		c.applied = c.node.Base()
	}
	for c.applied < c.node.Commit {
		c.applied++
		e := c.node.Entry(c.applied)
		var cmds []state.Cmd
		if e.Data != nil {
			if err := json.Unmarshal(e.Data, &cmds); err != nil {
				log.Fatalf("entry %d: %v", c.applied, err)
			}
		}
		// Skipping an entry would leave this copy different from the rest.
		if err := c.Store.Apply(c.applied, cmds); err != nil {
			log.Fatalf("entry %d: %v", c.applied, err)
		}
		if p, ok := c.waiting[c.applied]; ok {
			delete(c.waiting, c.applied)
			if p.term == e.Term {
				p.done <- nil
			} else {
				p.done <- errLost
			}
		}
	}

	if c.applied-c.node.Base() >= 2*keepEntries {
		c.node.Compact(c.applied - keepEntries)
	}

	leading := c.node.CaughtUp(c.applied)
	c.mu.Lock()
	was := c.leading
	c.leading = leading
	if leading && !was {
		c.since = time.Now()
		c.seen = map[string]time.Time{}
	}
	c.mu.Unlock()
	if leading != was {
		log.Printf("control plane %d: leading=%v, term %d", c.node.ID, leading, c.node.Term)
	}
	if c.node.Role != raft.Leader {
		for index, p := range c.waiting {
			delete(c.waiting, index)
			p.done <- errLost
		}
	}
}

// Leading reports whether this control plane may answer for the cluster. A
// leader that was cut off doesn't know it's been replaced, so having heard
// from a majority just now is part of it.
func (c *Cluster) Leading() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	fresh := 1
	for _, at := range c.acked {
		if time.Since(at) < freshFor {
			fresh++
		}
	}
	return c.leading && fresh > c.size/2
}

// Update runs fn to work out some changes from the current state, and
// returns once a majority has saved them.
func (c *Cluster) Update(fn func() ([]state.Cmd, error)) error {
	c.update.Lock()
	defer c.update.Unlock()
	if !c.Leading() {
		return ErrNotLeader
	}
	cmds, err := fn()
	if err != nil || len(cmds) == 0 {
		return err
	}
	data, err := json.Marshal(cmds)
	if err != nil {
		return err
	}
	p := proposal{data: data, done: make(chan error, 1)}
	select {
	case c.propose <- p:
	case <-c.stopped:
		return ErrNotLeader
	}
	select {
	case err := <-p.done:
		return err
	case <-time.After(commitTimeout):
		return errTimeout
	}
}

// Saw records a heartbeat. This stays in the leader's memory, because saving
// every heartbeat on every machine would be a lot of writes for nothing.
func (c *Cluster) Saw(node string, at time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seen[node] = at
}

// LastSeen returns when a node last checked in, and whether it has at all.
// A new leader has heard from nobody yet, so silence counts from when it
// took over.
func (c *Cluster) LastSeen(node string) (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if at, ok := c.seen[node]; ok {
		return at, true
	}
	return c.since, false
}

// Receive handles messages from the other control planes.
func (c *Cluster) Receive(w http.ResponseWriter, r *http.Request) {
	var m raft.Message
	if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if c.outbox[m.From] == nil || m.To != c.node.ID {
		http.Error(w, "wrong cluster member", http.StatusBadRequest)
		return
	}
	select {
	case c.inbox <- m:
	case <-r.Context().Done():
	}
}

func (c *Cluster) deliver(url string, queue chan raft.Message) {
	client := &http.Client{Timeout: sendTimeout}
	for m := range queue {
		body, err := json.Marshal(m)
		if err != nil {
			log.Printf("raft message: %v", err)
			continue
		}
		req, err := http.NewRequest("POST", url+"/raft", bytes.NewReader(body))
		if err != nil {
			log.Printf("raft message: %v", err)
			continue
		}
		req.Header.Set("Authorization", "Bearer "+c.token)
		resp, err := client.Do(req)
		if err != nil {
			// Whatever queued up meanwhile is old news by now.
			for len(queue) > 0 {
				<-queue
			}
			continue
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
}
