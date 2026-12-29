// Package cluster runs Raft over HTTP and applies what it agrees on to the
// store. With no peers it's a majority of one, and everything still works.
package cluster

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"sync"
	"time"

	"github.com/JohnThuan/sampan/internal/raft"
	"github.com/JohnThuan/sampan/internal/state"
)

const urlHeader = "X-Sampan-URL"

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
	url     string
	outbox  map[int]outbox
	inbox   chan envelope
	urls    map[int]string // of everyone who has written to us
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
	members map[int]string
}

type proposal struct {
	data    []byte
	members map[int]string // set instead of data to change the members
	term    int
	done    chan error
}

type envelope struct {
	raft.Message
	url string // of the sender
}

type outbox struct {
	url   string
	queue chan raft.Message
}

// Start runs the control plane with this id, reachable at url. members is
// the group to start a new cluster with. It's ignored if the store already
// knows its group. Without any members it waits to be added to one.
func Start(id int, url string, members map[int]string, token string, store *state.Store) (*Cluster, error) {
	saved, err := store.LoadRaft()
	if err != nil {
		return nil, err
	}
	if saved.Members == nil && len(saved.Log) == 0 && len(members) > 0 {
		if err := store.SaveMembers(members); err != nil {
			return nil, err
		}
		saved.Members = members
	}
	c := &Cluster{
		Store: store, applied: saved.Applied, token: token, url: url,
		outbox: map[int]outbox{}, inbox: make(chan envelope, 256), urls: map[int]string{},
		propose: make(chan proposal), waiting: map[int]proposal{},
		acked: map[int]time.Time{}, seen: map[string]time.Time{},
		stop: make(chan struct{}), stopped: make(chan struct{}),
	}
	c.node = raft.New(id, saved, store, time.Now().UnixNano())
	c.members = c.node.Members()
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
			c.urls[m.From] = m.url
			c.node.Step(m.Message)
			if m.Type == raft.AppendReply && c.node.Role == raft.Leader && m.Term == c.node.Term {
				c.mu.Lock()
				c.acked[m.From] = time.Now()
				c.mu.Unlock()
			}
		case p := <-c.propose:
			var index int
			ok := true
			if p.members != nil {
				var err error
				if index, err = c.node.ProposeMembers(p.members); err != nil {
					p.done <- err
					break
				}
			} else if index, ok = c.node.Propose(p.data); !ok {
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
	members := c.node.Members()
	for _, m := range c.node.Outbox() {
		// A node that's just joining isn't in the group it knows of yet, and
		// neither is the leader that's writing to it.
		url := members[m.To]
		if url == "" {
			url = c.urls[m.To]
		}
		if url != "" {
			c.post(url, m)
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
	c.members = members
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
	fresh := 0
	for id := range c.members {
		if id == c.node.ID || time.Since(c.acked[id]) < freshFor {
			fresh++
		}
	}
	return c.leading && fresh > len(c.members)/2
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
	return c.commit(proposal{data: data})
}

// Members returns the control planes and their URLs.
func (c *Cluster) Members() map[int]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.members)
}

func (c *Cluster) ID() int {
	return c.node.ID
}

// AddMember adds a control plane. It should be up already, since it counts
// toward the majority right away.
func (c *Cluster) AddMember(id int, url string) error {
	return c.changeMembers(func(m map[int]string) error {
		if m[id] != "" {
			return fmt.Errorf("control plane %d already exists", id)
		}
		m[id] = url
		return nil
	})
}

func (c *Cluster) RemoveMember(id int) error {
	return c.changeMembers(func(m map[int]string) error {
		if m[id] == "" {
			return fmt.Errorf("no control plane %d", id)
		}
		if len(m) == 1 {
			return errors.New("can't remove the last control plane")
		}
		delete(m, id)
		return nil
	})
}

func (c *Cluster) changeMembers(change func(map[int]string) error) error {
	c.update.Lock()
	defer c.update.Unlock()
	if !c.Leading() {
		return ErrNotLeader
	}
	members := c.Members()
	if err := change(members); err != nil {
		return err
	}
	return c.commit(proposal{members: members})
}

func (c *Cluster) commit(p proposal) error {
	p.done = make(chan error, 1)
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
	m := envelope{url: r.Header.Get(urlHeader)}
	if err := json.NewDecoder(r.Body).Decode(&m.Message); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if m.url == "" || m.From < 1 || m.To != c.node.ID {
		http.Error(w, "wrong cluster member", http.StatusBadRequest)
		return
	}
	select {
	case c.inbox <- m:
	case <-r.Context().Done():
	}
}

// post queues a message. Only run calls it.
func (c *Cluster) post(url string, m raft.Message) {
	out := c.outbox[m.To]
	if out.url != url {
		if out.queue != nil {
			close(out.queue)
		}
		out = outbox{url: url, queue: make(chan raft.Message, 64)}
		c.outbox[m.To] = out
		go c.deliver(url, out.queue)
	}
	select {
	case out.queue <- m:
	default: // that peer is slow or gone, and raft will try again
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
		req.Header.Set(urlHeader, c.url)
		resp, err := client.Do(req)
		if err != nil {
			// Whatever queued up meanwhile is old news by now.
			for old := len(queue); old > 0; old-- {
				<-queue
			}
			continue
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
}
