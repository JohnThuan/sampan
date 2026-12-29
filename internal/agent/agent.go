package agent

import (
	"log"
	"strconv"
	"sync"
	"time"

	"github.com/JohnThuan/sampan/internal/api"
	"github.com/JohnThuan/sampan/internal/health"
	"github.com/JohnThuan/sampan/internal/runtime"
	"github.com/JohnThuan/sampan/internal/state"
)

type Agent struct {
	Node    string
	CPU     int
	MemMB   int
	GPU     int
	Client  *api.Client
	Runtime runtime.Runtime

	// DrainTime is how long a task keeps serving after it leaves the
	// registry, so the load balancer can move on and requests can finish.
	DrainTime time.Duration

	mu      sync.Mutex
	busy    map[string]bool
	ready   map[string]bool
	boot    string
	seq     int
	renewed time.Time
	wg      sync.WaitGroup
}

// Beat sends one heartbeat, then starts and stops containers to match the
// reply. If the control plane can't be reached, everything keeps running
// (except singletons, see CheckLease).
func (a *Agent) Beat() error {
	// Busy tasks are read first: one that finishes in between then shows up
	// in the container list instead of in neither.
	if a.boot == "" {
		a.boot = strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	a.seq++
	req := api.HeartbeatRequest{
		Node: a.Node, Boot: a.boot, Seq: a.seq, CPU: a.CPU, MemMB: a.MemMB, GPU: a.GPU,
		Running: []api.RunningTask{}, Present: a.busyTasks(),
	}
	containers, err := a.Runtime.List()
	if err != nil {
		return err
	}
	running := map[string]bool{}
	for _, c := range containers {
		req.Present = append(req.Present, c.ID)
		if c.Running {
			running[c.ID] = true
			req.Running = append(req.Running, api.RunningTask{ID: c.ID, Addr: c.Addr, Ready: a.isReady(c)})
		}
	}

	// The lease counts from when we sent the request, not when the reply
	// came back, so we always give up before the control plane does.
	sent := time.Now()
	resp, err := a.Client.Heartbeat(req)
	if err != nil {
		return err
	}
	a.mu.Lock()
	a.renewed = sent
	a.mu.Unlock()

	wanted := map[string]bool{}
	for _, t := range resp.Tasks {
		wanted[t.ID] = true
		if t.Problem != "" && !running[t.ID] {
			log.Printf("can't start %s: %s", t.ID, t.Problem)
		} else if !running[t.ID] {
			a.do(t.ID, "start", func() error { return a.Runtime.Start(t) })
		}
	}
	for _, c := range containers {
		if !wanted[c.ID] {
			a.do(c.ID, "stop", func() error {
				if c.Running && c.Addr != "" {
					time.Sleep(a.DrainTime)
				}
				return a.Runtime.Stop(c.ID)
			})
		}
	}
	return nil
}

// CheckLease kills this node's singletons once the lease has run out. By
// then the control plane may be starting a copy somewhere else.
func (a *Agent) CheckLease() error {
	a.mu.Lock()
	expired := time.Since(a.renewed) > state.LeaseTTL
	a.mu.Unlock()
	if !expired {
		return nil
	}
	containers, err := a.Runtime.List()
	if err != nil {
		return err
	}
	for _, c := range containers {
		if c.Singleton && c.Running {
			log.Printf("lease expired, killing %s", c.ID)
			if err := a.Runtime.Kill(c.ID); err != nil {
				return err
			}
		}
	}
	return nil
}

// isReady stays true after the first pass. From then on the load balancer
// does the health checking.
func (a *Agent) isReady(c runtime.Container) bool {
	if c.Addr == "" || a.ready[c.ID] {
		return true
	}
	if !health.Check(c.Addr, c.Health, 200*time.Millisecond) {
		return false
	}
	if a.ready == nil {
		a.ready = map[string]bool{}
	}
	a.ready[c.ID] = true
	return true
}

func (a *Agent) busyTasks() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	ids := []string{}
	for id := range a.busy {
		ids = append(ids, id)
	}
	return ids
}

// do runs slow work in the background. A long image pull must not block
// heartbeats, or the node would look dead.
func (a *Agent) do(id, what string, fn func() error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.busy[id] {
		return
	}
	if a.busy == nil {
		a.busy = map[string]bool{}
	}
	a.busy[id] = true

	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		log.Printf("%s %s", what, id)
		if err := fn(); err != nil {
			log.Printf("%s %s: %v", what, id, err)
		}
		a.mu.Lock()
		delete(a.busy, id)
		a.mu.Unlock()
	}()
}
