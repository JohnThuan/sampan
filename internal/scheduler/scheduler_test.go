package scheduler

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/JohnThuan/sampan/internal/state"
)

type cluster struct {
	t     *testing.T
	store *state.Store
	sched *Scheduler
	now   time.Time
	seen  map[string]time.Time
	index int
}

func newCluster(t *testing.T, jobs ...state.Job) *cluster {
	store, err := state.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	c := &cluster{t: t, store: store, now: time.Unix(1000, 0), seen: map[string]time.Time{}}
	c.sched = &Scheduler{Store: store, LastSeen: func(n string) (time.Time, bool) {
		at, ok := c.seen[n]
		return at, ok
	}}
	for _, j := range jobs {
		c.apply(state.Cmd{Op: state.SaveJob, Job: &j})
	}
	return c
}

func (c *cluster) apply(cmds ...state.Cmd) {
	c.t.Helper()
	c.index++
	c.check(c.store.Apply(c.index, cmds))
}

func (c *cluster) check(err error) {
	c.t.Helper()
	if err != nil {
		c.t.Fatal(err)
	}
}

// run advances the clock one second at a time with only these nodes up.
func (c *cluster) run(seconds int, nodes ...string) {
	c.t.Helper()
	for i := 0; i < seconds; i++ {
		c.now = c.now.Add(time.Second)
		for _, n := range nodes {
			if _, known := c.seen[n]; !known {
				c.apply(state.Cmd{Op: state.SaveNode, Node: &state.Node{Name: n, CPU: 2000, MemMB: 2048}})
			}
			c.seen[n] = c.now
		}
		cmds, err := c.sched.Plan(c.now)
		c.check(err)
		c.apply(cmds...)
	}
}

func (c *cluster) tasks(states ...state.TaskState) []state.Task {
	c.t.Helper()
	all, err := c.store.LiveTasks()
	c.check(err)
	var out []state.Task
	for _, t := range all {
		for _, s := range states {
			if t.State == s {
				out = append(out, t)
			}
		}
	}
	return out
}

// settle plays the agents: pending tasks start, stopping ones go away.
func (c *cluster) settle() {
	c.t.Helper()
	for _, t := range c.tasks(state.Pending) {
		c.apply(state.Cmd{Op: state.MarkRunning, ID: t.ID, At: c.now})
	}
	for _, t := range c.tasks(state.Stopping) {
		c.apply(state.Cmd{Op: state.MarkStopped, ID: t.ID, At: c.now})
	}
}

func (c *cluster) want(n int, states ...state.TaskState) {
	c.t.Helper()
	if got := c.tasks(states...); len(got) != n {
		c.t.Fatalf("want %d %v, got %+v", n, states, got)
	}
}

func TestSlowStartDoesNotDoubleStart(t *testing.T) {
	c := newCluster(t, state.Job{Name: "twistd", Replicas: 3})
	c.run(10, "A", "B", "C")
	c.want(3, state.Pending)
}

func TestNodeDiesAndComesBack(t *testing.T) {
	c := newCluster(t, state.Job{Name: "twistd", Replicas: 3})
	c.run(1, "A", "B", "C")
	c.settle()

	c.run(3, "A", "C")
	c.want(3, state.Running) // B is late but not dead yet

	c.run(1, "A", "C")
	c.settle()
	c.want(4, state.Running) // B's old task plus its replacement

	c.run(1, "A", "B", "C")
	c.want(3, state.Running)
	c.want(1, state.Stopping)
}

func TestStuckStartIsReplaced(t *testing.T) {
	c := newCluster(t, state.Job{Name: "twistd", Replicas: 1})
	c.run(1, "A")
	old := c.tasks(state.Pending)[0].ID

	c.run(61, "A")
	c.want(1, state.Pending)
	if c.tasks(state.Pending)[0].ID == old {
		t.Fatal("stuck task was not replaced")
	}
	c.apply(state.Cmd{Op: state.MarkRunning, ID: old, At: c.now})
	c.want(0, state.Running)
}

func TestSingletonWaitsOutTheLease(t *testing.T) {
	c := newCluster(t, state.Job{Name: "queueoke", Replicas: 1, Singleton: true})
	c.run(1, "A")
	c.settle()

	c.run(15, "B")
	c.want(1, state.Running)
	c.want(0, state.Pending)

	c.run(1, "B")
	c.want(1, state.Pending)
}

func TestDrainStartsReplacementFirst(t *testing.T) {
	c := newCluster(t, state.Job{Name: "twistd", Replicas: 2})
	c.run(1, "A", "B")
	c.settle()

	c.apply(state.Cmd{Op: state.DrainNode, ID: "A"})
	c.run(3, "A", "B")
	c.want(2, state.Running)
	c.want(1, state.Pending)
	c.want(0, state.Stopping)

	c.settle()
	c.run(1, "A", "B")
	c.want(2, state.Running)
	for _, task := range c.tasks(state.Running) {
		if task.Node == "A" {
			t.Fatal("task left on the draining node")
		}
	}
}

func TestUpdateOnFullClusterGoesOneAtATime(t *testing.T) {
	job := state.Job{Name: "twistd", Image: "v1", Replicas: 2, CPU: 2000}
	c := newCluster(t, job)
	c.run(1, "A", "B")
	c.settle()

	job.Image = "v2"
	c.apply(state.Cmd{Op: state.SaveJob, Job: &job})
	for i := 0; i < 10; i++ {
		c.run(1, "A", "B")
		if up := len(c.tasks(state.Running)); up < 1 {
			t.Fatal("no copies left running")
		}
		c.settle()
	}
	c.want(2, state.Running)
	for _, task := range c.tasks(state.Running) {
		if task.Version != 2 {
			t.Fatalf("still on the old version: %+v", task)
		}
	}
}

func TestSingletonUpdateNeverOverlaps(t *testing.T) {
	job := state.Job{Name: "queueoke", Image: "v1", Replicas: 1, Singleton: true}
	c := newCluster(t, job)
	c.run(1, "A", "B")
	c.settle()

	job.Image = "v2"
	c.apply(state.Cmd{Op: state.SaveJob, Job: &job})
	c.run(5, "A", "B")
	c.want(1, state.Stopping)
	c.want(0, state.Pending)

	c.settle()
	c.run(1, "A", "B")
	c.want(1, state.Pending)
}

func TestVolumeKeepsAJobOnItsNode(t *testing.T) {
	c := newCluster(t, state.Job{Name: "db", Replicas: 1, Singleton: true, Volumes: []string{"data:/data"}})
	c.run(1, "A", "B")
	c.settle()
	home := c.tasks(state.Running)[0].Node
	other := map[string]string{"A": "B", "B": "A"}[home]

	// Draining can't move it, so it has to keep running.
	c.apply(state.Cmd{Op: state.DrainNode, ID: home})
	c.run(5, "A", "B")
	c.want(1, state.Running)
	c.apply(state.Cmd{Op: state.UndrainNode, ID: home})

	// With its node gone it waits, instead of starting empty somewhere else.
	c.run(60, other)
	c.want(0, state.Pending)

	// Unless we say the data is lost.
	c.apply(state.Cmd{Op: state.FreeVolume, ID: "data"})
	c.run(1, other)
	if got := c.tasks(state.Pending); len(got) != 1 || got[0].Node != other {
		t.Fatalf("want a new task on %s, got %+v", other, got)
	}
}

func TestCrashLoopBacksOff(t *testing.T) {
	c := newCluster(t, state.Job{Name: "bad", Replicas: 1})
	starts := 0
	for i := 0; i < 120; i++ {
		c.run(1, "A")
		c.settle()
		for _, task := range c.tasks(state.Running) {
			c.apply(state.Cmd{Op: state.MarkFailed, ID: task.ID, At: c.now})
			starts++
		}
	}
	if starts > 10 {
		t.Fatalf("started a crashing job %d times in 2 minutes", starts)
	}
}

func TestPlace(t *testing.T) {
	jobs := map[string]state.Job{
		"web":   {Name: "web", CPU: 500, MemMB: 512},
		"other": {Name: "other", CPU: 1000, MemMB: 1024},
		"glare": {Name: "glare", CPU: 1000, MemMB: 1024, GPU: 1},
		"huge":  {Name: "huge", CPU: 9000},
	}
	nodes := []state.Node{
		{Name: "A", CPU: 2000, MemMB: 2048},
		{Name: "B", CPU: 2000, MemMB: 2048},
		{Name: "laptop", CPU: 8000, MemMB: 16384, GPU: 1},
	}
	onB := []state.Task{{Job: "other", Node: "B", State: state.Running}}

	for _, tc := range []struct {
		name   string
		job    string
		tasks  []state.Task
		spread bool
		want   string
	}{
		{"packs onto the fuller node", "web", onB, false, "B"},
		{"spread takes the emptier one", "web", onB, true, "A"},
		{"avoids a node with the same job", "web", append(onB, state.Task{Job: "web", Node: "B", State: state.Running}), false, "A"},
		{"gpu job goes to the gpu node", "glare", nil, false, "laptop"},
		{"gpu already taken", "glare", []state.Task{{Job: "glare", Node: "laptop", State: state.Running}}, false, ""},
		{"no room anywhere", "huge", nil, false, ""},
	} {
		if got := Place(jobs[tc.job], nodes, tc.tasks, jobs, tc.spread); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestPackingUsesFewerNodes(t *testing.T) {
	jobs := map[string]state.Job{}
	var nodes []state.Node
	for _, n := range []string{"A", "B", "C", "D", "E", "F"} {
		nodes = append(nodes, state.Node{Name: n, CPU: 2000, MemMB: 2048})
	}
	count := func(spread bool) int {
		var tasks []state.Task
		used := map[string]bool{}
		for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
			jobs[name] = state.Job{Name: name, CPU: 500, MemMB: 512}
			node := Place(jobs[name], nodes, tasks, jobs, spread)
			tasks = append(tasks, state.Task{Job: name, Node: node, State: state.Running})
			used[node] = true
		}
		return len(used)
	}
	pack, spread := count(false), count(true)
	t.Logf("8 small jobs: packing uses %d nodes, spreading uses %d", pack, spread)
	if pack != 2 {
		t.Fatalf("packing used %d nodes, want 2", pack)
	}
}
