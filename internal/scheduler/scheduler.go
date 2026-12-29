package scheduler

import (
	"crypto/rand"
	"encoding/hex"
	"log"
	"sort"
	"time"

	"github.com/JohnThuan/sampan/internal/state"
)

const (
	startTimeout = 60 * time.Second
	crashWindow  = 10 * time.Minute
	maxBackoff   = time.Minute
	forgetAfter  = time.Hour
	pruneEvery   = time.Hour
	keepEnded    = 24 * time.Hour
)

type Scheduler struct {
	Store  *state.Store
	Spread bool

	// LastSeen returns when a node last checked in, or when we started
	// listening if it hasn't yet.
	LastSeen func(node string) (at time.Time, heard bool)

	noRoom map[string]bool
	pruned time.Time
}

// Plan runs one pass of the control loop and returns the changes to make.
// Agents pick up their tasks once those are saved.
func (s *Scheduler) Plan(now time.Time) ([]state.Cmd, error) {
	nodes, err := s.Store.Nodes()
	if err != nil {
		return nil, err
	}
	jobs, err := s.Store.Jobs()
	if err != nil {
		return nil, err
	}
	tasks, err := s.Store.LiveTasks()
	if err != nil {
		return nil, err
	}
	volumes, err := s.Store.Volumes()
	if err != nil {
		return nil, err
	}
	var cmds []state.Cmd
	if now.Sub(s.pruned) > pruneEvery {
		s.pruned = now
		cmds = append(cmds, state.Cmd{Op: state.PruneTasks, At: now.Add(-keepEnded)})
	}

	alive, leased, draining := map[string]bool{}, map[string]bool{}, map[string]bool{}
	var usable []state.Node
	for _, n := range nodes {
		at, heard := s.LastSeen(n.Name)
		silent := now.Sub(at)
		if silent > forgetAfter {
			cmds = append(cmds, state.Cmd{Op: state.ForgetNode, ID: n.Name, At: now})
			continue
		}
		alive[n.Name] = silent <= state.NodeTimeout
		leased[n.Name] = silent <= state.LeaseTTL+state.LeaseMargin
		draining[n.Name] = n.Draining
		if heard && alive[n.Name] && !n.Draining {
			usable = append(usable, n)
		}
	}

	for i, t := range tasks {
		if t.State == state.Pending && now.Sub(t.Created) > startTimeout {
			tasks[i].State = state.Stopping
			cmds = append(cmds, state.Cmd{Op: state.StopTask, ID: t.ID, At: now})
		}
	}

	names := make([]string, 0, len(jobs))
	for name := range jobs {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		job := jobs[name]
		up := alive
		if job.Singleton {
			up = leased
		}
		plan := Reconcile(job, tasks, up, draining)
		for _, t := range plan.Stop {
			cmds = append(cmds, state.Cmd{Op: state.StopTask, ID: t.ID, At: now})
		}
		usable := withVolumes(usable, job, volumes)
		if job.Singleton && len(plan.Old) > 0 {
			// Only stop it if there's somewhere to go. Otherwise draining a
			// node would just take the job down.
			old, ok := s.makeRoom(job, plan, usable, tasks, jobs)
			if ok {
				cmds = append(cmds, state.Cmd{Op: state.StopTask, ID: old.ID, At: now})
			}
			s.logNoRoom(name, !ok)
			continue
		}
		if plan.Start == 0 {
			continue
		}
		wait, err := s.backingOff(job, now)
		if err != nil {
			return nil, err
		}
		if wait {
			continue
		}
		for i := 0; i < plan.Start; i++ {
			node := Place(job, usable, tasks, jobs, s.Spread)
			if node == "" {
				var old state.Task
				ok := false
				if i == 0 { // otherwise this tick already started one
					old, ok = s.makeRoom(job, plan, usable, tasks, jobs)
				}
				if ok {
					cmds = append(cmds, state.Cmd{Op: state.StopTask, ID: old.ID, At: now})
				}
				s.logNoRoom(name, i == 0 && !ok && !plan.Busy)
				break
			}
			s.logNoRoom(name, false)
			t := state.Task{ID: newID(name), Job: name, Node: node, State: state.Pending, Version: job.Version}
			for _, v := range job.VolumeNames() {
				cmds = append(cmds, state.Cmd{Op: state.BindVolume, ID: v, Addr: node, At: now})
			}
			cmds = append(cmds, state.Cmd{Op: state.AddTask, Task: &t, At: now})
			tasks = append(tasks, t)
		}
	}
	return cmds, nil
}

// withVolumes leaves only the nodes that have all of a job's volumes. One
// that isn't anywhere yet can go on any node.
func withVolumes(nodes []state.Node, job state.Job, volumes map[string]string) []state.Node {
	var out []state.Node
	for _, n := range nodes {
		ok := true
		for _, v := range job.VolumeNames() {
			if at := volumes[v]; at != "" && at != n.Name {
				ok = false
			}
		}
		if ok {
			out = append(out, n)
		}
	}
	return out
}

// makeRoom picks an old task to stop when a full cluster has no space for its
// replacement. It goes one at a time, and only if stopping it really helps:
// on a draining node it wouldn't, so there the old task keeps serving.
func (s *Scheduler) makeRoom(job state.Job, plan Plan, nodes []state.Node, tasks []state.Task, jobs map[string]state.Job) (state.Task, bool) {
	if plan.Busy {
		return state.Task{}, false
	}
	for _, old := range plan.Old {
		var rest []state.Task
		for _, t := range tasks {
			if t.ID != old.ID {
				rest = append(rest, t)
			}
		}
		if Place(job, nodes, rest, jobs, s.Spread) != "" {
			return old, true
		}
	}
	return state.Task{}, false
}

// backingOff slows down restarts for a job that keeps crashing. One crash
// per replica is free, then the wait doubles each time.
func (s *Scheduler) backingOff(job state.Job, now time.Time) (bool, error) {
	n, last, err := s.Store.Crashes(job.Name, now.Add(-crashWindow))
	if err != nil {
		return false, err
	}
	extra := n - job.Replicas
	if extra <= 0 {
		return false, nil
	}
	wait := maxBackoff
	if extra < 7 {
		wait = time.Second << (extra - 1)
	}
	return now.Sub(last) < min(wait, maxBackoff), nil
}

func (s *Scheduler) logNoRoom(job string, full bool) {
	if s.noRoom == nil {
		s.noRoom = map[string]bool{}
	}
	if full && !s.noRoom[job] {
		log.Printf("no node has room for %s", job)
	}
	s.noRoom[job] = full
}

func newID(job string) string {
	b := make([]byte, 4)
	rand.Read(b)
	return job + "-" + hex.EncodeToString(b)
}
