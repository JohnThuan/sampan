package scheduler

import "github.com/JohnThuan/sampan/internal/state"

type Plan struct {
	Start int
	Stop  []state.Task

	// Old tasks still waiting to be replaced. A singleton's has to stop
	// before anything can start. Busy means the job is already in the
	// middle of starting or stopping something.
	Old  []state.Task
	Busy bool
}

// Reconcile compares one job against its live tasks. Tasks on nodes that
// aren't up are ignored. Tasks on draining nodes, or from an older version
// of the job, are replaced first and stopped after.
func Reconcile(job state.Job, tasks []state.Task, up, draining map[string]bool) Plan {
	var current, old []state.Task
	ready := 0
	stopping := false
	for _, t := range tasks {
		if t.Job != job.Name || !up[t.Node] {
			continue
		}
		switch {
		case t.State == state.Stopping:
			stopping = true
		case draining[t.Node] || t.Version != job.Version:
			old = append(old, t)
		default:
			current = append(current, t)
			if t.State == state.Running {
				ready++
			}
		}
	}

	var plan Plan
	extra := len(current) - job.Replicas

	if job.Singleton {
		// Never overlap: the old copy has to be gone before a new one
		// starts. If there are ever two, keep the newest.
		if extra > 0 {
			plan.Stop = append(plan.Stop, current[:extra]...)
		}
		if job.Replicas == 0 {
			plan.Stop = append(plan.Stop, old...)
		} else {
			plan.Old = old
		}
		if extra < 0 && len(old) == 0 && !stopping {
			plan.Start = -extra
		}
		return plan
	}

	if extra > 0 {
		plan.Stop = append(plan.Stop, current[job.Replicas:]...)
	} else {
		plan.Start = -extra
	}
	if ready >= job.Replicas {
		plan.Stop = append(plan.Stop, old...)
	} else {
		plan.Old = old
		plan.Busy = stopping || ready < len(current)
	}
	return plan
}
