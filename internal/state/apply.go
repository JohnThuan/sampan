package state

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"
)

type Op string

const (
	SaveJob     Op = "save job"
	SaveNode    Op = "save node"
	ForgetNode  Op = "forget node"
	DrainNode   Op = "drain node"
	UndrainNode Op = "undrain node"
	AddTask     Op = "add task"
	MarkRunning Op = "mark running"
	MarkFailed  Op = "mark failed"
	StopTask    Op = "stop task"
	MarkStopped Op = "mark stopped"
	PruneTasks  Op = "prune tasks"
	SaveSecret  Op = "save secret"
	DropSecret  Op = "drop secret"
	BindVolume  Op = "bind volume"
	FreeVolume  Op = "free volume"
	HoldAddress Op = "hold address"
	DropAddress Op = "drop address"
)

// Cmd is one change to the cluster. Every control plane applies the same
// commands in the same order, so applying one must not depend on anything
// else, like the local clock.
type Cmd struct {
	Op   Op        `json:"op"`
	At   time.Time `json:"at"`
	Job  *Job      `json:"job,omitempty"`
	Node *Node     `json:"node,omitempty"`
	Task *Task     `json:"task,omitempty"`
	ID   string    `json:"id,omitempty"` // of the task, node, secret, volume or address
	Addr string    `json:"addr,omitempty"`
	// Value is a secret, already encrypted.
	Value string `json:"value,omitempty"`
}

// Apply runs the commands from one log entry. They're saved together with
// the entry's index, so a crash can't apply half of them, or all of them twice.
func (s *Store) Apply(index int, cmds []Cmd) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, c := range cmds {
		if err := apply(tx, c); err != nil {
			return fmt.Errorf("%s: %w", c.Op, err)
		}
	}
	if _, err := tx.Exec(`UPDATE raft_state SET applied = ?`, index); err != nil {
		return err
	}
	return tx.Commit()
}

func apply(tx *sql.Tx, c Cmd) error {
	at := c.At.UnixMilli()
	var err error
	switch c.Op {
	case SaveJob:
		return saveJob(tx, *c.Job)
	case SaveNode:
		_, err = tx.Exec(`
			INSERT INTO nodes (name, cpu, mem_mb, gpu) VALUES (?, ?, ?, ?)
			ON CONFLICT (name) DO UPDATE SET cpu = excluded.cpu, mem_mb = excluded.mem_mb, gpu = excluded.gpu`,
			c.Node.Name, c.Node.CPU, c.Node.MemMB, c.Node.GPU)
	case ForgetNode:
		// If it ever comes back, its leftover containers get stopped.
		_, err = tx.Exec(`UPDATE tasks SET state = ?, ended = ? WHERE node = ? AND state IN (?, ?, ?)`,
			Stopped, at, c.ID, Pending, Running, Stopping)
		if err == nil {
			_, err = tx.Exec(`DELETE FROM nodes WHERE name = ?`, c.ID)
		}
	case DrainNode, UndrainNode:
		_, err = tx.Exec(`UPDATE nodes SET draining = ? WHERE name = ?`, c.Op == DrainNode, c.ID)
	case AddTask:
		_, err = tx.Exec(`INSERT INTO tasks (id, job, node, state, version, created) VALUES (?, ?, ?, ?, ?, ?)`,
			c.Task.ID, c.Task.Job, c.Task.Node, Pending, c.Task.Version, at)
	case MarkRunning:
		// Only from pending, so a late report can't revive a task we
		// already gave up on.
		_, err = tx.Exec(`UPDATE tasks SET state = ?, addr = ? WHERE id = ? AND state = ?`,
			Running, c.Addr, c.ID, Pending)
	case MarkFailed:
		_, err = tx.Exec(`UPDATE tasks SET state = ?, ended = ? WHERE id = ? AND state = ?`, Failed, at, c.ID, Running)
	case StopTask:
		// It becomes stopped once its node says the container is gone.
		_, err = tx.Exec(`UPDATE tasks SET state = ? WHERE id = ? AND state IN (?, ?)`,
			Stopping, c.ID, Pending, Running)
	case MarkStopped:
		_, err = tx.Exec(`UPDATE tasks SET state = ?, ended = ? WHERE id = ? AND state = ?`, Stopped, at, c.ID, Stopping)
	case PruneTasks:
		_, err = tx.Exec(`DELETE FROM tasks WHERE state IN (?, ?) AND ended < ?`, Stopped, Failed, at)
	case SaveSecret:
		_, err = tx.Exec(`
			INSERT INTO secrets (name, value) VALUES (?, ?)
			ON CONFLICT (name) DO UPDATE SET value = excluded.value`, c.ID, c.Value)
	case DropSecret:
		_, err = tx.Exec(`DELETE FROM secrets WHERE name = ?`, c.ID)
	case BindVolume:
		// It stays where it was first put, since that's where the data is.
		_, err = tx.Exec(`INSERT OR IGNORE INTO volumes (name, node) VALUES (?, ?)`, c.ID, c.Addr)
	case FreeVolume:
		_, err = tx.Exec(`DELETE FROM volumes WHERE name = ?`, c.ID)
	case HoldAddress:
		_, err = tx.Exec(`
			INSERT INTO addresses (name, holder) VALUES (?, ?)
			ON CONFLICT (name) DO UPDATE SET holder = excluded.holder`, c.ID, c.Addr)
	case DropAddress:
		_, err = tx.Exec(`DELETE FROM addresses WHERE name = ?`, c.ID)
	default:
		err = errors.New("unknown command")
	}
	return err
}

// saveJob bumps the version when anything but the replica count changes,
// which makes the scheduler roll the job's tasks over.
func saveJob(tx *sql.Tx, j Job) error {
	j.Version = 1
	var spec string
	var version int
	err := tx.QueryRow(`SELECT spec, version FROM jobs WHERE name = ?`, j.Name).Scan(&spec, &version)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil {
		var old Job
		if err := json.Unmarshal([]byte(spec), &old); err != nil {
			return err
		}
		j.Version = version
		if !sameSpec(old, j) {
			j.Version++
		}
	}
	out, err := json.Marshal(j)
	if err != nil {
		return err
	}
	_, err = tx.Exec(`
		INSERT INTO jobs (name, spec, version) VALUES (?, ?, ?)
		ON CONFLICT (name) DO UPDATE SET spec = excluded.spec, version = excluded.version`,
		j.Name, string(out), j.Version)
	return err
}

func sameSpec(a, b Job) bool {
	a.Version, b.Version = 0, 0
	a.Replicas, b.Replicas = 0, 0
	if len(a.Env) == 0 && len(b.Env) == 0 {
		a.Env, b.Env = nil, nil
	}
	return reflect.DeepEqual(a, b)
}
