package state

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"

	"github.com/JohnThuan/sampan/internal/raft"
)

func open(t *testing.T) *Store {
	s, err := Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// A copy restored from a snapshot has to behave exactly like the original
// from then on, epochs included.
func TestRestoredCopyStaysIdentical(t *testing.T) {
	a, b := open(t), open(t)
	now := time.Unix(1000, 0)
	apply := func(s *Store, index int, cmds ...Cmd) {
		t.Helper()
		if err := s.Apply(index, cmds); err != nil {
			t.Fatal(err)
		}
	}
	task := func(id string) Cmd {
		return Cmd{Op: AddTask, Task: &Task{ID: id, Job: "web", Node: "A"}, At: now}
	}

	a.SaveLog(1, []raft.Entry{{Term: 1}, {Term: 1}, {Term: 2}})
	apply(a, 1, Cmd{Op: SaveJob, Job: &Job{Name: "web", Image: "x", Env: []string{"A=1"}}},
		Cmd{Op: SaveNode, Node: &Node{Name: "A", CPU: 1}}, task("t1"), task("t2"))
	// The newest task goes away, so only sqlite_sequence remembers its number.
	apply(a, 2, Cmd{Op: StopTask, ID: "t2"}, Cmd{Op: MarkStopped, ID: "t2", At: now},
		Cmd{Op: PruneTasks, At: now.Add(time.Second)})

	index, data, err := a.Snapshot()
	if err != nil || index != 2 {
		t.Fatalf("snapshot at %d: %v", index, err)
	}
	if err := b.Restore(raft.Message{Index: index, LogTerm: 1, State: data, Members: map[int]string{1: "a"}}, false); err != nil {
		t.Fatal(err)
	}
	apply(a, 3, task("t3"))
	apply(b, 3, task("t3"))

	_, fromA, _ := a.Snapshot()
	_, fromB, _ := b.Snapshot()
	if !bytes.Equal(fromA, fromB) {
		t.Fatalf("copies differ:\n%s\n%s", fromA, fromB)
	}
	if tasks, _ := b.LiveTasks(); len(tasks) != 2 || tasks[1].Seq != 3 {
		t.Fatalf("t3 should be number 3: %+v", tasks)
	}

	if saved, err := b.LoadRaft(); err != nil || saved.Applied != 3 || saved.Members[1] != "a" {
		t.Fatalf("restored copy: %+v, %v", saved, err)
	}
	a.Compact(2, 1, nil)
	saved, err := a.LoadRaft()
	if err != nil || saved.Base != 2 || saved.BaseTerm != 1 || len(saved.Log) != 1 || saved.Log[0].Term != 2 {
		t.Fatalf("after compacting: %+v, %v", saved, err)
	}
}
