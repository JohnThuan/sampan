package agent

import (
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/JohnThuan/sampan/internal/api"
	"github.com/JohnThuan/sampan/internal/cluster"
	"github.com/JohnThuan/sampan/internal/runtime"
	"github.com/JohnThuan/sampan/internal/scheduler"
	"github.com/JohnThuan/sampan/internal/state"
)

// lead starts a control plane with no peers and waits for it to elect itself.
func lead(t *testing.T, store *state.Store) *cluster.Cluster {
	c, err := cluster.Start(1, "http://x", map[int]string{1: "http://x"}, "", store)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Stop)
	for !c.Leading() {
		time.Sleep(20 * time.Millisecond)
	}
	return c
}

func TestCrashedContainerIsReplaced(t *testing.T) {
	store, err := state.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	c := lead(t, store)
	srv := httptest.NewServer((&api.Server{Cluster: c}).Handler())
	t.Cleanup(srv.Close)

	client := &api.Client{URLs: srv.URL}
	if err := client.SubmitJob(state.Job{Name: "twistd", Image: "x", Replicas: 1}); err != nil {
		t.Fatal(err)
	}
	fake := runtime.NewFake()
	a := &Agent{Node: "A", CPU: 1000, MemMB: 1024, Client: client, Runtime: fake}
	sched := &scheduler.Scheduler{Store: store, LastSeen: c.LastSeen}

	step := func() {
		t.Helper()
		if err := a.Beat(); err != nil {
			t.Fatal(err)
		}
		a.wg.Wait()
		if err := c.Update(func() ([]state.Cmd, error) { return sched.Plan(time.Now()) }); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		step()
	}
	before, _ := fake.List()
	if len(before) != 1 || !before[0].Running {
		t.Fatalf("job never started: %+v", before)
	}

	fake.Crash(before[0].ID)
	for i := 0; i < 3; i++ {
		step()
	}
	after, _ := fake.List()
	if len(after) != 1 || !after[0].Running || after[0].ID == before[0].ID {
		t.Fatalf("before %+v, after %+v", before, after)
	}
}

func TestLeaseOnlyKillsSingletons(t *testing.T) {
	fake := runtime.NewFake()
	fake.Start(runtime.Spec{ID: "queueoke-1", Singleton: true})
	fake.Start(runtime.Spec{ID: "twistd-1"})
	a := &Agent{Runtime: fake, renewed: time.Now()}

	a.CheckLease()
	if left, _ := fake.List(); len(left) != 2 {
		t.Fatalf("killed something with a good lease: %+v", left)
	}

	a.renewed = time.Now().Add(-state.LeaseTTL - time.Second)
	a.CheckLease()
	if left, _ := fake.List(); len(left) != 1 || left[0].ID != "twistd-1" {
		t.Fatalf("want only twistd-1 left, got %+v", left)
	}
}

// A heartbeat can sit in the network during a partition and arrive late.
func TestLateHeartbeatIsIgnored(t *testing.T) {
	store, err := state.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	c := lead(t, store)
	srv := httptest.NewServer((&api.Server{Cluster: c}).Handler())
	t.Cleanup(srv.Close)
	client := &api.Client{URLs: srv.URL}

	add := state.Cmd{Op: state.AddTask, Task: &state.Task{ID: "x-1", Job: "x", Node: "A"}, At: time.Now()}
	if err := c.Update(func() ([]state.Cmd, error) { return []state.Cmd{add}, nil }); err != nil {
		t.Fatal(err)
	}
	late := api.HeartbeatRequest{Node: "A", Boot: "b1", Seq: 1}
	client.Heartbeat(api.HeartbeatRequest{Node: "A", Boot: "b1", Seq: 2,
		Running: []api.RunningTask{{ID: "x-1", Ready: true}}, Present: []string{"x-1"}})
	if _, err := client.Heartbeat(late); err == nil {
		t.Fatal("late heartbeat was accepted")
	}
	if tasks, _ := store.LiveTasks(); len(tasks) != 1 || tasks[0].State != state.Running {
		t.Fatalf("late heartbeat changed the task: %+v", tasks)
	}
}
