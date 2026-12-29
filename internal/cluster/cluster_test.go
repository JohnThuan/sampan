package cluster

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JohnThuan/sampan/internal/state"
)

// member is one control plane that can be cut off from the others.
type member struct {
	*Cluster
	cut atomic.Bool
}

func startThree(t *testing.T) []*member {
	return start(t, 3, 3)
}

// start runs some control planes. The first few form a cluster, and the rest
// wait to be added.
func start(t *testing.T, total, first int) []*member {
	members := make([]*member, total)
	urls, group := map[int]string{}, map[int]string{}
	var ready atomic.Bool
	for i := range members {
		m := &member{}
		members[i] = m
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if ready.Load() && !m.cut.Load() {
				m.Receive(w, r)
			}
		}))
		t.Cleanup(srv.Close)
		urls[i+1] = srv.URL
		if i < first {
			group[i+1] = srv.URL
		}
	}
	for i, m := range members {
		store, err := state.Open(filepath.Join(t.TempDir(), "test.db"))
		if err != nil {
			t.Fatal(err)
		}
		mine := group
		if i >= first {
			mine = nil
		}
		if m.Cluster, err = Start(i+1, urls[i+1], mine, "", store); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { m.Stop(); store.Close() })
	}
	ready.Store(true)
	return members
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("gave up waiting for %s", what)
}

func leaderOf(members []*member) *member {
	for _, m := range members {
		if m.Leading() && !m.cut.Load() {
			return m
		}
	}
	return nil
}

func save(m *member, name string) error {
	return m.Update(func() ([]state.Cmd, error) {
		return []state.Cmd{{Op: state.SaveJob, Job: &state.Job{Name: name, Image: "x"}}}, nil
	})
}

func names(m *member) string {
	jobs, _ := m.Store.Jobs()
	out := ""
	for _, n := range []string{"a", "b", "c"} {
		if _, ok := jobs[n]; ok {
			out += n
		}
	}
	return out
}

func TestCatchesUpFromASnapshot(t *testing.T) {
	old := keepEntries
	t.Cleanup(func() { keepEntries = old }) // runs after the members have stopped
	keepEntries = 5
	members := startThree(t)
	waitFor(t, "a leader", func() bool { return leaderOf(members) != nil })

	var away *member
	for _, m := range members {
		if m != leaderOf(members) {
			away = m
		}
	}
	away.cut.Store(true)
	for i := 0; i < 40; i++ {
		if err := save(leaderOf(members), string(rune('a'+i%3))); err != nil {
			t.Fatal(err)
		}
	}
	if saved, _ := leaderOf(members).Store.LoadRaft(); saved.Base == 0 || len(saved.Log) > 11 {
		t.Fatalf("log was not cut: base %d, %d entries", saved.Base, len(saved.Log))
	}
	away.cut.Store(false)
	waitFor(t, "the one that was away to catch up", func() bool { return names(away) == "abc" })
	if saved, _ := away.Store.LoadRaft(); saved.Base == 0 {
		t.Fatal("caught up without a snapshot")
	}
}

func TestSurvivesLosingTheLeader(t *testing.T) {
	members := startThree(t)
	waitFor(t, "a leader", func() bool { return leaderOf(members) != nil })
	old := leaderOf(members)
	if err := save(old, "a"); err != nil {
		t.Fatal(err)
	}

	// Its messages still go out, but no replies come back.
	old.cut.Store(true)
	if err := save(old, "b"); err == nil {
		t.Log("the old leader got one more change in before it noticed")
	}
	waitFor(t, "the old leader to stop", func() bool { return !old.Leading() })
	if err := save(old, "x"); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("a leader that was cut off took a change: %v", err)
	}

	waitFor(t, "a new leader", func() bool { return leaderOf(members) != nil })
	if err := save(leaderOf(members), "c"); err != nil {
		t.Fatal(err)
	}

	old.cut.Store(false)
	waitFor(t, "all three to agree", func() bool {
		a, b, c := names(members[0]), names(members[1]), names(members[2])
		return a == b && b == c && a[0] == 'a' && a[len(a)-1] == 'c'
	})
	t.Log(fmt.Sprint("everyone ended up with ", names(old)))
}

// Replaces the only control plane with two others, one step at a time.
func TestGrowAndReplace(t *testing.T) {
	members := start(t, 3, 1)
	waitFor(t, "a leader", func() bool { return members[0].Leading() })
	if err := save(members[0], "a"); err != nil {
		t.Fatal(err)
	}
	for id := 2; id <= 3; id++ {
		if err := members[0].AddMember(id, members[id-1].url); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "the new ones to catch up", func() bool { return names(members[1]) == "a" && names(members[2]) == "a" })

	if err := members[0].RemoveMember(1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a new leader", func() bool { return members[1].Leading() || members[2].Leading() })
	if members[0].Leading() {
		t.Fatal("a removed control plane is still leading")
	}
	if err := save(leaderOf(members), "b"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Second)
	if got := names(members[0]); got != "a" {
		t.Fatalf("a removed control plane still gets changes: %s", got)
	}
}
