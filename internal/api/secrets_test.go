package api

import (
	"bytes"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JohnThuan/sampan/internal/cluster"
	"github.com/JohnThuan/sampan/internal/runtime"
	"github.com/JohnThuan/sampan/internal/secret"
	"github.com/JohnThuan/sampan/internal/state"
)

func TestSecretsReachTheNodeButNotTheDisk(t *testing.T) {
	dir := t.TempDir()
	store, err := state.Open(filepath.Join(dir, "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	c, err := cluster.Start(1, "http://x", map[int]string{1: "http://x"}, "", store)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Stop)
	for !c.Leading() {
		time.Sleep(20 * time.Millisecond)
	}
	box, err := secret.NewBox(strings.Repeat("ab", 32))
	if err != nil {
		t.Fatal(err)
	}
	server := &Server{Cluster: c, Box: box}
	srv := httptest.NewServer(server.Handler())
	t.Cleanup(srv.Close)
	client := &Client{URLs: srv.URL}

	job := state.Job{Name: "q", Image: "ghcr.io/me/q", Replicas: 1, Secrets: []string{"DB=db-pass"}}
	if err := client.SubmitJob(job); err == nil {
		t.Fatal("took a job with a secret that doesn't exist")
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(client.SetSecret("db-pass", "hunter2-db"))
	must(client.Login("ghcr.io", runtime.Login{Username: "me", Password: "hunter2-reg"}))
	must(client.SubmitJob(job))
	must(c.Update(func() ([]state.Cmd, error) {
		return []state.Cmd{{Op: state.AddTask, Task: &state.Task{ID: "q-1", Job: "q", Node: "A"}, At: time.Now()}}, nil
	}))

	resp, err := client.Heartbeat(HeartbeatRequest{Node: "A", Boot: "b", Seq: 1})
	must(err)
	if len(resp.Tasks) != 1 || !strings.Contains(strings.Join(resp.Tasks[0].Env, " "), "DB=hunter2-db") ||
		resp.Tasks[0].Registry == nil || resp.Tasks[0].Registry.Password != "hunter2-reg" {
		t.Fatalf("node got %+v", resp.Tasks)
	}
	if err := client.DropSecret("db-pass"); err == nil {
		t.Fatal("dropped a secret that's in use")
	}

	files, _ := filepath.Glob(filepath.Join(dir, "*"))
	for _, f := range files {
		if data, _ := os.ReadFile(f); bytes.Contains(data, []byte("hunter2")) {
			t.Fatalf("%s has a secret in the clear", f)
		}
	}

	// With the wrong key, the task has to wait instead of starting without it.
	server.Box, _ = secret.NewBox(strings.Repeat("cd", 32))
	resp, err = client.Heartbeat(HeartbeatRequest{Node: "A", Boot: "b", Seq: 2})
	must(err)
	if resp.Tasks[0].Problem == "" || resp.Tasks[0].Env != nil {
		t.Fatalf("started anyway: %+v", resp.Tasks[0])
	}
}
