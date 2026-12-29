package runtime

import (
	"strings"
	"sync"
)

// Spec is everything a node needs to run one task.
type Spec struct {
	ID        string   `json:"id"`
	Image     string   `json:"image"`
	Port      int      `json:"port"`
	CPU       int      `json:"cpu"`
	MemMB     int      `json:"mem_mb"`
	GPU       int      `json:"gpu"`
	Health    string   `json:"health"`
	Singleton bool     `json:"singleton"`
	Env       []string `json:"env"`
	Volumes   []string `json:"volumes,omitempty"`
	Registry  *Login   `json:"registry,omitempty"`

	// Problem says why the task can't be started right now.
	Problem string `json:"problem,omitempty"`
}

// Login is for pulling from a private registry.
type Login struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type Container struct {
	ID        string
	Running   bool
	Singleton bool
	Addr      string // where the task's port is reachable, if it has one
	Health    string
}

type Runtime interface {
	List() ([]Container, error)
	Start(spec Spec) error
	Stop(id string) error // give it time to exit
	Kill(id string) error // right now
}

// RegistryOf returns the registry an image comes from.
func RegistryOf(image string) string {
	host, _, found := strings.Cut(image, "/")
	if found && (strings.ContainsAny(host, ".:") || host == "localhost") {
		return host
	}
	return "docker.io"
}

// Fake keeps containers in memory, for trying things without Docker.
type Fake struct {
	mu         sync.Mutex
	containers map[string]Container
}

func NewFake() *Fake {
	return &Fake{containers: map[string]Container{}}
}

func (f *Fake) List() ([]Container, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []Container
	for _, c := range f.containers {
		out = append(out, c)
	}
	return out, nil
}

func (f *Fake) Start(spec Spec) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.containers[spec.ID] = Container{ID: spec.ID, Running: true, Singleton: spec.Singleton}
	return nil
}

func (f *Fake) Stop(id string) error {
	return f.Kill(id)
}

func (f *Fake) Kill(id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.containers, id)
	return nil
}

// Crash makes a container exit on its own.
func (f *Fake) Crash(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.containers[id]
	c.Running = false
	f.containers[id] = c
}
