package api

import (
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/JohnThuan/sampan/internal/cluster"
	"github.com/JohnThuan/sampan/internal/health"
	"github.com/JohnThuan/sampan/internal/metrics"
	"github.com/JohnThuan/sampan/internal/runtime"
	"github.com/JohnThuan/sampan/internal/secret"
	"github.com/JohnThuan/sampan/internal/state"
)

//go:embed dashboard.html
var dashboard []byte

// Job names end up in container names.
var validName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,40}$`)

type Server struct {
	Cluster *cluster.Cluster
	Token   string      // required on every request that changes something
	Box     *secret.Box // nil if there's no key, and then no secrets either

	mu   sync.Mutex
	last map[string]HeartbeatRequest // latest heartbeat per node
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", s.auth(s.submitJob))
	mux.HandleFunc("POST /heartbeat", s.auth(s.heartbeat))
	mux.HandleFunc("POST /nodes/{name}/drain", s.auth(s.drain(true)))
	mux.HandleFunc("POST /nodes/{name}/undrain", s.auth(s.drain(false)))
	mux.HandleFunc("POST /raft", s.auth(s.Cluster.Receive))
	mux.HandleFunc("POST /control", s.auth(s.addControl))
	mux.HandleFunc("DELETE /control/{id}", s.auth(s.removeControl))
	mux.HandleFunc("DELETE /volumes/{name}", s.auth(s.freeVolume))
	mux.HandleFunc("GET /secrets", s.auth(s.listSecrets))
	mux.HandleFunc("PUT /secrets/{name...}", s.auth(s.setSecret))
	mux.HandleFunc("DELETE /secrets/{name...}", s.auth(s.dropSecret))
	mux.HandleFunc("POST /addresses/{name...}", s.auth(s.holdAddress))
	mux.HandleFunc("GET /services", s.services)
	mux.HandleFunc("GET /status", s.status)
	mux.HandleFunc("GET /metrics", metrics.Handler)
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(dashboard)
	})
	return mux
}

func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	want := []byte("Bearer " + s.Token)
	return func(w http.ResponseWriter, r *http.Request) {
		got := []byte(r.Header.Get("Authorization"))
		if s.Token != "" && subtle.ConstantTimeCompare(got, want) != 1 {
			http.Error(w, "wrong or missing token", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

func (s *Server) submitJob(w http.ResponseWriter, r *http.Request) {
	var job state.Job
	if !readJSON(w, r, &job) {
		return
	}
	if err := check(job); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !s.leading(w) {
		return
	}
	known, err := s.Cluster.Store.Secrets()
	if err != nil {
		fail(w, err)
		return
	}
	for _, pair := range job.Secrets {
		if _, name, _ := strings.Cut(pair, "="); known[name] == "" {
			http.Error(w, fmt.Sprintf("no secret named %q", name), http.StatusBadRequest)
			return
		}
	}
	jobs, err := s.Cluster.Store.Jobs()
	if err != nil {
		fail(w, err)
		return
	}
	for _, other := range jobs {
		for _, v := range other.VolumeNames() {
			if other.Name != job.Name && slices.Contains(job.VolumeNames(), v) {
				http.Error(w, fmt.Sprintf("job %s already uses volume %s", other.Name, v), http.StatusConflict)
				return
			}
		}
	}
	s.save(w, state.Cmd{Op: state.SaveJob, Job: &job, At: time.Now()})
}

func (s *Server) save(w http.ResponseWriter, cmd state.Cmd) {
	err := s.Cluster.Update(func() ([]state.Cmd, error) { return []state.Cmd{cmd}, nil })
	if err != nil {
		fail(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func check(j state.Job) error {
	switch {
	case !validName.MatchString(j.Name):
		return fmt.Errorf("bad job name %q: use lowercase letters, digits and dashes", j.Name)
	case j.Image == "":
		return fmt.Errorf("a job needs an image")
	case j.Replicas < 0 || j.CPU < 0 || j.MemMB < 0 || j.GPU < 0:
		return fmt.Errorf("numbers can't be negative")
	case j.Port < 0 || j.Port > 65535:
		return fmt.Errorf("bad port %d", j.Port)
	case j.Health != "" && (j.Port == 0 || j.Health[0] != '/'):
		return fmt.Errorf("a health path needs a port and must start with /")
	case j.Singleton && j.Replicas > 1:
		return fmt.Errorf("a singleton can only have one replica")
	case len(j.Volumes) > 0 && !j.Singleton:
		return fmt.Errorf("a job with volumes has to be a singleton, so two copies never write to one")
	}
	for _, v := range j.Volumes {
		if name, path, _ := strings.Cut(v, ":"); !validName.MatchString(name) || !strings.HasPrefix(path, "/") {
			return fmt.Errorf("bad volume %q: use name:/path", v)
		}
	}
	for _, pair := range j.Secrets {
		if variable, _, ok := strings.Cut(pair, "="); !ok || variable == "" {
			return fmt.Errorf("bad secret %q: use VARIABLE=secret-name", pair)
		}
	}
	return nil
}

// heartbeat records what a node is running and replies with what it
// should be running.
func (s *Server) heartbeat(w http.ResponseWriter, r *http.Request) {
	var req HeartbeatRequest
	if !readJSON(w, r, &req) {
		return
	}
	if req.Node == "" {
		http.Error(w, "need a node name", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	// A heartbeat stuck in the network during a partition can arrive after
	// newer ones. Its list is out of date, so running tasks would look crashed.
	if last := s.last[req.Node]; last.Boot == req.Boot && req.Seq <= last.Seq {
		http.Error(w, "old heartbeat", http.StatusConflict)
		return
	}
	if s.last == nil {
		s.last = map[string]HeartbeatRequest{}
	}
	s.last[req.Node] = req

	now := time.Now()
	var resp HeartbeatResponse
	err := s.Cluster.Update(func() ([]state.Cmd, error) {
		var cmds []state.Cmd
		var err error
		resp, cmds, err = s.beat(req, now)
		return cmds, err
	})
	// The reply renews the node's lease, so check again that we're still in
	// charge. If another control plane took over, it isn't ours to renew.
	if err == nil && !s.Cluster.Leading() {
		err = cluster.ErrNotLeader
	}
	if err != nil {
		fail(w, err)
		return
	}
	s.Cluster.Saw(req.Node, now)
	s.tellServers(w)
	writeJSON(w, resp)
}

func (s *Server) beat(req HeartbeatRequest, now time.Time) (HeartbeatResponse, []state.Cmd, error) {
	resp := HeartbeatResponse{Tasks: []runtime.Spec{}}
	jobs, nodes, tasks, err := s.load()
	if err != nil {
		return resp, nil, err
	}
	var cmds []state.Cmd
	add := func(op state.Op, id, addr string) {
		cmds = append(cmds, state.Cmd{Op: op, ID: id, Addr: addr, At: now})
	}

	known := false
	for _, n := range nodes {
		if n.Name == req.Node && n.CPU == req.CPU && n.MemMB == req.MemMB && n.GPU == req.GPU {
			known = true
		}
	}
	if !known {
		n := state.Node{Name: req.Node, CPU: req.CPU, MemMB: req.MemMB, GPU: req.GPU}
		cmds = append(cmds, state.Cmd{Op: state.SaveNode, Node: &n, At: now})
	}

	running, present := map[string]RunningTask{}, map[string]bool{}
	for _, t := range req.Running {
		running[t.ID] = t
	}
	for _, id := range req.Present {
		present[id] = true
	}

	secrets, err := s.Cluster.Store.Secrets()
	if err != nil {
		return resp, nil, err
	}
	for _, t := range tasks {
		if t.Node != req.Node {
			continue
		}
		report, up := running[t.ID]
		switch {
		case t.State == state.Stopping:
			if !present[t.ID] {
				add(state.MarkStopped, t.ID, "")
			}
			continue
		case t.State == state.Running && !up:
			// It was up before and now it's gone, so it crashed.
			log.Printf("task %s crashed on %s", t.ID, t.Node)
			metrics.Add(metrics.Name("sampan_task_crashes_total", "job", t.Job), 1)
			add(state.MarkFailed, t.ID, "")
			continue
		case t.State == state.Pending && report.Ready:
			add(state.MarkRunning, t.ID, report.Addr)
			metrics.Observe("sampan_task_start", now.Sub(t.Created))
		}

		j := jobs[t.Job]
		// The epoch goes up with every task. A singleton can send it along
		// with its writes so storage can reject an older copy.
		env := append([]string{fmt.Sprintf("SAMPAN_EPOCH=%d", t.Seq)}, j.Env...)
		spec := runtime.Spec{
			ID: t.ID, Image: j.Image, Port: j.Port, CPU: j.CPU, MemMB: j.MemMB,
			GPU: j.GPU, Health: j.Health, Singleton: j.Singleton, Env: env, Volumes: j.Volumes,
		}
		if t.State == state.Pending {
			// Only when it's about to start, so secrets travel once.
			s.unlock(&spec, j, secrets)
		}
		resp.Tasks = append(resp.Tasks, spec)
	}
	return resp, cmds, nil
}

func (s *Server) drain(on bool) http.HandlerFunc {
	op := state.UndrainNode
	if on {
		op = state.DrainNode
	}
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.leading(w) {
			return
		}
		nodes, err := s.Cluster.Store.Nodes()
		if err != nil {
			fail(w, err)
			return
		}
		for _, n := range nodes {
			if n.Name == r.PathValue("name") {
				s.save(w, state.Cmd{Op: op, ID: n.Name, At: time.Now()})
				return
			}
		}
		http.Error(w, fmt.Sprintf("no node named %q", r.PathValue("name")), http.StatusNotFound)
	}
}

// freeVolume is for when a volume's node is gone for good. The job may then
// start over, with an empty volume on another node.
func (s *Server) freeVolume(w http.ResponseWriter, r *http.Request) {
	if !s.leading(w) {
		return
	}
	volumes, err := s.Cluster.Store.Volumes()
	if err != nil {
		fail(w, err)
		return
	}
	name := r.PathValue("name")
	if volumes[name] == "" {
		http.Error(w, fmt.Sprintf("no volume named %q", name), http.StatusNotFound)
		return
	}
	if s.alive(volumes[name]) {
		http.Error(w, fmt.Sprintf("%s is on %s, which is still up", name, volumes[name]), http.StatusConflict)
		return
	}
	s.save(w, state.Cmd{Op: state.FreeVolume, ID: name, At: time.Now()})
}

func (s *Server) addControl(w http.ResponseWriter, r *http.Request) {
	var cp ControlPlane
	if !s.leading(w) || !readJSON(w, r, &cp) {
		return
	}
	u, err := url.Parse(cp.URL)
	if err != nil || u.Scheme != "http" || u.Host == "" || u.Path != "" || cp.ID < 1 {
		http.Error(w, "need an id from 1 up and a URL like http://10.0.0.4:7070", http.StatusBadRequest)
		return
	}
	// It counts toward the majority as soon as it's in. Adding one that isn't
	// running could leave the cluster unable to do anything, undoing this too.
	if !health.Check(u.Host, "/metrics", time.Second) {
		http.Error(w, "can't reach "+cp.URL+", start it with -join first", http.StatusBadRequest)
		return
	}
	s.changed(w, s.Cluster.AddMember(cp.ID, cp.URL))
}

func (s *Server) removeControl(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil {
		http.Error(w, "bad id", http.StatusBadRequest)
		return
	}
	s.changed(w, s.Cluster.RemoveMember(id))
}

func (s *Server) changed(w http.ResponseWriter, err error) {
	if errors.Is(err, cluster.ErrNotLeader) {
		fail(w, err)
	} else if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
	} else {
		w.WriteHeader(http.StatusNoContent)
	}
}

// Only the leader knows which nodes are alive, so only it answers questions.
func (s *Server) leading(w http.ResponseWriter) bool {
	if !s.Cluster.Leading() {
		fail(w, cluster.ErrNotLeader)
		return false
	}
	s.tellServers(w)
	return true
}

// tellServers lets clients find control planes that were added later.
func (s *Server) tellServers(w http.ResponseWriter) {
	var urls []string
	for _, u := range s.Cluster.Members() {
		urls = append(urls, u)
	}
	w.Header().Set(serversHeader, strings.Join(urls, ","))
}

func (s *Server) alive(node string) bool {
	at, _ := s.Cluster.LastSeen(node)
	return time.Since(at) <= state.NodeTimeout
}

// services lists where each job can be reached. The load balancer polls it.
func (s *Server) services(w http.ResponseWriter, r *http.Request) {
	if !s.leading(w) {
		return
	}
	jobs, _, tasks, err := s.load()
	if err != nil {
		fail(w, err)
		return
	}

	out := map[string]Service{}
	for name, j := range jobs {
		if j.Port != 0 {
			out[name] = Service{Health: j.Health, Addrs: []string{}}
		}
	}
	for _, t := range tasks {
		if t.State != state.Running || t.Addr == "" || !s.alive(t.Node) {
			continue
		}
		if svc, ok := out[t.Job]; ok {
			svc.Addrs = append(svc.Addrs, t.Addr)
			out[t.Job] = svc
		}
	}
	writeJSON(w, out)
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	if !s.leading(w) {
		return
	}
	jobs, nodes, tasks, err := s.load()
	if err != nil {
		fail(w, err)
		return
	}

	out := Status{Nodes: []NodeStatus{}, Tasks: []TaskStatus{}}
	if out.Volumes, err = s.Cluster.Store.Volumes(); err != nil {
		fail(w, err)
		return
	}
	for id, url := range s.Cluster.Members() {
		out.Control = append(out.Control, ControlPlane{ID: id, URL: url, Leader: id == s.Cluster.ID()})
	}
	sort.Slice(out.Control, func(i, j int) bool { return out.Control[i].ID < out.Control[j].ID })
	index := map[string]int{}
	for i, n := range nodes {
		index[n.Name] = i
		out.Nodes = append(out.Nodes, NodeStatus{
			Name: n.Name, Alive: s.alive(n.Name), Draining: n.Draining,
			CPU: n.CPU, Mem: n.MemMB, GPU: n.GPU,
		})
	}
	for _, t := range tasks {
		st := string(t.State)
		if i, ok := index[t.Node]; ok {
			n, j := &out.Nodes[i], jobs[t.Job]
			n.CPUUsed += j.CPU
			n.MemUsed += j.MemMB
			n.GPUUsed += j.GPU
			if !n.Alive {
				st = "lost"
			}
		}
		out.Tasks = append(out.Tasks, TaskStatus{t.ID, t.Job, t.Node, st, t.Addr})
	}
	writeJSON(w, out)
}

func (s *Server) load() (map[string]state.Job, []state.Node, []state.Task, error) {
	jobs, err := s.Cluster.Store.Jobs()
	if err != nil {
		return nil, nil, nil, err
	}
	nodes, err := s.Cluster.Store.Nodes()
	if err != nil {
		return nil, nil, nil, err
	}
	tasks, err := s.Cluster.Store.LiveTasks()
	return jobs, nodes, tasks, err
}

func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
	}
	return err == nil
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, err error) {
	if errors.Is(err, cluster.ErrNotLeader) {
		http.Error(w, err.Error(), http.StatusMisdirectedRequest)
		return
	}
	log.Print(err)
	http.Error(w, "internal error", http.StatusInternalServerError)
}
