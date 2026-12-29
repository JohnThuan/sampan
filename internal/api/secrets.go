package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/JohnThuan/sampan/internal/runtime"
	"github.com/JohnThuan/sampan/internal/state"
)

// Registry logins are secrets too, named registry/<host>.
const registryPrefix = "registry/"

var validSecret = regexp.MustCompile(`^(registry/)?[a-zA-Z0-9][a-zA-Z0-9._:-]{0,100}$`)

func (s *Server) setSecret(w http.ResponseWriter, r *http.Request) {
	var value string
	if !readJSON(w, r, &value) {
		return
	}
	name := r.PathValue("name")
	if !validSecret.MatchString(name) || value == "" {
		http.Error(w, "a secret needs a value and a simple name", http.StatusBadRequest)
		return
	}
	if s.Box == nil {
		http.Error(w, "set SAMPAN_KEY on the control planes to use secrets", http.StatusBadRequest)
		return
	}
	sealed, err := s.Box.Seal(name, value)
	if err != nil {
		fail(w, err)
		return
	}
	s.save(w, state.Cmd{Op: state.SaveSecret, ID: name, Value: sealed, At: time.Now()})
}

func (s *Server) listSecrets(w http.ResponseWriter, r *http.Request) {
	if !s.leading(w) {
		return
	}
	secrets, err := s.Cluster.Store.Secrets()
	if err != nil {
		fail(w, err)
		return
	}
	names := []string{}
	for name := range secrets {
		names = append(names, name)
	}
	sort.Strings(names)
	writeJSON(w, names)
}

func (s *Server) dropSecret(w http.ResponseWriter, r *http.Request) {
	if !s.leading(w) {
		return
	}
	jobs, err := s.Cluster.Store.Jobs()
	if err != nil {
		fail(w, err)
		return
	}
	name := r.PathValue("name")
	for _, j := range jobs {
		for _, pair := range j.Secrets {
			if _, used, _ := strings.Cut(pair, "="); used == name {
				http.Error(w, fmt.Sprintf("job %s still uses %s", j.Name, name), http.StatusConflict)
				return
			}
		}
	}
	s.save(w, state.Cmd{Op: state.DropSecret, ID: name, At: time.Now()})
}

// unlock adds a job's secrets and registry login to a spec. If one can't be
// opened, the task has to wait. Starting it without its password is worse.
func (s *Server) unlock(spec *runtime.Spec, job state.Job, sealed map[string]string) {
	open := func(name string) string {
		if s.Box == nil {
			spec.Problem = "this control plane has no SAMPAN_KEY"
			return ""
		}
		value, err := s.Box.Open(name, sealed[name])
		if err != nil {
			spec.Problem = err.Error()
		}
		return value
	}

	for _, pair := range job.Secrets {
		variable, name, _ := strings.Cut(pair, "=")
		spec.Env = append(spec.Env, variable+"="+open(name))
	}
	login := registryPrefix + runtime.RegistryOf(job.Image)
	if sealed[login] != "" {
		spec.Registry = &runtime.Login{}
		if err := json.Unmarshal([]byte(open(login)), spec.Registry); err != nil && spec.Problem == "" {
			spec.Problem = "bad login for " + runtime.RegistryOf(job.Image)
		}
	}
	if spec.Problem != "" {
		spec.Env, spec.Registry = nil, nil
	}
}
