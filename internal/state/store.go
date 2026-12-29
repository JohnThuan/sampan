package state

import (
	"database/sql"
	"encoding/json"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

// NodeTimeout is how long a node can stay silent before it counts as dead.
// It has to stay below LeaseTTL.
var NodeTimeout = 3 * time.Second

const (
	// A node stops its singletons LeaseTTL after its last good heartbeat.
	// The scheduler waits LeaseMargin longer before starting a replacement.
	LeaseTTL    = 10 * time.Second
	LeaseMargin = 5 * time.Second

	// The same two for the load balancers' shared address. They're shorter,
	// because all traffic stops until someone else has it.
	AddressTTL    = 3 * time.Second
	AddressMargin = 2 * time.Second
)

type TaskState string

const (
	Pending  TaskState = "pending"
	Running  TaskState = "running"
	Stopping TaskState = "stopping"
	Stopped  TaskState = "stopped"
	Failed   TaskState = "failed"
)

type Job struct {
	Name      string   `json:"name"`
	Image     string   `json:"image"`
	Replicas  int      `json:"replicas"`
	Port      int      `json:"port"`
	CPU       int      `json:"cpu"` // 1000 = one core
	MemMB     int      `json:"mem_mb"`
	GPU       int      `json:"gpu"`
	Singleton bool     `json:"singleton"`
	Health    string   `json:"health"` // HTTP path; empty means a TCP check
	Env       []string `json:"env"`
	Secrets   []string `json:"secrets,omitempty"` // VARIABLE=secret-name
	Volumes   []string `json:"volumes,omitempty"` // volume-name:/path
	Version   int      `json:"-"`
}

// VolumeNames returns the job's volumes without their paths.
func (j Job) VolumeNames() []string {
	var names []string
	for _, v := range j.Volumes {
		name, _, _ := strings.Cut(v, ":")
		names = append(names, name)
	}
	return names
}

type Node struct {
	Name     string
	CPU      int
	MemMB    int
	GPU      int
	Draining bool
}

type Task struct {
	Seq     int64
	ID      string
	Job     string
	Node    string
	State   TaskState
	Version int
	Addr    string
	Created time.Time
}

const schema = `
CREATE TABLE IF NOT EXISTS jobs (
	name    TEXT PRIMARY KEY,
	spec    TEXT NOT NULL,
	version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS nodes (
	name      TEXT PRIMARY KEY,
	cpu       INTEGER NOT NULL,
	mem_mb    INTEGER NOT NULL,
	gpu       INTEGER NOT NULL,
	draining  INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS tasks (
	seq     INTEGER PRIMARY KEY AUTOINCREMENT,
	id      TEXT NOT NULL UNIQUE,
	job     TEXT NOT NULL,
	node    TEXT NOT NULL,
	state   TEXT NOT NULL,
	version INTEGER NOT NULL,
	addr    TEXT NOT NULL DEFAULT '',
	created INTEGER NOT NULL,
	ended   INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS secrets (
	name  TEXT PRIMARY KEY,
	value TEXT NOT NULL -- encrypted
);
CREATE TABLE IF NOT EXISTS volumes (
	name TEXT PRIMARY KEY,
	node TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS addresses (
	name   TEXT PRIMARY KEY,
	holder TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS raft_log (
	idx  INTEGER PRIMARY KEY,
	term INTEGER NOT NULL,
	data BLOB,
	members TEXT NOT NULL DEFAULT 'null'
);
CREATE TABLE IF NOT EXISTS raft_state (
	id        INTEGER PRIMARY KEY CHECK (id = 1),
	term      INTEGER NOT NULL DEFAULT 0,
	voted_for INTEGER NOT NULL DEFAULT 0,
	applied   INTEGER NOT NULL DEFAULT 0,
	base      INTEGER NOT NULL DEFAULT 0,
	base_term INTEGER NOT NULL DEFAULT 0,
	members   TEXT NOT NULL DEFAULT 'null'
);
INSERT OR IGNORE INTO raft_state (id) VALUES (1);
CREATE INDEX IF NOT EXISTS tasks_state ON tasks (state);`

type Store struct {
	db *sql.DB
}

func Open(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	// SQLite allows one writer at a time, so share one connection.
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) Jobs() (map[string]Job, error) {
	rows, err := s.db.Query(`SELECT spec, version FROM jobs`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	jobs := map[string]Job{}
	for rows.Next() {
		var spec string
		var version int
		if err := rows.Scan(&spec, &version); err != nil {
			return nil, err
		}
		var j Job
		if err := json.Unmarshal([]byte(spec), &j); err != nil {
			return nil, err
		}
		j.Version = version
		jobs[j.Name] = j
	}
	return jobs, rows.Err()
}

// Secrets returns the encrypted values by name.
func (s *Store) Secrets() (map[string]string, error) {
	return s.pairs(`SELECT name, value FROM secrets`)
}

// Volumes returns which node each volume is on.
func (s *Store) Volumes() (map[string]string, error) {
	return s.pairs(`SELECT name, node FROM volumes`)
}

// Addresses returns which load balancer holds each shared address.
func (s *Store) Addresses() (map[string]string, error) {
	return s.pairs(`SELECT name, holder FROM addresses`)
}

func (s *Store) pairs(query string) (map[string]string, error) {
	rows, err := s.db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := map[string]string{}
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, rows.Err()
}

func (s *Store) Nodes() ([]Node, error) {
	rows, err := s.db.Query(`SELECT name, cpu, mem_mb, gpu, draining FROM nodes ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var nodes []Node
	for rows.Next() {
		var n Node
		if err := rows.Scan(&n.Name, &n.CPU, &n.MemMB, &n.GPU, &n.Draining); err != nil {
			return nil, err
		}
		nodes = append(nodes, n)
	}
	return nodes, rows.Err()
}

// LiveTasks returns every task that may still have a container, oldest first.
func (s *Store) LiveTasks() ([]Task, error) {
	rows, err := s.db.Query(`
		SELECT seq, id, job, node, state, version, addr, created FROM tasks
		WHERE state IN (?, ?, ?) ORDER BY seq`, Pending, Running, Stopping)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tasks []Task
	for rows.Next() {
		var t Task
		var created int64
		if err := rows.Scan(&t.Seq, &t.ID, &t.Job, &t.Node, &t.State, &t.Version, &t.Addr, &created); err != nil {
			return nil, err
		}
		t.Created = time.UnixMilli(created)
		tasks = append(tasks, t)
	}
	return tasks, rows.Err()
}

// Crashes counts a job's crashes since a time, and when the last one was.
func (s *Store) Crashes(job string, since time.Time) (int, time.Time, error) {
	var n int
	var last int64
	err := s.db.QueryRow(`
		SELECT COUNT(*), COALESCE(MAX(ended), 0) FROM tasks
		WHERE job = ? AND state = ? AND ended >= ?`, job, Failed, since.UnixMilli()).Scan(&n, &last)
	return n, time.UnixMilli(last), err
}
