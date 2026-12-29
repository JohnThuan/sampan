package lb

import (
	"errors"
	"log"
	"net"
	"sync"
	"time"

	"github.com/JohnThuan/sampan/internal/health"
	"github.com/JohnThuan/sampan/internal/metrics"
)

const (
	maxFails   = 3
	maxTries   = 3
	probeEvery = 500 * time.Millisecond
	// Short on purpose: a powered-off machine never answers, so every
	// connection sent its way waits this long before moving on.
	dialTimeout = 300 * time.Millisecond
)

var errNoBackend = errors.New("no healthy backend")

type backend struct {
	listed  bool // still in the registry; false means it's draining
	healthy bool
	fails   int
	conns   map[net.Conn]bool
}

// Pool tracks the backends of one service.
type Pool struct {
	name string

	mu       sync.Mutex
	path     string
	backends map[string]*backend
	ring     *Ring
}

func NewPool(name string) *Pool {
	return &Pool{name: name, backends: map[string]*backend{}, ring: NewRing(nil)}
}

// Update takes the latest addresses from the registry. Backends that left
// get no new connections, but keep the ones they have.
func (p *Pool) Update(addrs []string, path string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.path = path
	for _, b := range p.backends {
		b.listed = false
	}
	for _, addr := range addrs {
		if p.backends[addr] == nil {
			// Not healthy until the first probe says so.
			p.backends[addr] = &backend{conns: map[net.Conn]bool{}, fails: maxFails}
		}
		p.backends[addr].listed = true
	}
	for addr, b := range p.backends {
		if !b.listed && len(b.conns) == 0 {
			delete(p.backends, addr)
		}
	}
	p.rebuild()
}

// Probe checks every backend once, draining ones included.
func (p *Pool) Probe() {
	p.mu.Lock()
	path := p.path
	var addrs []string
	for addr := range p.backends {
		addrs = append(addrs, addr)
	}
	p.mu.Unlock()

	var wg sync.WaitGroup
	for _, addr := range addrs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.report(addr, health.Check(addr, path, dialTimeout))
		}()
	}
	wg.Wait()
}

func (p *Pool) report(addr string, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	b := p.backends[addr]
	if b == nil {
		return
	}
	was := b.healthy
	if ok {
		b.fails, b.healthy = 0, true
	} else {
		b.fails++
		b.healthy = b.healthy && b.fails < maxFails
	}
	if b.healthy == was {
		return
	}
	log.Printf("%s: %s healthy=%v", p.name, addr, b.healthy)
	if !b.healthy {
		// Close what's left, so clients reconnect now instead of hanging.
		for c := range b.conns {
			c.Close()
		}
	}
	p.rebuild()
}

func (p *Pool) rebuild() {
	var up []string
	for addr, b := range p.backends {
		if b.listed && b.healthy {
			up = append(up, addr)
		}
	}
	p.ring = NewRing(up)
	metrics.Set(metrics.Name("sampan_lb_backends", "service", p.name), float64(len(up)))
}

// Dial connects to the backend that owns key, or to the next ones on the
// ring if it doesn't answer. Call release when done with the connection.
func (p *Pool) Dial(key string) (conn net.Conn, release func(), err error) {
	p.mu.Lock()
	addrs := p.ring.Pick(key, maxTries)
	p.mu.Unlock()

	for _, addr := range addrs {
		conn, err := net.DialTimeout("tcp", addr, dialTimeout)
		if err != nil {
			metrics.Add(metrics.Name("sampan_lb_dial_errors_total", "service", p.name), 1)
			p.report(addr, false)
			continue
		}
		p.mu.Lock()
		b := p.backends[addr]
		if b == nil {
			p.mu.Unlock()
			conn.Close()
			continue
		}
		b.conns[conn] = true
		p.mu.Unlock()
		return conn, func() {
			conn.Close()
			p.mu.Lock()
			delete(b.conns, conn)
			p.mu.Unlock()
		}, nil
	}
	return nil, nil, errNoBackend
}
