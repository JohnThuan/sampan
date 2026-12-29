package lb

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"time"

	"github.com/JohnThuan/sampan/internal/api"
	"github.com/JohnThuan/sampan/internal/metrics"
)

type LB struct {
	Client *api.Client
	// HashPort adds the client's port to the hash key. Clients behind one
	// NAT then spread out, but a client no longer sticks to one backend.
	HashPort bool

	mu    sync.Mutex
	pools map[string]*Pool
}

func (l *LB) pool(service string) *Pool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pools == nil {
		l.pools = map[string]*Pool{}
	}
	if l.pools[service] == nil {
		l.pools[service] = NewPool(service)
	}
	return l.pools[service]
}

// Watch keeps the pools in sync with the registry and probes them. If the
// control plane is down, it carries on with the last list it got.
func (l *LB) Watch(ctx context.Context) {
	// Probing runs on its own, so a hung control plane can't slow it down.
	go every(ctx, func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, p := range l.pools {
			go p.Probe()
		}
	})

	down := false
	every(ctx, func() {
		services, err := l.Client.Services()
		if (err != nil) != down {
			down = err != nil
			log.Printf("control plane reachable=%v", !down)
		}
		if err != nil {
			return
		}
		l.mu.Lock()
		defer l.mu.Unlock()
		for name, p := range l.pools {
			p.Update(services[name].Addrs, services[name].Health)
		}
	})
}

func every(ctx context.Context, fn func()) {
	for {
		fn()
		select {
		case <-ctx.Done():
			return
		case <-time.After(probeEvery):
		}
	}
}

// ServeTCP sends every connection on ln to one service.
func (l *LB) ServeTCP(ln net.Listener, service string) error {
	l.pool(service)
	return accept(ln, func(c net.Conn) { l.proxy(c, nil, service) })
}

// ServeTLS picks the service from the hostname in the TLS handshake. With a
// certificate it decrypts here, without one it passes the raw bytes on.
func (l *LB) ServeTLS(ln net.Listener, hosts map[string]string, cert *tls.Certificate) error {
	for _, service := range hosts {
		l.pool(service)
	}
	var config *tls.Config
	if cert != nil {
		config = &tls.Config{
			Certificates: []tls.Certificate{*cert},
			GetConfigForClient: func(h *tls.ClientHelloInfo) (*tls.Config, error) {
				if hosts[h.ServerName] == "" {
					return nil, fmt.Errorf("unknown host %q", h.ServerName)
				}
				return nil, nil
			},
		}
	}
	return accept(ln, func(c net.Conn) {
		c.SetDeadline(time.Now().Add(5 * time.Second))
		var host string
		var hello []byte
		var err error
		if config != nil {
			tc := tls.Server(c, config)
			err = tc.Handshake()
			host = tc.ConnectionState().ServerName
			c = tc
		} else {
			host, hello, err = peekSNI(c)
		}
		service, ok := hosts[host]
		if err != nil || !ok {
			c.Close()
			return
		}
		c.SetDeadline(time.Time{})
		l.proxy(c, hello, service)
	})
}

func accept(ln net.Listener, handle func(net.Conn)) error {
	for {
		c, err := ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			return err
		}
		if err != nil {
			log.Printf("accept: %v", err)
			time.Sleep(50 * time.Millisecond)
			continue
		}
		go handle(c)
	}
}

func (l *LB) proxy(client net.Conn, hello []byte, service string) {
	defer client.Close()
	key := client.RemoteAddr().String()
	if !l.HashPort {
		key, _, _ = net.SplitHostPort(key)
	}

	metrics.Add(metrics.Name("sampan_lb_connections_total", "service", service), 1)
	server, release, err := l.pool(service).Dial(key)
	if err != nil {
		metrics.Add(metrics.Name("sampan_lb_rejected_total", "service", service), 1)
		return
	}
	defer release()

	active := metrics.Name("sampan_lb_connections_active", "service", service)
	metrics.Add(active, 1)
	defer metrics.Add(active, -1)

	if _, err := server.Write(hello); err != nil {
		return
	}
	done := make(chan struct{})
	go func() {
		forward(server, client)
		close(done)
	}()
	forward(client, server)
	<-done
}

// forward copies one direction. A clean end is passed along so the other
// direction can finish; an error ends both.
func forward(dst, src net.Conn) {
	_, err := io.Copy(dst, src)
	if err == nil {
		if c, ok := dst.(interface{ CloseWrite() error }); ok && c.CloseWrite() == nil {
			return
		}
	}
	dst.Close()
	src.Close()
}

var errPeeked = errors.New("peeked")

// peekSNI reads the client's first TLS message and returns the hostname in
// it, plus the bytes it read so they can be passed on.
func peekSNI(c net.Conn) (string, []byte, error) {
	var host string
	var read bytes.Buffer
	err := tls.Server(peekConn{c, io.TeeReader(c, &read)}, &tls.Config{
		GetConfigForClient: func(h *tls.ClientHelloInfo) (*tls.Config, error) {
			host = h.ServerName
			return nil, errPeeked
		},
	}).Handshake()
	if !errors.Is(err, errPeeked) {
		return "", nil, err
	}
	return host, read.Bytes(), nil
}

// peekConn lets the TLS library read the hello but never answer it.
type peekConn struct {
	net.Conn
	r io.Reader
}

func (p peekConn) Read(b []byte) (int, error)  { return p.r.Read(b) }
func (p peekConn) Write(b []byte) (int, error) { return len(b), nil }
