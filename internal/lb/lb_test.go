package lb

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRingMovesOnlyTheLostShare(t *testing.T) {
	before := NewRing([]string{"a", "b", "c", "d"})
	after := NewRing([]string{"a", "b", "c"})

	const keys = 10000
	moved := 0
	for i := 0; i < keys; i++ {
		key := fmt.Sprintf("10.0.%d.%d", i/256, i%256)
		was, now := before.Pick(key, 1)[0], after.Pick(key, 1)[0]
		if was != now {
			moved++
			if was != "d" {
				t.Fatalf("%s moved from %s, which never left", key, was)
			}
		}
	}
	share := float64(moved) / keys
	t.Logf("%.1f%% of clients moved", share*100)
	if share < 0.15 || share > 0.35 {
		t.Fatalf("%.2f of clients moved, want about 0.25", share)
	}
}

// echo answers every line with its own name.
func echo(t *testing.T, name string) net.Listener {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				for lines := bufio.NewScanner(c); lines.Scan(); {
					fmt.Fprintln(c, name)
				}
			}()
		}
	}()
	return ln
}

func ask(c net.Conn) (string, error) {
	c.SetDeadline(time.Now().Add(2 * time.Second))
	fmt.Fprintln(c, "hi")
	return bufio.NewReader(c).ReadString('\n')
}

func TestDeadBackendAndDraining(t *testing.T) {
	a, b := echo(t, "a"), echo(t, "b")
	l := &LB{HashPort: true}
	pool := l.pool("web")
	pool.Update([]string{a.Addr().String(), b.Addr().String()}, "")
	pool.Probe()

	front, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer front.Close()
	go l.ServeTCP(front, "web")
	dial := func() net.Conn {
		c, err := net.Dial("tcp", front.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}

	// Get a connection that landed on a, then drain a.
	var onA net.Conn
	for onA == nil {
		if c := dial(); must(t, c) == "a\n" {
			onA = c
		}
	}
	pool.Update([]string{b.Addr().String()}, "")
	if got := must(t, onA); got != "a\n" {
		t.Fatalf("draining cut an open connection, got %q", got)
	}
	for i := 0; i < 20; i++ {
		if got := must(t, dial()); got != "b\n" {
			t.Fatalf("new connection went to %q", got)
		}
	}

	// Bring a back, then kill it before any probe can notice.
	pool.Update([]string{a.Addr().String(), b.Addr().String()}, "")
	pool.Probe()
	a.Close()
	for i := 0; i < 20; i++ {
		if got := must(t, dial()); got != "b\n" {
			t.Fatalf("got %q after a died", got)
		}
	}
}

func must(t *testing.T, c net.Conn) string {
	t.Helper()
	got, err := ask(c)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestSNIRouting(t *testing.T) {
	// httptest's certificate covers example.com, so use that as the host.
	back := httptest.NewUnstartedServer(nil)
	back.StartTLS()
	cert := back.TLS.Certificates[0]
	back.Close()

	tlsBack, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}})
	if err != nil {
		t.Fatal(err)
	}
	defer tlsBack.Close()
	go func() {
		for {
			c, err := tlsBack.Accept()
			if err != nil {
				return
			}
			go func() {
				bufio.NewReader(c).ReadString('\n')
				io.WriteString(c, "secure\n")
				c.Close()
			}()
		}
	}()
	plain := echo(t, "plain")

	for _, tc := range []struct {
		name string
		addr string
		cert *tls.Certificate
		want string
	}{
		{"passthrough", tlsBack.Addr().String(), nil, "secure\n"},
		{"terminate", plain.Addr().String(), &cert, "plain\n"},
	} {
		l := &LB{}
		l.pool("web").Update([]string{tc.addr}, "")
		l.pool("web").Probe()
		front, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer front.Close()
		go l.ServeTLS(front, map[string]string{"example.com": "web"}, tc.cert)

		c, err := tls.Dial("tcp", front.Addr().String(), &tls.Config{ServerName: "example.com", InsecureSkipVerify: true})
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := must(t, c); got != tc.want {
			t.Errorf("%s: got %q", tc.name, got)
		}
		if _, err := tls.Dial("tcp", front.Addr().String(), &tls.Config{ServerName: "other.com", InsecureSkipVerify: true}); err == nil {
			t.Errorf("%s: unknown host was accepted", tc.name)
		}
	}
}
