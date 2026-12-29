package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/JohnThuan/sampan/internal/api"
	"github.com/JohnThuan/sampan/internal/lb"
	"github.com/JohnThuan/sampan/internal/metrics"
)

// pairs collects repeated a=b flags.
type pairs map[string]string

func (p pairs) String() string { return "" }
func (p pairs) Set(v string) error {
	a, b, ok := strings.Cut(v, "=")
	if !ok {
		return fmt.Errorf("want something like a=b, got %q", v)
	}
	p[a] = b
	return nil
}

func main() {
	ports, hosts := pairs{}, pairs{}
	server := flag.String("server", "http://127.0.0.1:7070", "control plane URL, or several separated by commas")
	flag.Var(ports, "tcp", "listen address and service, like :8080=twistd (can be repeated)")
	flag.Var(hosts, "host", "hostname and service, like twistd.sampan.dev=twistd (can be repeated)")
	tlsAddr := flag.String("tls", ":443", "address for -host routes")
	certFile := flag.String("cert", "", "certificate file; without one, TLS is passed through to the backends")
	keyFile := flag.String("key", "", "private key file")
	hashPort := flag.Bool("hash-port", false, "hash on client IP and port instead of just IP")
	metricsAddr := flag.String("metrics", "127.0.0.1:7071", "address for /metrics")
	floating := flag.String("floating", "", "address to share with other load balancers, like 10.0.0.100/24")
	dev := flag.String("dev", "eth0", "network device for -floating")
	flag.Parse()
	if len(ports)+len(hosts) == 0 {
		log.Fatal("nothing to do: pass -tcp or -host")
	}

	l := &lb.LB{Client: &api.Client{URLs: *server, Token: os.Getenv("SAMPAN_TOKEN")}, HashPort: *hashPort}
	errs := make(chan error)

	for addr, service := range ports {
		ln := listen(addr)
		log.Printf("%s -> %s", addr, service)
		go func() { errs <- l.ServeTCP(ln, service) }()
	}
	if len(hosts) > 0 {
		var cert *tls.Certificate
		if *certFile != "" {
			c, err := tls.LoadX509KeyPair(*certFile, *keyFile)
			if err != nil {
				log.Fatal(err)
			}
			cert = &c
		}
		ln := listen(*tlsAddr)
		log.Printf("%s -> %v", *tlsAddr, map[string]string(hosts))
		go func() { errs <- l.ServeTLS(ln, hosts, cert) }()
	}
	go func() {
		http.HandleFunc("GET /metrics", metrics.Handler)
		errs <- http.ListenAndServe(*metricsAddr, nil)
	}()
	go l.Watch(context.Background())

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	done := make(chan struct{})
	if *floating != "" {
		host, err := os.Hostname()
		if err != nil {
			log.Fatal(err)
		}
		f := &lb.Floating{Holder: host, Renew: func(holder string, release bool) (bool, error) {
			return l.Client.HoldAddress(*floating, holder, release)
		}}
		f.OnDevice(*floating, *dev)
		go func() { f.Run(ctx); close(done) }()
	} else {
		go func() { <-ctx.Done(); close(done) }()
	}
	select {
	case err := <-errs:
		log.Fatal(err)
	case <-done:
	}
}

func listen(addr string) net.Listener {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatal(err)
	}
	return ln
}
