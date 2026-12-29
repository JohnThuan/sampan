package main

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/JohnThuan/sampan/internal/api"
	"github.com/JohnThuan/sampan/internal/cluster"
	"github.com/JohnThuan/sampan/internal/scheduler"
	"github.com/JohnThuan/sampan/internal/secret"
	"github.com/JohnThuan/sampan/internal/state"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7070", "address to listen on")
	db := flag.String("db", "sampan.db", "database file")
	id := flag.Int("id", 1, "this control plane's number, starting at 1")
	url := flag.String("url", "", "how the others reach this one (default http:// plus -addr)")
	join := flag.Bool("join", false, "wait to be added to a running cluster")
	peerList := flag.String("peers", "", "the other control planes, like 2=http://10.0.0.2:7070,3=http://10.0.0.3:7070")
	spread := flag.Bool("spread", false, "spread tasks out instead of packing them")
	flag.DurationVar(&state.NodeTimeout, "node-timeout", state.NodeTimeout, "silence before a node counts as dead")
	flag.Parse()
	if state.NodeTimeout >= state.LeaseTTL {
		log.Fatalf("-node-timeout must be below the %v lease", state.LeaseTTL)
	}
	if *url == "" {
		*url = "http://" + *addr
	}
	members, err := parsePeers(*id, *peerList)
	if err != nil {
		log.Fatal(err)
	}
	members[*id] = *url
	if *join {
		members = nil
	}

	token := os.Getenv("SAMPAN_TOKEN")
	host, _, err := net.SplitHostPort(*addr)
	if err != nil {
		log.Fatal(err)
	}
	if ip := net.ParseIP(host); token == "" && (ip == nil || !ip.IsLoopback()) {
		log.Fatal("set SAMPAN_TOKEN to listen on anything but localhost")
	}

	var box *secret.Box
	if key := os.Getenv("SAMPAN_KEY"); key != "" {
		if box, err = secret.NewBox(key); err != nil {
			log.Fatalf("SAMPAN_KEY: %v", err)
		}
	}

	store, err := state.Open(*db)
	if err != nil {
		log.Fatal(err)
	}
	c, err := cluster.Start(*id, *url, members, token, store)
	if err != nil {
		log.Fatal(err)
	}

	go func() {
		sched := &scheduler.Scheduler{Store: store, Spread: *spread, LastSeen: c.LastSeen}
		for range time.Tick(time.Second) {
			err := c.Update(func() ([]state.Cmd, error) { return sched.Plan(time.Now()) })
			if err != nil && !errors.Is(err, cluster.ErrNotLeader) {
				log.Printf("scheduler: %v", err)
			}
		}
	}()

	log.Printf("control plane %d on %s", *id, *addr)
	server := &api.Server{Cluster: c, Token: token, Box: box}
	log.Fatal(http.ListenAndServe(*addr, server.Handler()))
}

func parsePeers(id int, list string) (map[int]string, error) {
	peers := map[int]string{}
	if list == "" {
		return peers, nil
	}
	for _, p := range strings.Split(list, ",") {
		num, url, _ := strings.Cut(p, "=")
		n, err := strconv.Atoi(num)
		if err != nil || n < 1 || n == id || url == "" || peers[n] != "" {
			return nil, fmt.Errorf("bad peer %q", p)
		}
		peers[n] = strings.TrimRight(url, "/")
	}
	return peers, nil
}
