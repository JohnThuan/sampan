package lb

import (
	"context"
	"fmt"
	"log"
	"os/exec"
	"strings"
	"time"

	"github.com/JohnThuan/sampan/internal/state"
)

// Floating is an IP address shared by several load balancers. Whoever holds
// its lease has the address, and the others wait to take over.
type Floating struct {
	Holder string // this load balancer's name
	// Renew asks the control plane for the lease, and gives it up if release
	// is set. It returns whether we have it.
	Renew    func(holder string, release bool) (bool, error)
	Up, Down func() error
}

// Run keeps trying to get and keep the address until ctx ends, and then hands
// it over right away.
func (f *Floating) Run(ctx context.Context) {
	// If we crashed while holding it, it may still be there.
	f.Down()
	have := false
	var renewed time.Time
	for {
		// Counted from before the request, so we always stop using the address
		// before someone else may start.
		sent := time.Now()
		mine, err := f.Renew(f.Holder, false)
		if err == nil && mine {
			renewed = sent
		}
		want := err == nil && mine || err != nil && time.Since(renewed) < state.AddressTTL
		if want != have {
			change := f.Down
			if want {
				change = f.Up
			}
			if err := change(); err != nil {
				log.Printf("floating address: %v", err)
			} else {
				have = want
				log.Printf("floating address: have=%v", have)
			}
		}

		select {
		case <-ctx.Done():
			if have {
				f.Down()
				f.Renew(f.Holder, true)
			}
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// OnDevice puts the address on a network device of this machine. addr is
// like 10.0.0.100/24.
func (f *Floating) OnDevice(addr, dev string) {
	ip, _, _ := strings.Cut(addr, "/")
	f.Down = func() error {
		out, err := command("ip", "addr", "del", addr, "dev", dev)
		if err != nil && (strings.Contains(out, "Cannot assign") || strings.Contains(out, "not found")) {
			return nil // it wasn't there
		}
		return err
	}
	f.Up = func() error {
		if _, err := command("ip", "addr", "replace", addr, "dev", dev); err != nil {
			return err
		}
		// Tell the network that the address has moved to this machine.
		_, err := command("arping", "-U", "-c", "2", "-I", dev, ip)
		return err
	}
}

func command(name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
	if err != nil {
		err = fmt.Errorf("%s %s: %v: %s", name, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return string(out), err
}
