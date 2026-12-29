package lb

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JohnThuan/sampan/internal/state"
)

func TestFloatingAddressIsGivenUpInTime(t *testing.T) {
	var up, offline, taken atomic.Bool
	f := &Floating{
		Holder: "a",
		Renew: func(string, bool) (bool, error) {
			if offline.Load() {
				return false, errors.New("unreachable")
			}
			return !taken.Load(), nil
		},
		Up:   func() error { up.Store(true); return nil },
		Down: func() error { up.Store(false); return nil },
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go f.Run(ctx)
	wait := func(want bool, limit time.Duration, what string) {
		t.Helper()
		for start := time.Now(); up.Load() != want; time.Sleep(10 * time.Millisecond) {
			if time.Since(start) > limit {
				t.Fatal(what)
			}
		}
	}

	wait(true, time.Second, "never got the address")
	offline.Store(true)
	time.Sleep(state.AddressTTL / 2)
	if !up.Load() {
		t.Fatal("gave up after a short hiccup")
	}
	wait(false, state.AddressTTL, "kept an address it can't renew")
	offline.Store(false)
	wait(true, time.Second, "didn't take it back")
	taken.Store(true)
	wait(false, time.Second, "kept an address someone else has")
}
