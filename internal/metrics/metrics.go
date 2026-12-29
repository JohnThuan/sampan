// Package metrics is a tiny version of the Prometheus client.
package metrics

import (
	"fmt"
	"net/http"
	"sort"
	"sync"
	"time"
)

var (
	mu     sync.Mutex
	values = map[string]float64{}
)

// Name builds a metric name with one label: Name("x", "job", "a") is x{job="a"}.
func Name(metric, label, value string) string {
	return fmt.Sprintf("%s{%s=%q}", metric, label, value)
}

func Add(name string, v float64) {
	mu.Lock()
	defer mu.Unlock()
	values[name] += v
}

func Set(name string, v float64) {
	mu.Lock()
	defer mu.Unlock()
	values[name] = v
}

func Observe(name string, d time.Duration) {
	Add(name+"_seconds_sum", d.Seconds())
	Add(name+"_seconds_count", 1)
}

func Handler(w http.ResponseWriter, r *http.Request) {
	mu.Lock()
	defer mu.Unlock()
	names := make([]string, 0, len(values))
	for n := range values {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		fmt.Fprintf(w, "%s %g\n", n, values[n])
	}
}
