// load sends HTTP requests, each on a new connection, and reports errors
// and latency.
package main

import (
	"flag"
	"fmt"
	"io"
	"net/http"
	"sort"
	"sync"
	"time"
)

type result struct {
	at   time.Duration
	took time.Duration
	err  error
}

func main() {
	url := flag.String("url", "http://127.0.0.1:8080/", "URL to hit")
	rate := flag.Int("rate", 200, "requests per second; 0 means as fast as possible")
	workers := flag.Int("workers", 32, "parallel requests when -rate is 0")
	duration := flag.Duration("duration", 10*time.Second, "how long to run")
	flag.Parse()

	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	var mu sync.Mutex
	var results []result
	start := time.Now()
	hit := func() {
		began := time.Now()
		err := get(client, *url)
		mu.Lock()
		results = append(results, result{began.Sub(start), time.Since(began), err})
		mu.Unlock()
	}

	var wg sync.WaitGroup
	if *rate > 0 {
		// Send on schedule even when replies are slow, or an outage would
		// quietly lower the load and hide errors.
		tick := time.NewTicker(time.Second / time.Duration(*rate))
		for time.Since(start) < *duration {
			<-tick.C
			wg.Add(1)
			go func() { defer wg.Done(); hit() }()
		}
	} else {
		for i := 0; i < *workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Since(start) < *duration {
					hit()
				}
			}()
		}
	}
	wg.Wait()
	report(results, time.Since(start))
}

func get(client *http.Client, url string) error {
	resp, err := client.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return err
	}
	if resp.StatusCode >= 500 {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

func report(results []result, took time.Duration) {
	var ok []time.Duration
	var errs []result
	for _, r := range results {
		if r.err != nil {
			errs = append(errs, r)
		} else {
			ok = append(ok, r.took)
		}
	}
	fmt.Printf("requests  %d (%.0f/s)\nerrors    %d\n", len(results), float64(len(results))/took.Seconds(), len(errs))
	if len(errs) > 0 {
		sort.Slice(errs, func(i, j int) bool { return errs[i].at < errs[j].at })
		first, last := errs[0], errs[len(errs)-1]
		fmt.Printf("  from %.2fs to %.2fs, first: %v\n", first.at.Seconds(), last.at.Seconds(), first.err)
	}
	if len(ok) > 0 {
		sort.Slice(ok, func(i, j int) bool { return ok[i] < ok[j] })
		at := func(p float64) time.Duration { return ok[int(p*float64(len(ok)-1))].Round(10 * time.Microsecond) }
		fmt.Printf("latency   p50 %v  p99 %v  max %v\n", at(.5), at(.99), at(1))
	}
}
