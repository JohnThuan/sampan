package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/JohnThuan/sampan/internal/state"
)

// Client talks to whichever control plane is the leader.
type Client struct {
	URLs  string // separated by commas
	Token string

	mu   sync.Mutex
	good int // the one that worked last time
}

var httpClient = &http.Client{Timeout: time.Second}

func (c *Client) SubmitJob(job state.Job) error {
	return c.do("POST", "/jobs", job, nil)
}

func (c *Client) Drain(node string) error {
	return c.do("POST", "/nodes/"+url.PathEscape(node)+"/drain", nil, nil)
}

func (c *Client) Undrain(node string) error {
	return c.do("POST", "/nodes/"+url.PathEscape(node)+"/undrain", nil, nil)
}

func (c *Client) Services() (map[string]Service, error) {
	var resp map[string]Service
	err := c.do("GET", "/services", nil, &resp)
	return resp, err
}

func (c *Client) Heartbeat(req HeartbeatRequest) (HeartbeatResponse, error) {
	var resp HeartbeatResponse
	err := c.do("POST", "/heartbeat", req, &resp)
	return resp, err
}

func (c *Client) Status() (Status, error) {
	var resp Status
	err := c.do("GET", "/status", nil, &resp)
	return resp, err
}

// do tries each control plane once, starting with the last good one.
func (c *Client) do(method, path string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	urls := strings.Split(c.URLs, ",")
	c.mu.Lock()
	start := c.good
	c.mu.Unlock()

	for i := range urls {
		at := (start + i) % len(urls)
		var retry bool
		retry, err = c.try(method, strings.TrimRight(urls[at], "/")+path, body, out)
		if err == nil {
			c.mu.Lock()
			c.good = at
			c.mu.Unlock()
			return nil
		}
		if !retry {
			return err
		}
	}
	return err
}

func (c *Client) try(method, url string, body []byte, out any) (retry bool, err error) {
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return true, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(resp.Body)
		retry := resp.StatusCode == http.StatusMisdirectedRequest || resp.StatusCode >= 500
		return retry, fmt.Errorf("%s: %s", url, strings.TrimSpace(string(msg)))
	}
	if out == nil {
		return false, nil
	}
	return false, json.NewDecoder(resp.Body).Decode(out)
}
