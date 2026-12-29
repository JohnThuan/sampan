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

	"github.com/JohnThuan/sampan/internal/runtime"
	"github.com/JohnThuan/sampan/internal/state"
)

// Client talks to whichever control plane is the leader.
type Client struct {
	URLs  string // separated by commas
	Token string

	mu      sync.Mutex
	good    string   // the one that worked last time
	learned []string // others the leader told us about
}

const serversHeader = "X-Sampan-Servers"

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

func (c *Client) AddControl(id int, url string) error {
	return c.do("POST", "/control", ControlPlane{ID: id, URL: url}, nil)
}

func (c *Client) RemoveControl(id int) error {
	return c.do("DELETE", fmt.Sprintf("/control/%d", id), nil, nil)
}

// HoldAddress asks for the lease on a shared address, or gives it up.
func (c *Client) HoldAddress(name, holder string, release bool) (bool, error) {
	var mine bool
	err := c.do("POST", "/addresses/"+name, holdRequest{holder, release}, &mine)
	return mine, err
}

func (c *Client) FreeVolume(name string) error {
	return c.do("DELETE", "/volumes/"+url.PathEscape(name), nil, nil)
}

func (c *Client) SetSecret(name, value string) error {
	return c.do("PUT", "/secrets/"+name, value, nil)
}

func (c *Client) DropSecret(name string) error {
	return c.do("DELETE", "/secrets/"+name, nil, nil)
}

func (c *Client) Secrets() ([]string, error) {
	var names []string
	err := c.do("GET", "/secrets", nil, &names)
	return names, err
}

// Login saves the login for a private registry.
func (c *Client) Login(registry string, login runtime.Login) error {
	raw, err := json.Marshal(login)
	if err != nil {
		return err
	}
	return c.SetSecret(registryPrefix+registry, string(raw))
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
	for _, url := range c.servers() {
		var retry bool
		retry, err = c.try(method, url+path, body, out)
		if err == nil {
			c.mu.Lock()
			c.good = url
			c.mu.Unlock()
			return nil
		}
		if !retry {
			return err
		}
	}
	return err
}

// servers lists every control plane once, the last good one first.
func (c *Client) servers() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	seen := map[string]bool{"": true}
	for _, url := range append(append([]string{c.good}, strings.Split(c.URLs, ",")...), c.learned...) {
		url = strings.TrimRight(url, "/")
		if !seen[url] {
			seen[url] = true
			out = append(out, url)
		}
	}
	return out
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
	if list := resp.Header.Get(serversHeader); list != "" {
		c.mu.Lock()
		c.learned = strings.Split(list, ",")
		c.mu.Unlock()
	}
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
