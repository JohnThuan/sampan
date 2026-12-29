package runtime

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const (
	nodeLabel      = "sampan.node"
	singletonLabel = "sampan.singleton"
	healthLabel    = "sampan.health"
)

// Docker talks to the Docker Engine API over its unix socket.
type Docker struct {
	node string
	ip   string
	http *http.Client
}

// NewDocker publishes task ports on ip, so ip must be one the load balancer
// can reach.
func NewDocker(node, ip, socket string) *Docker {
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, "unix", socket)
	}
	return &Docker{node: node, ip: ip, http: &http.Client{Transport: &http.Transport{DialContext: dial}}}
}

func (d *Docker) List() ([]Container, error) {
	filters, _ := json.Marshal(map[string][]string{"label": {nodeLabel + "=" + d.node}})
	code, body, err := d.call("GET", "/containers/json?all=1&filters="+url.QueryEscape(string(filters)), nil)
	if err != nil {
		return nil, err
	}
	if code != 200 {
		return nil, fmt.Errorf("list containers: %d %s", code, body)
	}
	var raw []struct {
		Names  []string
		State  string
		Labels map[string]string
		Ports  []struct {
			IP         string
			PublicPort int
		}
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, err
	}
	var out []Container
	for _, c := range raw {
		if len(c.Names) == 0 {
			continue
		}
		ct := Container{
			ID:        strings.TrimPrefix(c.Names[0], "/"),
			Running:   c.State == "running",
			Singleton: c.Labels[singletonLabel] == "true",
			Health:    c.Labels[healthLabel],
		}
		for _, p := range c.Ports {
			if p.PublicPort != 0 && p.IP == d.ip {
				ct.Addr = net.JoinHostPort(d.ip, strconv.Itoa(p.PublicPort))
			}
		}
		out = append(out, ct)
	}
	return out, nil
}

func (d *Docker) Start(spec Spec) error {
	code, body, err := d.create(spec)
	if err != nil {
		return err
	}
	if code == 404 {
		if err := d.pull(spec.Image, spec.Registry); err != nil {
			return err
		}
		if code, body, err = d.create(spec); err != nil {
			return err
		}
	}
	// 409 means an earlier try already created it, so just start it.
	if code != 201 && code != 409 {
		return fmt.Errorf("create %s: %d %s", spec.ID, code, body)
	}

	code, body, err = d.call("POST", "/containers/"+spec.ID+"/start", nil)
	if err != nil {
		return err
	}
	if code != 204 && code != 304 {
		return fmt.Errorf("start %s: %d %s", spec.ID, code, body)
	}
	return nil
}

func (d *Docker) Stop(id string) error {
	if _, _, err := d.call("POST", "/containers/"+id+"/stop?t=10", nil); err != nil {
		return err
	}
	return d.Kill(id)
}

func (d *Docker) Kill(id string) error {
	code, body, err := d.call("DELETE", "/containers/"+id+"?force=1", nil)
	if err != nil {
		return err
	}
	if code != 204 && code != 404 {
		return fmt.Errorf("remove %s: %d %s", id, code, body)
	}
	return nil
}

func (d *Docker) create(spec Spec) (int, []byte, error) {
	host := map[string]any{
		"NanoCpus": int64(spec.CPU) * 1_000_000,
		"Memory":   int64(spec.MemMB) << 20,
	}
	config := map[string]any{
		"Image": spec.Image,
		"Env":   spec.Env,
		"Labels": map[string]string{
			nodeLabel:      d.node,
			singletonLabel: strconv.FormatBool(spec.Singleton),
			healthLabel:    spec.Health,
		},
		"HostConfig": host,
	}
	if spec.Port != 0 {
		// An empty HostPort lets Docker pick a free one.
		port := fmt.Sprintf("%d/tcp", spec.Port)
		config["ExposedPorts"] = map[string]any{port: struct{}{}}
		host["PortBindings"] = map[string]any{port: []map[string]string{{"HostIp": d.ip, "HostPort": ""}}}
	}
	var mounts []map[string]string
	for _, v := range spec.Volumes {
		name, path, _ := strings.Cut(v, ":")
		mounts = append(mounts, map[string]string{"Type": "volume", "Source": "sampan-" + name, "Target": path})
	}
	host["Mounts"] = mounts
	if spec.GPU > 0 {
		host["DeviceRequests"] = []map[string]any{{
			"Driver":       "nvidia",
			"Count":        spec.GPU,
			"Capabilities": [][]string{{"gpu"}},
		}}
	}
	return d.call("POST", "/containers/create?name="+url.QueryEscape(spec.ID), config)
}

func (d *Docker) pull(image string, login *Login) error {
	// Without a tag, the API pulls every tag of the image.
	if !strings.Contains(image[strings.LastIndex(image, "/")+1:], ":") && !strings.Contains(image, "@") {
		image += ":latest"
	}
	auth := ""
	if login != nil {
		registry := RegistryOf(image)
		if registry == "docker.io" {
			registry = "https://index.docker.io/v1/"
		}
		raw, err := json.Marshal(map[string]string{
			"username": login.Username, "password": login.Password, "serveraddress": registry,
		})
		if err != nil {
			return err
		}
		auth = base64.URLEncoding.EncodeToString(raw)
	}
	code, body, err := d.callAuth("POST", "/images/create?fromImage="+url.QueryEscape(image), nil, auth)
	if err != nil {
		return err
	}
	if code != 200 {
		return fmt.Errorf("pull %s: %d %s", image, code, body)
	}
	return nil
}

func (d *Docker) call(method, path string, in any) (int, []byte, error) {
	return d.callAuth(method, path, in, "")
}

func (d *Docker) callAuth(method, path string, in any, auth string) (int, []byte, error) {
	var body bytes.Buffer
	if in != nil {
		if err := json.NewEncoder(&body).Encode(in); err != nil {
			return 0, nil, err
		}
	}
	req, err := http.NewRequest(method, "http://docker"+path, &body)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if auth != "" {
		req.Header.Set("X-Registry-Auth", auth)
	}
	resp, err := d.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	return resp.StatusCode, out, err
}
