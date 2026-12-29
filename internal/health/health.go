package health

import (
	"net"
	"net/http"
	"time"
)

// Check reports whether addr answers in time. With a path it wants an HTTP
// response below 400, otherwise it only needs to connect.
func Check(addr, path string, timeout time.Duration) bool {
	if path == "" {
		conn, err := net.DialTimeout("tcp", addr, timeout)
		if err != nil {
			return false
		}
		conn.Close()
		return true
	}
	client := http.Client{Timeout: timeout, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Get("http://" + addr + path)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode < 400
}
