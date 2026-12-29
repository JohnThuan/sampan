package runtime

import (
	"encoding/base64"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
)

// The first create fails because the image isn't there, so Start has to pull
// it with the login and try again.
func TestPullsPrivateImage(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "docker.sock")
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	pulled, started := false, false
	go http.Serve(ln, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/images/create":
			raw, _ := base64.URLEncoding.DecodeString(r.Header.Get("X-Registry-Auth"))
			pulled = r.URL.Query().Get("fromImage") == "ghcr.io/me/app:latest" &&
				strings.Contains(string(raw), `"password":"pw"`) && strings.Contains(string(raw), `"serveraddress":"ghcr.io"`)
		case r.URL.Path == "/containers/create" && !pulled:
			w.WriteHeader(404)
		case r.URL.Path == "/containers/create":
			w.WriteHeader(201)
		case strings.HasSuffix(r.URL.Path, "/start"):
			started = true
			w.WriteHeader(204)
		}
	}))
	d := NewDocker("A", "127.0.0.1", socket)
	err = d.Start(Spec{ID: "app-1", Image: "ghcr.io/me/app", Registry: &Login{Username: "me", Password: "pw"}})
	if err != nil || !pulled || !started {
		t.Fatalf("pulled=%v started=%v: %v", pulled, started, err)
	}
}
