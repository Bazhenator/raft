package httptransport

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// The spec lists every node with the host the browser used, this node first.
func TestOpenAPIServers(t *testing.T) {
	d := newAPIDocs(2, map[int]string{1: "127.0.0.1:8001", 2: "127.0.0.1:8002", 3: "127.0.0.1:8003"})
	r := httptest.NewRequest(http.MethodGet, "/openapi.json", nil)
	r.Host = "192.168.1.5:8002"
	w := httptest.NewRecorder()
	d.spec(w, r)

	var spec struct {
		Servers []struct{ URL string } `json:"servers"`
		Paths   map[string]any         `json:"paths"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &spec); err != nil {
		t.Fatal(err)
	}
	want := []string{"http://192.168.1.5:8002", "http://192.168.1.5:8001", "http://192.168.1.5:8003"}
	if len(spec.Servers) != len(want) {
		t.Fatalf("servers %+v", spec.Servers)
	}
	for i, s := range spec.Servers {
		if s.URL != want[i] {
			t.Fatalf("servers %+v, want %v", spec.Servers, want)
		}
	}
	for _, p := range []string{"/query", "/cas", "/lock", "/release", "/log"} {
		if _, ok := spec.Paths[p]; !ok {
			t.Fatalf("no %s in the spec", p)
		}
	}
}

func TestSwaggerUIAndCORS(t *testing.T) {
	h := withCORS(newAPIDocs(1, map[int]string{1: "127.0.0.1:8001"}).ui())
	for _, path := range []string{"/docs/", "/docs/swagger-ui/swagger-ui-bundle.js"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("%s: %d", path, w.Code)
		}
	}

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodOptions, "/query", nil))
	if w.Code != http.StatusNoContent || w.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("preflight: %d %v", w.Code, w.Header())
	}
}
