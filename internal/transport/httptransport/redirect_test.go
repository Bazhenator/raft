package httptransport

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRedirectToLeader(t *testing.T) {
	cases := []struct{ leader, host, want string }{
		{"127.0.0.1:8003", "192.168.1.5:8001", "http://192.168.1.5:8003/query?key=x"}, // -local: host of the request
		{"127.0.0.1:8003", "localhost:8001", "http://localhost:8003/query?key=x"},
		{"192.168.1.9:8001", "192.168.1.5:8001", "http://192.168.1.9:8001/query?key=x"}, // real address: kept
	}
	for _, c := range cases {
		r := httptest.NewRequest(http.MethodPost, "/query?key=x", nil)
		r.Host = c.host
		w := httptest.NewRecorder()
		redirectToLeader(w, r, c.leader)
		if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Location") != c.want {
			t.Fatalf("%+v: %d %q", c, w.Code, w.Header().Get("Location"))
		}
	}
}
