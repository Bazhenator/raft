package httptransport

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Bazhenator/raft/internal/raft"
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

// Nodes behind a proxy: a follower sends the client to the leader's advertised address.
func TestRedirectToAdvertisedAddress(t *testing.T) {
	h := &handlers{advertise: map[int]string{3: "10.0.0.5:9003"}}
	r := httptest.NewRequest(http.MethodPost, "/cas", nil)
	r.Host = "10.0.0.5:9001"
	w := httptest.NewRecorder()
	h.clientError(w, r, &raft.NotLeaderError{LeaderID: 3, LeaderAddr: "127.0.0.1:8003"})
	if got := w.Header().Get("Location"); w.Code != http.StatusTemporaryRedirect || got != "http://10.0.0.5:9003/cas" {
		t.Fatalf("%d %q", w.Code, got)
	}
}
