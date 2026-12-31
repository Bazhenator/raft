package httptransport

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Bazhenator/raft/internal/models"
)

// The network may swallow a request with entries (a proxy cut the link and didn't close the
// connection). The call must fail soon: until it returns, the leader sends no entries to that peer.
func TestSwallowedEntriesFailSoon(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer srv.Close()
	defer close(release)

	c := NewClient(100 * time.Millisecond)
	start := time.Now()
	_, err := c.AppendEntries(strings.TrimPrefix(srv.URL, "http://"), models.AppendEntriesArgs{
		Term: 1, Entries: []models.LogEntry{{Term: 1, Command: json.RawMessage(`{"op":"put"}`)}},
	})
	if err == nil {
		t.Fatal("no answer must be an error")
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("failed only after %s", d)
	}
}

// A large value gets time to be transferred.
func TestRequestTimeoutGrowsWithSize(t *testing.T) {
	c := NewClient(100 * time.Millisecond)
	if d := c.requestTimeout(60 << 20); d < 60*time.Second {
		t.Fatalf("60 MiB got only %s", d)
	}
}

// Every peer is contacted regularly even if the node has no RPCs to send (a follower),
// and the connection is renewed.
func TestKeepConnected(t *testing.T) {
	hits, closed := make(chan struct{}, 1000), make(chan struct{}, 1000)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == pathStatus {
			hits <- struct{}{}
		}
		_, _ = w.Write([]byte("{}"))
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateClosed {
			closed <- struct{}{}
		}
	}
	srv.Start()
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	NewClient(time.Second).KeepConnected(ctx, map[int]string{2: strings.TrimPrefix(srv.URL, "http://")}, 10*time.Millisecond)
	for i := 0; i < 3; i++ {
		select {
		case <-hits:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d checks", i)
		}
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("the connection is never renewed")
	}
}
