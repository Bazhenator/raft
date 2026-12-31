// Package httptransport is the transport layer: Raft RPCs and the REST API over HTTP+JSON.
//
//   - Client sends requests to other nodes (implements raft.Transport).
//   - Server accepts requests and passes them to the logic layer.
package httptransport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/Bazhenator/raft/internal/models"
)

// Paths of the internal Raft RPC endpoints.
const (
	pathRequestVote   = "/raft/request-vote"
	pathAppendEntries = "/raft/append-entries"
	pathStatus        = "/status"
)

// Client calls other nodes over HTTP.
type Client struct {
	http    *http.Client
	timeout time.Duration
}

// minBytesPerSecond is the slowest link on which a large request is still given time to finish.
const minBytesPerSecond = 1 << 20

// maxIdlePerPeer is how many open connections to one peer are kept for reuse. On a slow
// link several heartbeats are on their way at once; the default (2) would make most of
// them open a new connection every time.
const maxIdlePerPeer = 32

// NewClient creates a client; timeout bounds a small request (vote, heartbeat, status).
func NewClient(timeout time.Duration) *Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConnsPerHost = maxIdlePerPeer
	return &Client{http: &http.Client{Transport: tr}, timeout: timeout}
}

// checksPerConn is how many checks of KeepConnected go over one connection.
const checksPerConn = 4

// KeepConnected checks every peer with GET /status each interval until ctx is done, whatever
// the role of this node is. A follower sends no RPCs by itself, so without this it would open
// its first connection only when it starts an election; behind a slow proxy that costs an extra
// round trip, and nobody can see beforehand that its outgoing links work.
//
// The checks use their own connection to each peer and renew it regularly: a proxy may count
// the traffic of a connection only when it is closed (Toxiproxy does). RPC connections stay open.
// The answers are not used: Raft decisions depend only on RequestVote and AppendEntries.
func (c *Client) KeepConnected(ctx context.Context, peers map[int]string, interval time.Duration) {
	for _, addr := range peers {
		go func() {
			checks := NewClient(c.timeout)
			t := time.NewTicker(interval)
			defer t.Stop()
			for i := 1; ; i++ {
				_, _ = checks.Status(addr)
				if i%checksPerConn == 0 {
					checks.http.CloseIdleConnections()
				}
				select {
				case <-ctx.Done():
					return
				case <-t.C:
				}
			}
		}()
	}
}

// requestTimeout is the time given to a request with size bytes of body. A large value may
// take seconds to transfer, but a small request must fail soon: if the network swallows its
// packets, the leader waits for this answer before it sends entries to that peer again.
func (c *Client) requestTimeout(size int) time.Duration {
	return c.timeout + time.Duration(size)*time.Second/minBytesPerSecond
}

func (c *Client) RequestVote(addr string, args models.RequestVoteArgs) (models.RequestVoteReply, error) {
	var reply models.RequestVoteReply
	err := c.post(addr, pathRequestVote, args, &reply)
	return reply, err
}

func (c *Client) AppendEntries(addr string, args models.AppendEntriesArgs) (models.AppendEntriesReply, error) {
	var reply models.AppendEntriesReply
	err := c.post(addr, pathAppendEntries, args, &reply)
	return reply, err
}

func (c *Client) Status(addr string) (models.Status, error) {
	var st models.Status

	err := c.do(http.MethodGet, addr, pathStatus, nil, &st)
	return st, err
}

func (c *Client) post(addr, path string, req, resp any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	return c.do(http.MethodPost, addr, path, body, resp)
}

func (c *Client) do(method, addr, path string, body []byte, resp any) error {
	ctx, cancel := context.WithTimeout(context.Background(), c.requestTimeout(len(body)))
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, method, "http://"+addr+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	r, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer r.Body.Close()

	if r.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", r.StatusCode)
	}
	return json.NewDecoder(r.Body).Decode(resp)
}
