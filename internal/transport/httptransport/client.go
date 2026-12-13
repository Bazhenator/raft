// Package httptransport is the transport layer: Raft RPCs and the REST API over HTTP+JSON.
//
//   - Client sends requests to other nodes (implements raft.Transport).
//   - Server accepts requests and passes them to the logic layer.
package httptransport

import (
	"bytes"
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
	http *http.Client // votes, heartbeats, status: must be fast
	bulk *http.Client // AppendEntries with entries: a large value may take seconds over Wi-Fi
}

// bulkTimeout bounds an AppendEntries that carries entries.
const bulkTimeout = 60 * time.Second

// NewClient creates a client; timeout bounds every request without log entries.
func NewClient(timeout time.Duration) *Client {
	return &Client{
		http: &http.Client{Timeout: timeout},
		bulk: &http.Client{Timeout: bulkTimeout},
	}
}

func (c *Client) RequestVote(addr string, args models.RequestVoteArgs) (models.RequestVoteReply, error) {
	var reply models.RequestVoteReply
	err := c.post(c.http, addr, pathRequestVote, args, &reply)
	return reply, err
}

func (c *Client) AppendEntries(addr string, args models.AppendEntriesArgs) (models.AppendEntriesReply, error) {
	var reply models.AppendEntriesReply
	hc := c.http
	if len(args.Entries) > 0 {
		hc = c.bulk
	}
	err := c.post(hc, addr, pathAppendEntries, args, &reply)
	return reply, err
}

func (c *Client) Status(addr string) (models.Status, error) {
	var st models.Status

	resp, err := c.http.Get("http://" + addr + pathStatus)
	if err != nil {
		return st, err
	}
	defer resp.Body.Close()

	err = json.NewDecoder(resp.Body).Decode(&st)
	return st, err
}

func (c *Client) post(hc *http.Client, addr, path string, req, resp any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}

	r, err := hc.Post("http://"+addr+path, "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer r.Body.Close()

	if r.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", r.StatusCode)
	}
	return json.NewDecoder(r.Body).Decode(resp)
}
