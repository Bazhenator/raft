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
	http *http.Client
}

// NewClient creates a client; timeout bounds every request.
func NewClient(timeout time.Duration) *Client {
	return &Client{http: &http.Client{Timeout: timeout}}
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

	resp, err := c.http.Get("http://" + addr + pathStatus)
	if err != nil {
		return st, err
	}
	defer resp.Body.Close()

	err = json.NewDecoder(resp.Body).Decode(&st)
	return st, err
}

func (c *Client) post(addr, path string, req, resp any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}

	r, err := c.http.Post("http://"+addr+path, "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer r.Body.Close()

	if r.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", r.StatusCode)
	}
	return json.NewDecoder(r.Body).Decode(resp)
}
