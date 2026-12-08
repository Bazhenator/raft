package httptransport

import (
	"bytes"
	"errors"
	"io"
	"net/http"

	"github.com/Bazhenator/raft/internal/raft"
)

// Client API from client_openapi.json:
//
//	POST /query  {"key": "...", "value": <any JSON>}  write through the Raft log
//	GET  /query?key=...                              linearizable read -> {"key", "value"}
//	GET  /log                                        client commands of this node's log
//
// Any node accepts POST/GET /query: a follower forwards the request to the leader
// and returns the leader's answer. Invalid input gets 422 in FastAPI's format.

// headerForwarded marks a request already forwarded once, so it is never forwarded in a loop.
const headerForwarded = "X-Raft-Forwarded-By"

// maxBody limits the size of a client request body.
const maxBody = 1 << 20

func (h *handlers) queryPost(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBody))
	if err != nil {
		writeDetail(w, http.StatusBadRequest, err.Error())
		return
	}
	in, verrs := parsePostBody(body)
	if len(verrs) > 0 {
		writeValidation(w, verrs)
		return
	}

	out, err := h.ht.Put(in)
	if err != nil {
		h.clientError(w, r, body, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (h *handlers) queryGet(w http.ResponseWriter, r *http.Request) {
	key, verrs := parseKeyQuery(r.URL.Query())
	if len(verrs) > 0 {
		writeValidation(w, verrs)
		return
	}

	out, err := h.ht.Get(key)
	if err != nil {
		h.clientError(w, r, nil, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// logGet answers with this node's own log: no forwarding, so each node can be inspected.
func (h *handlers) logGet(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.ht.Log())
}

// clientError maps service/Raft errors to HTTP. A non-leader that knows the leader forwards.
func (h *handlers) clientError(w http.ResponseWriter, r *http.Request, body []byte, err error) {
	var notLeader *raft.NotLeaderError
	switch {
	case errors.As(err, &notLeader) && notLeader.Known() && r.Header.Get(headerForwarded) == "":
		h.forward(w, r, notLeader.LeaderAddr, body)
	case errors.As(err, &notLeader), errors.Is(err, raft.ErrNodeDown):
		writeDetail(w, http.StatusServiceUnavailable, err.Error()) // no leader now: retry later
	case errors.Is(err, raft.ErrOverwritten):
		writeDetail(w, http.StatusConflict, err.Error())
	case errors.Is(err, raft.ErrTimeout):
		writeDetail(w, http.StatusGatewayTimeout, err.Error())
	default:
		writeDetail(w, http.StatusInternalServerError, err.Error())
	}
}

// forward repeats the client request on the leader and copies its answer back.
func (h *handlers) forward(w http.ResponseWriter, r *http.Request, leaderAddr string, body []byte) {
	req, err := http.NewRequestWithContext(r.Context(), r.Method,
		"http://"+leaderAddr+r.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		writeDetail(w, http.StatusInternalServerError, err.Error())
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(headerForwarded, r.Host)

	resp, err := h.forwarder.Do(req)
	if err != nil {
		writeDetail(w, http.StatusBadGateway, "leader "+leaderAddr+" is unavailable: "+err.Error())
		return
	}
	defer resp.Body.Close()

	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}
