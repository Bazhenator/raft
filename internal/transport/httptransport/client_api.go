package httptransport

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	"github.com/Bazhenator/raft/internal/raft"
)

// Client API from client_openapi.json:
//
//	POST /query  {"key": "...", "value": <any JSON>}  write through the Raft log
//	GET  /query?key=...                              linearizable read -> {"key", "value"}
//	GET  /log                                        client commands of this node's log
//
// Any node accepts POST/GET /query: a follower answers 307 Temporary Redirect with
// Location = the same request on the leader (307 keeps the method and the body, so
// POST stays POST). Invalid input gets 422 in FastAPI's format.

// maxBody limits the size of a client request body (large values are allowed).
const maxBody = 64 << 20

func (h *handlers) queryPost(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeDetail(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("body is larger than %d MiB", maxBody>>20))
			return
		}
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
		h.clientError(w, r, err)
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
		h.clientError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

// logGet answers with this node's own log: not redirected, so each node can be inspected.
func (h *handlers) logGet(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.ht.Log())
}

// clientError maps service/Raft errors to HTTP. A non-leader that knows the leader redirects.
func (h *handlers) clientError(w http.ResponseWriter, r *http.Request, err error) {
	var notLeader *raft.NotLeaderError
	switch {
	case errors.As(err, &notLeader) && notLeader.Known():
		redirectToLeader(w, r, notLeader.LeaderAddr)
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

// redirectToLeader answers 307 with Location = the same request on the leader.
// 307 (not 301/302) obliges the client to repeat the same method with the same body.
//
// If the leader's address is a loopback one (cluster started with -local), the host is
// taken from this request, so a client on another device gets 192.168.x.x:<leader port>
// and not 127.0.0.1, which would point to the client's own machine.
func redirectToLeader(w http.ResponseWriter, r *http.Request, leaderAddr string) {
	host, port, err := net.SplitHostPort(leaderAddr)
	if err != nil {
		writeDetail(w, http.StatusInternalServerError, "bad leader address "+leaderAddr)
		return
	}
	if ip := net.ParseIP(host); ip != nil && (ip.IsLoopback() || ip.IsUnspecified()) {
		if reqHost, _, err := net.SplitHostPort(r.Host); err == nil {
			host = reqHost
		}
	}
	loc := "http://" + net.JoinHostPort(strings.Trim(host, "[]"), port) + r.URL.RequestURI()
	w.Header().Set("Location", loc)
	writeDetail(w, http.StatusTemporaryRedirect, "not a leader, redirect to the leader: "+loc)
}
