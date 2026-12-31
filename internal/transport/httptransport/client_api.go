package httptransport

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	"github.com/Bazhenator/raft/internal/models"
	"github.com/Bazhenator/raft/internal/raft"
	"github.com/Bazhenator/raft/internal/service"
)

// Client API (openapi_lock.json):
//
//	POST /query    {"key", "value": <any JSON>}           unconditional write
//	GET  /query?key=...                                   read -> {"key", "value"}; 404 if no key
//	POST /cas      {"key", "expected", "new"}             compare-and-swap
//	POST /lock     {"key", "owner_id", "ttl"}             acquire or renew a lease
//	POST /release  {"key", "owner_id"}                    release own lease
//	GET  /log                                             puts of this node's log
//
// Every applied POST answers 200 {"leader_log_index": N}. Any node accepts the requests:
// a follower answers 307 Temporary Redirect with Location = the same request on the
// leader (307 keeps the method and the body). Errors are {"error": "<code>"}, invalid
// input gets 422 in FastAPI's format.

// maxBody limits the size of a client request body (large values are allowed).
const maxBody = 64 << 20

// Error codes of the contract.
const (
	codeLeaderUnknown  = "leader_unknown"   // 503: not accepted, no leader known
	codeLeaderNotReady = "leader_not_ready" // 503: not accepted, new leader catching up
	codeApplyTimeout   = "apply_timeout"    // 503: outcome unknown
	codeEntryLost      = "entry_lost"       // 409: not applied, replaced by another leader
)

// readBody reads a client request body. On error it answers and returns ok=false.
func readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeDetail(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("body is larger than %d MiB", maxBody>>20))
			return nil, false
		}
		writeDetail(w, http.StatusBadRequest, err.Error())
		return nil, false
	}
	return body, true
}

// post is the common path of every client POST: read and validate the body,
// call the service, answer 200 with the log index or map the error.
func post[T any](h *handlers, parse func([]byte) (T, []validationError), call func(T) (models.WriteResult, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, ok := readBody(w, r)
		if !ok {
			return
		}
		in, verrs := parse(body)
		if len(verrs) > 0 {
			writeValidation(w, verrs)
			return
		}
		out, err := call(in)
		if err != nil {
			h.clientError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, out)
	}
}

func (h *handlers) queryPost() http.HandlerFunc   { return post(h, parsePostBody, h.ht.Put) }
func (h *handlers) casPost() http.HandlerFunc     { return post(h, parseCASBody, h.ht.CAS) }
func (h *handlers) lockPost() http.HandlerFunc    { return post(h, parseLockBody, h.ht.Lock) }
func (h *handlers) releasePost() http.HandlerFunc { return post(h, parseReleaseBody, h.ht.Release) }

func (h *handlers) queryGet(w http.ResponseWriter, r *http.Request) {
	key, verrs := parseKeyQuery(r.URL.Query())
	if len(verrs) > 0 {
		writeValidation(w, verrs)
		return
	}

	out, err := h.ht.Get(key)
	if err != nil {
		if errors.Is(err, raft.ErrTimeout) { // leadership not confirmed: nothing was changed
			writeError(w, http.StatusServiceUnavailable, codeLeaderUnknown)
			return
		}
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
		if public, ok := h.advertise[notLeader.LeaderID]; ok {
			redirect(w, "http://"+public+r.URL.RequestURI())
			return
		}
		redirectToLeader(w, r, notLeader.LeaderAddr)
	case errors.As(err, &notLeader), errors.Is(err, raft.ErrNodeDown):
		writeError(w, http.StatusServiceUnavailable, codeLeaderUnknown)
	case errors.Is(err, raft.ErrNotReady):
		writeError(w, http.StatusServiceUnavailable, codeLeaderNotReady)
	case errors.Is(err, raft.ErrTimeout):
		writeError(w, http.StatusServiceUnavailable, codeApplyTimeout)
	case errors.Is(err, raft.ErrOverwritten):
		writeError(w, http.StatusConflict, codeEntryLost)

	case errors.Is(err, service.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, service.ErrMismatch), errors.Is(err, service.ErrLeaseHeld),
		errors.Is(err, service.ErrOwnerRetired), errors.Is(err, service.ErrLeaseChanged):
		writeError(w, http.StatusPreconditionFailed, err.Error())

	default:
		writeError(w, http.StatusInternalServerError, err.Error())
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
	redirect(w, "http://"+net.JoinHostPort(strings.Trim(host, "[]"), port)+r.URL.RequestURI())
}

func redirect(w http.ResponseWriter, loc string) {
	w.Header().Set("Location", loc)
	writeDetail(w, http.StatusTemporaryRedirect, "not a leader, redirect to the leader: "+loc)
}
