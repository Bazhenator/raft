package httptransport

import (
	"net/http"
	"strconv"
	"time"

	"github.com/Bazhenator/raft/internal/models"
)

// handlers translate HTTP <-> calls to the logic and service layers. No Raft logic lives here.
type handlers struct {
	node Node
	ht   Hashtable
	docs *apiDocs // Swagger UI and the OpenAPI spec

	advertise map[int]string // see ServerConfig.Advertise
}

func (h *handlers) routes() http.Handler {
	mux := http.NewServeMux()

	// Internal Raft RPC
	mux.HandleFunc("POST "+pathRequestVote, h.requestVote)
	mux.HandleFunc("POST "+pathAppendEntries, h.appendEntries)

	// REST status
	mux.HandleFunc("GET "+pathStatus, h.status)
	mux.HandleFunc("GET /cluster", h.cluster)

	// Client API (openapi_lock.json), see client_api.go
	mux.HandleFunc("POST /query", h.queryPost())
	mux.HandleFunc("GET /query", h.queryGet)
	mux.HandleFunc("POST /cas", h.casPost())
	mux.HandleFunc("POST /lock", h.lockPost())
	mux.HandleFunc("POST /release", h.releasePost())
	mux.HandleFunc("GET /log", h.logGet)

	// Swagger UI (GET /docs) and the OpenAPI spec, see docs.go
	mux.HandleFunc("GET /docs", h.docs.redirect)
	mux.Handle("GET /docs/", h.docs.ui())
	mux.HandleFunc("GET /openapi.json", h.docs.spec)

	// Debug views of this node: Raft log with commit marks, the whole table, leases
	mux.HandleFunc("GET /raft/log", h.raftLog)
	mux.HandleFunc("GET /kv", h.kv)
	mux.HandleFunc("GET /leases", h.leases)

	// Failure simulation and experiments
	mux.HandleFunc("POST /admin/pause", h.pause)
	mux.HandleFunc("POST /admin/resume", h.resume)
	mux.HandleFunc("GET /admin/experiments", h.experiments)
	mux.HandleFunc("POST /admin/experiments", h.setExperiments)
	mux.HandleFunc("POST /admin/block", h.block)
	mux.HandleFunc("POST /admin/unblock", h.unblock)
	mux.HandleFunc("POST /admin/delay", h.delay)

	return mux
}

func (h *handlers) requestVote(w http.ResponseWriter, r *http.Request) {
	args, ok := decode[models.RequestVoteArgs](w, r)
	if !ok {
		return
	}
	reply, err := h.node.RequestVote(args)
	writeRPC(w, reply, err)
}

func (h *handlers) appendEntries(w http.ResponseWriter, r *http.Request) {
	args, ok := decode[models.AppendEntriesArgs](w, r)
	if !ok {
		return
	}
	reply, err := h.node.AppendEntries(args)
	writeRPC(w, reply, err)
}

func (h *handlers) status(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.node.Status())
}

func (h *handlers) cluster(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.node.ClusterStatus())
}

func (h *handlers) pause(w http.ResponseWriter, _ *http.Request) {
	if !h.node.Pause() {
		writeError(w, http.StatusConflict, "node is already paused")
		return
	}
	writeJSON(w, http.StatusOK, h.node.Status())
}

func (h *handlers) resume(w http.ResponseWriter, _ *http.Request) {
	if !h.node.Resume() {
		writeError(w, http.StatusConflict, "node is not paused")
		return
	}
	writeJSON(w, http.StatusOK, h.node.Status())
}

func (h *handlers) raftLog(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.node.Log())
}

func (h *handlers) kv(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.ht.Snapshot())
}

func (h *handlers) leases(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.ht.Leases())
}

func (h *handlers) experiments(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.node.Experiments())
}

func (h *handlers) setExperiments(w http.ResponseWriter, r *http.Request) {
	patch, ok := decode[models.ExperimentsPatch](w, r)
	if !ok {
		return
	}
	exp, err := h.node.SetExperiments(patch)
	if err != nil {
		writeAdminError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, exp)
}

func (h *handlers) block(w http.ResponseWriter, r *http.Request)   { h.link(w, r, h.node.Block) }
func (h *handlers) unblock(w http.ResponseWriter, r *http.Request) { h.link(w, r, h.node.Unblock) }

// link handles /admin/block?peer=N and /admin/unblock?peer=N.
func (h *handlers) link(w http.ResponseWriter, r *http.Request, action func(int) error) {
	peer, err := strconv.Atoi(r.URL.Query().Get("peer"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "need ?peer=<node id>")
		return
	}
	if err := action(peer); err != nil {
		writeAdminError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, h.node.Experiments())
}

// delay handles /admin/delay?peer=N&ms=M (M=0 removes the delay).
func (h *handlers) delay(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	peer, err1 := strconv.Atoi(q.Get("peer"))
	ms, err2 := strconv.Atoi(q.Get("ms"))
	if err1 != nil || err2 != nil {
		writeError(w, http.StatusBadRequest, "need ?peer=<node id>&ms=<milliseconds>")
		return
	}
	if err := h.node.SetDelay(peer, time.Duration(ms)*time.Millisecond); err != nil {
		writeAdminError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, h.node.Experiments())
}
