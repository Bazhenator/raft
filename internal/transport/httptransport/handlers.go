package httptransport

import (
	"net/http"

	"github.com/Bazhenator/raft/internal/models"
)

// handlers translate HTTP <-> calls to the logic layer. No Raft logic lives here.
type handlers struct {
	node Node
}

func (h *handlers) routes() http.Handler {
	mux := http.NewServeMux()

	// Internal Raft RPC
	mux.HandleFunc("POST "+pathRequestVote, h.requestVote)
	mux.HandleFunc("POST "+pathAppendEntries, h.appendEntries)

	// REST status
	mux.HandleFunc("GET "+pathStatus, h.status)
	mux.HandleFunc("GET /cluster", h.cluster)

	// Failure simulation
	mux.HandleFunc("POST /admin/pause", h.pause)
	mux.HandleFunc("POST /admin/resume", h.resume)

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
