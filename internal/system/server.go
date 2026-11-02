package system

import (
	"encoding/json"
	"net/http"

	"github.com/Bazhenator/raft/internal/msgs"
)

// Handler returns node's HTTP-routes: service Raft RPC, REST status && admin.
func (n *Node) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /raft/request-vote", func(w http.ResponseWriter, r *http.Request) {
		if n.IsPaused() {
			http.Error(w, "node is down", http.StatusServiceUnavailable)
			return
		}
		
		var args msgs.RequestVoteArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		writeJSON(w, http.StatusOK, n.RequestVote(args))
	})
	mux.HandleFunc("POST /raft/append-entries", func(w http.ResponseWriter, r *http.Request) {
		if n.IsPaused() {
			http.Error(w, "node is down", http.StatusServiceUnavailable)
			return
		}

		var args msgs.AppendEntriesArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		writeJSON(w, http.StatusOK, n.AppendEntries(args))
	})

	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, n.Status())
	})
	mux.HandleFunc("GET /cluster", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, n.ClusterStatus())
	})

	mux.HandleFunc("POST /admin/pause", func(w http.ResponseWriter, r *http.Request) {
		if !n.Pause() {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "node is already paused"})
			return
		}
		writeJSON(w, http.StatusOK, n.Status())
	})
	mux.HandleFunc("POST /admin/resume", func(w http.ResponseWriter, r *http.Request) {
		if !n.Resume() {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "node is not paused"})
			return
		}
		writeJSON(w, http.StatusOK, n.Status())
	})

	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
