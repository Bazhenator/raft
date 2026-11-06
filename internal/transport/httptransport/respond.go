package httptransport

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/Bazhenator/raft/internal/raft"
)

// decode reads a JSON body into T. On error it answers 400 and returns ok=false.
func decode[T any](w http.ResponseWriter, r *http.Request) (v T, ok bool) {
	if err := json.NewDecoder(r.Body).Decode(&v); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return v, false
	}
	return v, true
}

// writeRPC answers an RPC: 503 if the node is paused, 200 with the reply otherwise.
func writeRPC(w http.ResponseWriter, reply any, err error) {
	switch {
	case errors.Is(err, raft.ErrNodeDown):
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	case err != nil:
		http.Error(w, err.Error(), http.StatusInternalServerError)
	default:
		writeJSON(w, http.StatusOK, reply)
	}
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
