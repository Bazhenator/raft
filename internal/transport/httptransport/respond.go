package httptransport

import (
	"encoding/json"
	"errors"
	"io"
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
	case errors.Is(err, raft.ErrNodeDown), errors.Is(err, raft.ErrLinkBlocked):
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	case err != nil:
		http.Error(w, err.Error(), http.StatusInternalServerError)
	default:
		writeJSON(w, http.StatusOK, reply)
	}
}

// writeAdminError maps admin errors: 400 for bad input, 409 for a repeated switch.
func writeAdminError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, raft.ErrBadRequest):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, raft.ErrConflict):
		writeError(w, http.StatusConflict, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}

// readBody reads a small plain-text body.
func readBody(r *http.Request) (string, error) {
	b, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
	return string(b), err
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
