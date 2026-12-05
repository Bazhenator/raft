package httptransport

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Bazhenator/raft/internal/models"
	"github.com/Bazhenator/raft/internal/raft"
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

	// Client API and replicated data
	mux.HandleFunc("POST /command", h.command)
	mux.HandleFunc("GET /log", h.log)
	mux.HandleFunc("GET /kv", h.kv)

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

// command accepts a client command: JSON {"command": "SET x 1"} or a plain-text body.
func (h *handlers) command(w http.ResponseWriter, r *http.Request) {
	cmd, ok := readCommand(w, r)
	if !ok {
		return
	}

	resp, err := h.node.Submit(cmd)

	var notLeader *raft.NotLeaderError
	switch {
	case errors.As(err, &notLeader):
		body := models.NotLeaderResponse{Error: notLeader.Error(), LeaderAddr: notLeader.LeaderAddr}
		if notLeader.Known() {
			id := notLeader.LeaderID
			body.LeaderID = &id
		}
		writeJSON(w, http.StatusConflict, body)
	case errors.Is(err, raft.ErrNodeDown):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	case err != nil:
		writeError(w, http.StatusInternalServerError, err.Error())
	case !resp.Committed || resp.Error != "":
		writeJSON(w, http.StatusAccepted, resp) // in the log, but not (yet) committed/applied
	default:
		writeJSON(w, http.StatusOK, resp)
	}
}

func (h *handlers) log(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.node.Log())
}

func (h *handlers) kv(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.node.StateMachine())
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

// readCommand takes the command from JSON {"command": ...} or from a plain-text body.
func readCommand(w http.ResponseWriter, r *http.Request) (string, bool) {
	var cmd string
	if strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		req, ok := decode[models.CommandRequest](w, r)
		if !ok {
			return "", false
		}
		cmd = req.Command
	} else {
		body, err := readBody(r)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return "", false
		}
		cmd = body
	}

	cmd = strings.TrimSpace(cmd)
	if cmd == "" {
		writeError(w, http.StatusBadRequest, `empty command: send {"command": "SET x 1"}`)
		return "", false
	}
	return cmd, true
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
