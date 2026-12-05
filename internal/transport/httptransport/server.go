package httptransport

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/Bazhenator/raft/internal/models"
)

// Node is what the transport needs from the logic layer (implemented by *raft.Node).
type Node interface {
	RequestVote(models.RequestVoteArgs) (models.RequestVoteReply, error)
	AppendEntries(models.AppendEntriesArgs) (models.AppendEntriesReply, error)

	Status() models.Status
	ClusterStatus() models.ClusterStatus

	Submit(command string) (models.CommandResponse, error)
	Log() models.LogView
	StateMachine() map[string]string

	Pause() bool
	Resume() bool
	Experiments() models.Experiments
	SetExperiments(models.ExperimentsPatch) (models.Experiments, error)
	Block(peer int) error
	Unblock(peer int) error
	SetDelay(peer int, d time.Duration) error
}

// Server is the HTTP server of one node.
type Server struct {
	addr   string
	srv    *http.Server
	logger *log.Logger
}

// NewServer creates a server for node on addr. Call Start to begin serving.
func NewServer(addr string, node Node, logger *log.Logger) *Server {
	h := &handlers{node: node}
	return &Server{
		addr:   addr,
		srv:    &http.Server{Handler: h.routes()},
		logger: logger,
	}
}

// Start binds the port synchronously (so "address in use" is reported right away)
// and serves in the background.
func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}

	go func() {
		if err := s.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.logger.Printf("HTTP server: %v", err)
		}
	}()
	return nil
}

// Shutdown stops the server gracefully.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.srv.Shutdown(ctx)
}
