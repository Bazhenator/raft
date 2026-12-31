package httptransport

import (
	"context"
	"encoding/json"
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

	Log() models.LogView

	Pause() bool
	Resume() bool
	Experiments() models.Experiments
	SetExperiments(models.ExperimentsPatch) (models.Experiments, error)
	Block(peer int) error
	Unblock(peer int) error
	SetDelay(peer int, d time.Duration) error
}

// Hashtable is the client API of the node (implemented by *service.Hashtable).
type Hashtable interface {
	Put(models.KeyValue) (models.WriteResult, error)
	Get(key string) (models.KeyValue, error)
	CAS(models.CASInput) (models.WriteResult, error)
	Lock(models.LockInput) (models.WriteResult, error)
	Release(models.ReleaseInput) (models.WriteResult, error)
	Log() []models.KeyValue
	Snapshot() map[string]json.RawMessage
	Leases() []models.LeaseInfo
}

// ServerConfig says where a node's HTTP server listens and what the cluster looks like.
type ServerConfig struct {
	ID int
	// Listen is the address to bind, e.g. "127.0.0.1:8001" or "0.0.0.0:8001"
	// (the second one opens the node to the local network for a demo).
	Listen string
	// Nodes is the whole cluster: id -> host:port. Swagger UI offers each node as a server.
	Nodes map[int]string
	// Advertise is the address clients reach each node by, if it is not the one in Nodes
	// (the nodes are behind a proxy): id -> host:port. It goes to Location of a 307 as is.
	Advertise map[int]string
}

// Server is the HTTP server of one node.
type Server struct {
	addr   string
	srv    *http.Server
	logger *log.Logger
}

// NewServer creates a server for node and its client API. Call Start to begin serving.
func NewServer(cfg ServerConfig, node Node, ht Hashtable, logger *log.Logger) *Server {
	h := &handlers{
		node: node,
		ht:   ht,
		docs: newAPIDocs(cfg.ID, cfg.Nodes),

		advertise: cfg.Advertise,
	}
	return &Server{
		addr:   cfg.Listen,
		srv:    &http.Server{Handler: withCORS(h.routes())},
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
