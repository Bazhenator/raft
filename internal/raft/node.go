// Package raft is the logic layer: node state machine, leader election,
// heartbeats and RPC handling.
// It knows nothing about HTTP: it talks to peers through Transport and keeps
// its persistent state in Storage.
package raft

import (
	"errors"
	"log"
	"math/rand"
	"sync"
	"time"

	"github.com/Bazhenator/raft/internal/config"
	"github.com/Bazhenator/raft/internal/storage"
)

// ErrNodeDown is returned by RPC handlers while the node is paused (failure simulation).
var ErrNodeDown = errors.New("node is down")

const noLeader = -1

// Node is participant of Raft-cluster.
type Node struct {
	cfg       config.Config
	mu        sync.Mutex
	logger    *log.Logger
	transport Transport
	stop      chan struct{}

	// Persistent: currentTerm, votedFor, log
	store Storage

	// Volatile
	commitIndex int
	state       State
	leaderID    int

	// Service
	electionDeadline time.Time
	paused           bool
	startedAt        time.Time
	votes            int               // votes got in the current election (candidate only)
	noLeaderRounds   int               // elections started since the node last saw a leader
	lastAck          map[int]time.Time // leader only: last successful RPC reply from each peer
}

// NewNode creates a new instance of Node.
func NewNode(cfg config.Config, store Storage, transport Transport, logger *log.Logger) *Node {
	n := &Node{
		cfg:       cfg,
		logger:    logger,
		transport: transport,
		store:     store,
		stop:      make(chan struct{}),
		leaderID:  noLeader,
		state:     Follower,
		startedAt: time.Now(),
	}

	n.mu.Lock()
	n.resetElectionTimerLocked()
	n.mu.Unlock()

	return n
}

func (n *Node) logf(format string, args ...any) {
	n.logger.Printf(format, args...)
}

func (n *Node) Start() {
	n.logf("starting as UNDEFINED (term 0), address %s, peers: %d", n.cfg.Addr, len(n.cfg.Peers))
	go n.electionLoop()
}

func (n *Node) Stop() { close(n.stop) }

// clusterSize is N: peers + this node.
func (n *Node) clusterSize() int { return len(n.cfg.Peers) + 1 }

func (n *Node) resetElectionTimerLocked() {
	span := n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin
	delta := n.cfg.ElectionTimeoutMin
	if span > 0 {
		delta += time.Duration(rand.Int63n(int64(span)))
	}

	n.electionDeadline = time.Now().Add(delta)
}

// becomeFollowerLocked updates term if it's newer and resets vote.
func (n *Node) becomeFollowerLocked(term int) {
	if term > n.store.CurrentTerm() {
		n.store.SetCurrentTerm(term)
		n.store.SetVotedFor(storage.NoVote)
	}

	n.state = Follower
	n.resetElectionTimerLocked()
}

func (n *Node) becomeLeaderLocked() {
	n.state = Leader
	n.leaderID = n.cfg.ID
	n.noLeaderRounds = 0
	n.logf("got the majority of votes -> LEADER in term %d", n.store.CurrentTerm())

	// grace period: every peer counts as reachable right after the election
	n.lastAck = make(map[int]time.Time, len(n.cfg.Peers))
	now := time.Now()
	for id := range n.cfg.Peers {
		n.lastAck[id] = now
	}

	go n.heartbeatLoop(n.store.CurrentTerm())
}
