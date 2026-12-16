// Package raft is the logic layer: node state machine, leader election,
// log replication and RPC handling (Ongaro & Ousterhout, §5).
// It knows nothing about HTTP: it talks to peers through Transport, keeps
// its Raft state (in memory) in Storage and applies committed commands to StateMachine.
package raft

import (
	"log"
	"math/rand"
	"sync"
	"time"

	"github.com/Bazhenator/raft/internal/config"
	"github.com/Bazhenator/raft/internal/models"
	"github.com/Bazhenator/raft/internal/storage"
)

const noLeader = -1

// Node is participant of Raft-cluster.
type Node struct {
	cfg       config.Config
	mu        sync.Mutex
	logger    *log.Logger
	transport Transport
	stop      chan struct{}
	stopOnce  sync.Once

	// "Persistent" state of the paper: currentTerm, votedFor, log.
	// Here it is kept in memory only (storage.Memory), nothing is written to disk.
	store Storage

	// Volatile, all nodes
	commitIndex int
	lastApplied int
	state       State
	leaderID    int
	sm          StateMachine

	// Volatile, leader only (reinitialized after election)
	nextIndex  map[int]int // next log index to send to each peer
	matchIndex map[int]int // highest log index known to be replicated on each peer

	// Service
	electionDeadline time.Time
	paused           bool
	startedAt        time.Time
	votes            int               // votes got in the current election (candidate only)
	noLeaderRounds   int               // elections started since the node last saw a leader
	lastAck          map[int]time.Time // leader only: last successful RPC reply from each peer
	waiters          map[int]waiter    // leader only: Submit calls waiting for their index
	readWaiters      []*readWaiter     // leader only: ReadIndex calls waiting for their read point
	ackedSentAt      map[int]time.Time // leader only: send time of the newest AppendEntries each peer answered
	exp              models.Experiments
	blocked          map[int]bool          // peers with cut link (experiments)
	delays           map[int]time.Duration // leader: entries to these peers go late (experiments)
	entriesInFlight  map[int]bool          // leader: an AppendEntries with entries to this peer is on its way
}

// NewNode creates a new instance of Node.
func NewNode(cfg config.Config, store Storage, sm StateMachine, transport Transport, logger *log.Logger) *Node {
	n := &Node{
		cfg:       cfg,
		logger:    logger,
		transport: transport,
		store:     store,
		sm:        sm,
		stop:      make(chan struct{}),
		leaderID:  noLeader,
		state:     Follower,
		startedAt: time.Now(),
		waiters:   map[int]waiter{},
		exp:       models.DefaultExperiments(),
		blocked:   map[int]bool{},
		delays:    map[int]time.Duration{},

		entriesInFlight: map[int]bool{},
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

// Stop stops the node's loops. Calling it again does nothing.
func (n *Node) Stop() { n.stopOnce.Do(func() { close(n.stop) }) }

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
	n.serveReadsLocked() // not a leader anymore: waiting reads fail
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

	// §5.3: nextIndex = leader's last index + 1, matchIndex = 0
	n.nextIndex = make(map[int]int, len(n.cfg.Peers))
	n.matchIndex = make(map[int]int, len(n.cfg.Peers))
	for id := range n.cfg.Peers {
		n.nextIndex[id] = n.store.LastIndex() + 1
		n.matchIndex[id] = 0
	}
	n.ackedSentAt = make(map[int]time.Time, len(n.cfg.Peers))
	n.entriesInFlight = make(map[int]bool, len(n.cfg.Peers))

	// §8: a no-op entry of the new term. When it is committed, all entries of previous
	// terms are committed too (§5.4.2 forbids committing them by counting replicas),
	// and the leader knows its commitIndex is up to date, so it can serve reads.
	// It goes out with the first tick of the replication loop, like any other entry.
	n.store.Append(models.LogEntry{Term: n.store.CurrentTerm(), Type: models.EntryNoOp})
	n.logf("appended no-op at index %d (term %d)", n.store.LastIndex(), n.store.CurrentTerm())

	go n.heartbeatLoop(n.store.CurrentTerm())
}
