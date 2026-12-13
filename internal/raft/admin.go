package raft

import (
	"fmt"
	"sort"
	"time"

	"github.com/Bazhenator/raft/internal/models"
)

// Failure simulation: a paused node doesn't answer RPCs and doesn't start elections.

// Pause fails node. Returns false if the node has been paused already.
func (n *Node) Pause() bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.paused {
		n.logf("repeated pause ignored: node is already paused")
		return false
	}

	n.paused = true
	n.state = Follower
	n.leaderID = noLeader
	n.failReadsLocked(ErrNodeDown)
	n.logf("!!! FAIL SIMULATION: node is paused (dsnt answer RPC)")
	return true
}

// Resume recovers node. Returns false if the node wasn't paused.
func (n *Node) Resume() bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	if !n.paused {
		n.logf("repeated resume ignored: node is not paused")
		return false
	}

	n.paused = false
	n.state = Follower
	n.resetElectionTimerLocked()
	n.logf("!!! node is recovered, works as FOLLOWER (term %d)", n.store.CurrentTerm())
	return true
}

func (n *Node) IsPaused() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.paused
}

// Experiments: switches that break parts of Raft on purpose.

// Experiments returns current switches.
func (n *Node) Experiments() models.Experiments {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.experimentsLocked()
}

func (n *Node) experimentsLocked() models.Experiments {
	e := n.exp
	e.Blocked = make([]int, 0, len(n.blocked))
	for id := range n.blocked {
		e.Blocked = append(e.Blocked, id)
	}
	sort.Ints(e.Blocked)
	e.DelayMs = make(map[int]int64, len(n.delays))
	for id, d := range n.delays {
		e.DelayMs[id] = d.Milliseconds()
	}
	return e
}

// SetDelay makes the leader deliver entries to peer late by d (0 removes the delay).
func (n *Node) SetDelay(peer int, d time.Duration) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if _, ok := n.cfg.Peers[peer]; !ok {
		return fmt.Errorf("%w: node %d is not a peer of node %d", ErrBadRequest, peer, n.cfg.ID)
	}
	if d < 0 {
		return fmt.Errorf("%w: delay must be >= 0", ErrBadRequest)
	}

	if d == 0 {
		delete(n.delays, peer)
		n.logf("!!! EXPERIMENT: no delay for entries to node %d", peer)
	} else {
		n.delays[peer] = d
		n.logf("!!! EXPERIMENT: entries to node %d will be delayed by %s (works while this node is the leader)", peer, d)
	}
	return nil
}

// SetExperiments changes only the fields given in p.
func (n *Node) SetExperiments(p models.ExperimentsPatch) (models.Experiments, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if p.Commit != nil {
		switch *p.Commit {
		case models.CommitMajority, models.CommitOff, models.CommitLocal:
		default:
			return n.experimentsLocked(), fmt.Errorf("%w: commit must be %q, %q or %q",
				ErrBadRequest, models.CommitMajority, models.CommitOff, models.CommitLocal)
		}
		n.exp.Commit = *p.Commit
		n.logf("!!! EXPERIMENT: commit=%s", n.exp.Commit)
		n.advanceCommitLocked() // e.g. back to majority: catch up on what is already replicated
	}
	if p.AcceptEntries != nil {
		n.exp.AcceptEntries = *p.AcceptEntries
		n.logf("!!! EXPERIMENT: accept_entries=%t", n.exp.AcceptEntries)
	}
	if p.Apply != nil {
		n.exp.Apply = *p.Apply
		n.logf("!!! EXPERIMENT: apply=%t", n.exp.Apply)
		n.applyCommittedLocked() // re-enabled: apply what was committed meanwhile
	}
	return n.experimentsLocked(), nil
}

// Block cuts the link between this node and peer in both directions.
func (n *Node) Block(peer int) error   { return n.setBlocked(peer, true) }
func (n *Node) Unblock(peer int) error { return n.setBlocked(peer, false) }

func (n *Node) setBlocked(peer int, block bool) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if _, ok := n.cfg.Peers[peer]; !ok {
		return fmt.Errorf("%w: node %d is not a peer of node %d", ErrBadRequest, peer, n.cfg.ID)
	}
	if n.blocked[peer] == block {
		return fmt.Errorf("%w: link %d<->%d is already %s", ErrConflict, n.cfg.ID, peer, map[bool]string{true: "blocked", false: "open"}[block])
	}

	if block {
		n.blocked[peer] = true
		n.logf("!!! EXPERIMENT: link with node %d is BLOCKED", peer)
	} else {
		delete(n.blocked, peer)
		n.logf("!!! EXPERIMENT: link with node %d is open again", peer)
	}
	return nil
}

// checkIncomingLocked rejects RPCs while paused or from a blocked peer.
func (n *Node) checkIncomingLocked(from int) error {
	if n.paused {
		return ErrNodeDown
	}
	if n.blocked[from] {
		return ErrLinkBlocked
	}
	return nil
}

// reachablePeersLocked is cfg.Peers without blocked ones.
func (n *Node) reachablePeersLocked() map[int]string {
	res := make(map[int]string, len(n.cfg.Peers))
	for id, addr := range n.cfg.Peers {
		if !n.blocked[id] {
			res[id] = addr
		}
	}
	return res
}
