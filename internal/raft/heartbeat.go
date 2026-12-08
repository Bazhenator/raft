package raft

import (
	"time"
)

// Leader side: replication loop (heartbeats are AppendEntries too) and CheckQuorum.
//
// The loop is driven ONLY by its ticker. The client API (Submit) never wakes it:
// a new command just lies in the leader's log until the next tick sends it
// (lazy replication). One tick = one AppendEntries per peer with everything that
// peer is missing, so commands that arrived between ticks go out in one batch.

func (n *Node) heartbeatLoop(term int) {
	t := time.NewTicker(n.cfg.HeartbeatInterval)
	defer t.Stop()

	for {
		if !n.sendHeartbeats(term) {
			return
		}
		select {
		case <-n.stop:
			return
		case <-t.C:
		}
	}
}

// sendHeartbeats sends AppendEntries to every peer: empty for up-to-date peers,
// with missing entries for lagging ones. Returns false, if node isn't leader in this term anymore.
func (n *Node) sendHeartbeats(term int) bool {
	n.mu.Lock()
	if n.paused || n.state != Leader || n.store.CurrentTerm() != term {
		n.mu.Unlock()
		return false
	}

	// CheckQuorum: leader steps down if it hasn't heard from a majority of the cluster
	// during the min election timeout
	total := n.clusterSize()
	if reachable := n.reachableLocked(); reachable*2 <= total {
		n.logf("LEADER lost contact with the majority (reachable %d of %d, need %d) -> FOLLOWER; "+
			"leader election is unavailable until quorum is restored", reachable, total, total/2+1)
		n.becomeFollowerLocked(term)
		n.leaderID = noLeader
		n.mu.Unlock()
		return false
	}

	// Commit step of the tick. Usually commitIndex moves when followers' replies come
	// (replicateTo); here it covers the cases with nobody to reply: a cluster of one
	// node and the commit=local experiment.
	n.advanceCommitLocked()
	n.serveReadsLocked() // same: a one-node cluster confirms reads by itself

	now := time.Now()
	reqs := make([]appendRequest, 0, len(n.cfg.Peers))
	for id, addr := range n.reachablePeersLocked() {
		reqs = append(reqs, n.appendRequestsLocked(id, addr, now)...)
	}

	n.mu.Unlock()

	if n.cfg.Verbose {
		n.logf("send heartbeat (term %d)", term)
	}

	for _, r := range reqs {
		go n.replicateTo(r)
	}

	return true
}

// reachableLocked counts nodes (including the leader itself) which answered
// during the min election timeout.
func (n *Node) reachableLocked() int {
	cnt := 1
	for _, t := range n.lastAck {
		if time.Since(t) < n.cfg.ElectionTimeoutMin {
			cnt++
		}
	}
	return cnt
}
