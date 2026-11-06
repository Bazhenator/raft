package raft

import (
	"time"

	"github.com/Bazhenator/raft/internal/models"
)

// Leader side: heartbeats and CheckQuorum.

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

// sendHeartbeats returns false, if node isn't leader in this term anymore.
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

	lastIdx, lastTerm := n.store.LastLogInfo()
	args := models.AppendEntriesArgs{
		Term: term, LeaderID: n.cfg.ID,
		PrevLogIndex: lastIdx, PrevLogTerm: lastTerm,
		LeaderCommit: n.commitIndex,
	}

	n.mu.Unlock()

	if n.cfg.Verbose {
		n.logf("send heartbeat (term %d)", term)
	}

	for id, addr := range n.cfg.Peers {
		go n.sendHeartbeat(id, addr, args)
	}

	return true
}

func (n *Node) sendHeartbeat(id int, addr string, args models.AppendEntriesArgs) {
	reply, err := n.transport.AppendEntries(addr, args)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if reply.Term > n.store.CurrentTerm() {
		n.logf("node %d has bigger term %d -> LEADER transforms to FOLLOWER", id, reply.Term)
		n.becomeFollowerLocked(reply.Term)
		n.leaderID = noLeader
	}

	if n.state == Leader && n.store.CurrentTerm() == args.Term {
		n.lastAck[id] = time.Now()
	}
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
