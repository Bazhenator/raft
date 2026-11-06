package raft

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
