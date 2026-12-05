package raft

import (
	"time"

	"github.com/Bazhenator/raft/internal/models"
)

// Leader's election (§5.2).

func (n *Node) electionLoop() {
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()

	for {
		select {
		case <-n.stop:
			return
		case <-t.C:
			n.tryStartElection()
		}
	}
}

func (n *Node) tryStartElection() {
	n.mu.Lock()
	if n.paused || n.state == Leader || time.Now().Before(n.electionDeadline) {
		n.mu.Unlock()
		return
	}
	total := n.clusterSize()

	if n.noLeaderRounds > 0 {
		n.logf("no leader after %d election round(s): quorum (%d of %d nodes) is probably unavailable, "+
			"leader election is temporarily impossible, retrying", n.noLeaderRounds, total/2+1, total)
	}
	n.noLeaderRounds++

	// Election timeout is out: Follower/Candidate -> Candidate, starting new election
	n.state = Candidate
	term := n.store.CurrentTerm() + 1
	n.store.SetCurrentTerm(term)
	n.store.SetVotedFor(n.cfg.ID)
	n.leaderID = noLeader
	n.resetElectionTimerLocked()

	lastIdx, lastTerm := n.store.LastLogInfo()
	n.votes = 1
	n.logf("election timeout -> CANDIDATE, term %d, asking for votes (need %d from %d)", term, total/2+1, total)

	// Cluster of one node: own vote is already the majority
	if n.votes*2 > total {
		n.becomeLeaderLocked()
		n.mu.Unlock()
		return
	}
	peers := n.reachablePeersLocked()
	n.mu.Unlock()

	args := models.RequestVoteArgs{
		Term:         term,
		CandidateID:  n.cfg.ID,
		LastLogIndex: lastIdx,
		LastLogTerm:  lastTerm,
	}

	for id, addr := range peers {
		go n.requestVote(id, addr, args, total)
	}
}

// requestVote asks one peer for a vote and counts the answer.
func (n *Node) requestVote(id int, addr string, args models.RequestVoteArgs, total int) {
	reply, err := n.transport.RequestVote(addr, args)
	if err != nil {
		if n.cfg.Verbose {
			n.logf("node %d id unavailable for RequestVote: %v", id, err)
		}
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	term := args.Term
	if n.paused || n.state != Candidate || n.store.CurrentTerm() != term {
		return
	}

	if reply.Term > term {
		n.logf("node %d answered with newer term %d -> FOLLOWER", id, reply.Term)
		n.becomeFollowerLocked(reply.Term)
		return
	}

	if reply.VoteGranted {
		n.votes++
		n.logf("got voice from node %d (%d/%d)", id, n.votes, total)
		if n.votes*2 > total {
			n.becomeLeaderLocked()
		}
	}
}
