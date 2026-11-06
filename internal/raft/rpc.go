package raft

import (
	"github.com/Bazhenator/raft/internal/models"
	"github.com/Bazhenator/raft/internal/storage"
)

// Receiver side of Raft RPCs (Figure 2 of the paper).

// RequestVote handles RequestVote RPC. Returns ErrNodeDown while paused.
func (n *Node) RequestVote(a models.RequestVoteArgs) (models.RequestVoteReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.paused {
		return models.RequestVoteReply{}, ErrNodeDown
	}

	if a.Term > n.store.CurrentTerm() {
		n.logf("saw newer term %d (from node %d) -> FOLLOWER", a.Term, a.CandidateID)
		n.becomeFollowerLocked(a.Term)
		n.leaderID = noLeader
	}
	term, votedFor := n.store.CurrentTerm(), n.store.VotedFor()
	reply := models.RequestVoteReply{Term: term}

	// Give vote if: term has not become outdated, haven't voted for someone else yet,
	// and the candidate's log is no less relevant than ours (§5.4.1)
	lastIdx, lastTerm := n.store.LastLogInfo()
	upToDate := a.LastLogTerm > lastTerm || (a.LastLogTerm == lastTerm && a.LastLogIndex >= lastIdx)

	if a.Term == term && (votedFor == storage.NoVote || votedFor == a.CandidateID) && upToDate {
		n.store.SetVotedFor(a.CandidateID)
		n.resetElectionTimerLocked()
		reply.VoteGranted = true
		n.logf("gave vote to node %d in term %d", a.CandidateID, a.Term)
	} else {
		n.logf("rejects node %d (it's term %d, mine term %d, voted for %d)",
			a.CandidateID, a.Term, term, votedFor)
	}
	return reply, nil
}

// AppendEntries handles AppendEntries RPC (heartbeat when Entries is empty).
// Returns ErrNodeDown while paused.
func (n *Node) AppendEntries(a models.AppendEntriesArgs) (models.AppendEntriesReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.paused {
		return models.AppendEntriesReply{}, ErrNodeDown
	}

	if a.Term > n.store.CurrentTerm() {
		n.logf("saw newer term %d from leader %d -> FOLLOWER", a.Term, a.LeaderID)
		n.becomeFollowerLocked(a.Term)
	}

	reply := models.AppendEntriesReply{Term: n.store.CurrentTerm()}

	if a.Term < n.store.CurrentTerm() { // outdated leader
		return reply, nil
	}

	// MSG from current leader: set it && drop election timer
	if n.leaderID != a.LeaderID || n.state != Follower {
		n.logf("set node %d as leader of term %d", a.LeaderID, a.Term)
	}

	n.leaderID = a.LeaderID
	n.noLeaderRounds = 0
	n.becomeFollowerLocked(a.Term)

	if n.cfg.Verbose {
		n.logf("got heartbeat from leader %d (term %d)", a.LeaderID, a.Term)
	}

	// Consistency check: our log must contain an entry at PrevLogIndex with PrevLogTerm
	if t, ok := n.store.TermAt(a.PrevLogIndex); !ok || t != a.PrevLogTerm {
		return reply, nil
	}

	// Delete conflicting entries and append the new ones
	var (
		idx = a.PrevLogIndex + 1
		i   = 0
	)

	for ; i < len(a.Entries) && idx+i <= n.store.LastIndex(); i++ {
		if t, _ := n.store.TermAt(idx + i); t != a.Entries[i].Term {
			n.store.TruncateFrom(idx + i)
			break
		}
	}
	n.store.Append(a.Entries[i:]...)

	if a.LeaderCommit > n.commitIndex {
		n.commitIndex = min(a.LeaderCommit, a.PrevLogIndex+len(a.Entries))
	}

	reply.Success = true
	return reply, nil
}
