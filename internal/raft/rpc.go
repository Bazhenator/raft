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

	if err := n.checkIncomingLocked(a.CandidateID); err != nil {
		return models.RequestVoteReply{}, err
	}

	if a.Term > n.store.CurrentTerm() {
		n.logf("saw newer term %d (from node %d) -> FOLLOWER", a.Term, a.CandidateID)
		wasFollower, deadline := n.state == Follower, n.electionDeadline
		n.becomeFollowerLocked(a.Term)
		n.leaderID = noLeader

		// Figure 2: a follower resets its timer only when it GRANTS a vote. Otherwise a candidate
		// with a stale log (which can't win) would keep postponing everyone else's election.
		if wasFollower {
			n.electionDeadline = deadline
		}
	}
	term, votedFor := n.store.CurrentTerm(), n.store.VotedFor()
	reply := models.RequestVoteReply{Term: term}

	// Give vote if: term has not become outdated, haven't voted for someone else yet,
	// and the candidate's log is no less relevant than ours (§5.4.1)
	lastIdx, lastTerm := n.store.LastLogInfo()
	upToDate := a.LastLogTerm > lastTerm || (a.LastLogTerm == lastTerm && a.LastLogIndex >= lastIdx)

	switch {
	case a.Term < term:
		n.logf("rejects node %d: its term %d < mine %d", a.CandidateID, a.Term, term)
	case votedFor != storage.NoVote && votedFor != a.CandidateID:
		n.logf("rejects node %d: already voted for %d in term %d", a.CandidateID, votedFor, term)
	case !upToDate:
		n.logf("rejects node %d: its log (last index %d, term %d) is behind mine (last index %d, term %d)",
			a.CandidateID, a.LastLogIndex, a.LastLogTerm, lastIdx, lastTerm)
	default:
		n.store.SetVotedFor(a.CandidateID)
		n.resetElectionTimerLocked()
		reply.VoteGranted = true
		n.logf("gave vote to node %d in term %d", a.CandidateID, a.Term)
	}
	return reply, nil
}

// AppendEntries handles AppendEntries RPC (heartbeat when Entries is empty).
// Returns ErrNodeDown while paused.
func (n *Node) AppendEntries(a models.AppendEntriesArgs) (models.AppendEntriesReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if err := n.checkIncomingLocked(a.LeaderID); err != nil {
		return models.AppendEntriesReply{}, err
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
	lastIdx := n.store.LastIndex()
	if a.PrevLogIndex > lastIdx {
		reply.ConflictIndex = lastIdx + 1 // we are behind: start from our end
		return reply, nil
	}
	if t, _ := n.store.TermAt(a.PrevLogIndex); t != a.PrevLogTerm {
		reply.ConflictIndex = a.PrevLogIndex // step back by one
		return reply, nil
	}

	// Experiment: heartbeat is accepted, new entries are not
	if len(a.Entries) > 0 && !n.exp.AcceptEntries {
		n.logf("refused %d entries from leader %d (experiment: accept_entries=false)", len(a.Entries), a.LeaderID)
		reply.ConflictIndex = a.PrevLogIndex + 1 // leader keeps the same nextIndex
		return reply, nil
	}

	// Delete conflicting entries and append the new ones
	var (
		idx = a.PrevLogIndex + 1
		i   = 0
	)

	for ; i < len(a.Entries) && idx+i <= n.store.LastIndex(); i++ {
		if t, _ := n.store.TermAt(idx + i); t != a.Entries[i].Term {
			n.truncateLocked(idx+i, t, a.Entries[i].Term)
			break
		}
	}
	if newEntries := a.Entries[i:]; len(newEntries) > 0 {
		first := n.store.LastIndex() + 1
		n.store.Append(newEntries...)
		n.logf("appended entries %d..%d from leader %d", first, n.store.LastIndex(), a.LeaderID)
	}

	if a.LeaderCommit > n.commitIndex {
		if c := min(a.LeaderCommit, a.PrevLogIndex+len(a.Entries)); c > n.commitIndex {
			n.logf("commitIndex %d -> %d (from leader)", n.commitIndex, c)
			n.commitIndex = c
			n.applyCommittedLocked()
		}
	}

	reply.Success = true
	return reply, nil
}

// truncateLocked deletes entries from..last because the leader has a different entry at from.
func (n *Node) truncateLocked(from, myTerm, leaderTerm int) {
	last := n.store.LastIndex()
	if from <= n.commitIndex {
		// Never happens in correct Raft. Possible with commit=local experiment.
		n.logf("!!! SAFETY VIOLATION: overwriting COMMITTED entry %d (commitIndex %d): my term %d, leader's %d",
			from, n.commitIndex, myTerm, leaderTerm)
	} else {
		n.logf("log conflict at index %d (my term %d, leader's term %d) -> delete uncommitted entries %d..%d",
			from, myTerm, leaderTerm, from, last)
	}
	n.failWaitersFromLocked(from)
	n.store.TruncateFrom(from)
}
