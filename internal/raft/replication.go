package raft

import (
	"time"

	"github.com/Bazhenator/raft/internal/models"
)

// Log replication, leader side (§5.3, §5.4.2).

type appendRequest struct {
	id     int
	addr   string
	args   models.AppendEntriesArgs
	delay  time.Duration // experiment: wait this long before sending
	sentAt time.Time     // when the tick built it; a reply confirms leadership as of this moment
	// carriesEntries: this request holds the entries for the peer; while it is on its way,
	// the next ticks send only empty heartbeats to that peer (see appendRequestsLocked).
	carriesEntries bool
}

// appendRequestsLocked builds what to send to one peer on this tick.
//
// At most one request with entries per peer is on its way at a time. A large value can
// take seconds to transfer; meanwhile the next ticks send that peer only an empty
// heartbeat, so it keeps hearing the leader (no election) and the leader keeps hearing it
// (CheckQuorum), and the same megabytes are not sent again every tick.
// With a delay experiment on the peer, entries go in a separate late request.
func (n *Node) appendRequestsLocked(id int, addr string, now time.Time) []appendRequest {
	args := n.appendArgsLocked(id)
	hb := args
	hb.Entries = nil
	heartbeat := appendRequest{id: id, addr: addr, args: hb, sentAt: now}

	if len(args.Entries) == 0 || n.entriesInFlight[id] {
		return []appendRequest{heartbeat}
	}

	n.entriesInFlight[id] = true
	withEntries := appendRequest{id: id, addr: addr, args: args, sentAt: now, carriesEntries: true}
	if d := n.delays[id]; d > 0 {
		withEntries.delay = d
		return []appendRequest{heartbeat, withEntries}
	}
	return []appendRequest{withEntries}
}

// appendArgsLocked builds AppendEntries for one peer: everything from nextIndex[id].
func (n *Node) appendArgsLocked(id int) models.AppendEntriesArgs {
	next := n.nextIndex[id]
	prevIdx := next - 1
	prevTerm, _ := n.store.TermAt(prevIdx)

	return models.AppendEntriesArgs{
		Term:         n.store.CurrentTerm(),
		LeaderID:     n.cfg.ID,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      n.store.EntriesFrom(next),
		LeaderCommit: n.commitIndex,
	}
}

// replicateTo sends one AppendEntries and updates nextIndex/matchIndex by the reply.
func (n *Node) replicateTo(r appendRequest) {
	if r.carriesEntries {
		defer func() {
			n.mu.Lock()
			n.entriesInFlight[r.id] = false
			n.mu.Unlock()
		}()
	}
	if r.delay > 0 {
		n.logf("experiment: entries %d..%d to node %d are delayed by %s",
			r.args.PrevLogIndex+1, r.args.PrevLogIndex+len(r.args.Entries), r.id, r.delay)
		select {
		case <-time.After(r.delay):
		case <-n.stop:
			return
		}
	}

	reply, err := n.transport.AppendEntries(r.addr, r.args)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if reply.Term > n.store.CurrentTerm() {
		n.logf("node %d has bigger term %d -> LEADER transforms to FOLLOWER", r.id, reply.Term)
		n.becomeFollowerLocked(reply.Term)
		n.leaderID = noLeader
		return
	}

	if n.state != Leader || n.store.CurrentTerm() != r.args.Term {
		return
	}
	// Any answer in our term (success or not) means the peer still follows us.
	n.lastAck[r.id] = time.Now()
	if r.sentAt.After(n.ackedSentAt[r.id]) {
		n.ackedSentAt[r.id] = r.sentAt
	}
	defer n.serveReadsLocked()

	if reply.Success {
		match := r.args.PrevLogIndex + len(r.args.Entries)
		if match > n.matchIndex[r.id] {
			n.matchIndex[r.id] = match
			if len(r.args.Entries) > 0 {
				n.logf("node %d replicated up to index %d", r.id, match)
			}
		}
		n.nextIndex[r.id] = max(n.nextIndex[r.id], match+1)
		n.advanceCommitLocked()
		return
	}

	// Rejected. React only if the reply is for the current nextIndex (replies may come out of order).
	if r.args.PrevLogIndex+1 != n.nextIndex[r.id] || reply.ConflictIndex <= 0 {
		return
	}
	// A live follower never rejects at or below its matchIndex: those entries are in its log.
	// Ours is in memory only, so such a reject means the follower restarted and lost its
	// log. Forget what it had, otherwise nextIndex would stay above its empty log forever
	// and it would never get the entries again.
	if reply.ConflictIndex <= n.matchIndex[r.id] {
		n.logf("node %d lost its log (restarted?): has entries only before %d, matchIndex %d -> %d",
			r.id, reply.ConflictIndex, n.matchIndex[r.id], reply.ConflictIndex-1)
		n.matchIndex[r.id] = reply.ConflictIndex - 1
	}
	next := max(reply.ConflictIndex, n.matchIndex[r.id]+1, 1)
	if next < n.nextIndex[r.id] {
		n.logf("node %d: log mismatch at index %d -> nextIndex %d", r.id, r.args.PrevLogIndex, next)
	}
	n.nextIndex[r.id] = next
}

// advanceCommitLocked moves the leader's commitIndex according to the commit mode.
func (n *Node) advanceCommitLocked() {
	if n.state != Leader {
		return
	}

	old := n.commitIndex
	switch n.exp.Commit {
	case models.CommitOff:
		return

	case models.CommitLocal: // UNSAFE: no replication needed
		n.commitIndex = max(n.commitIndex, n.store.LastIndex())

	default: // §5.3 + §5.4.2: majority has it AND it is from the current term
		total := n.clusterSize()
		for idx := n.store.LastIndex(); idx > n.commitIndex; idx-- {
			if t, _ := n.store.TermAt(idx); t != n.store.CurrentTerm() {
				break // older entries are committed only indirectly, via an entry of the current term
			}
			cnt := 1 // the leader itself
			for _, m := range n.matchIndex {
				if m >= idx {
					cnt++
				}
			}
			if cnt*2 > total {
				n.commitIndex = idx
				break
			}
		}
	}

	if n.commitIndex > old {
		n.logf("commitIndex %d -> %d", old, n.commitIndex)
		n.applyCommittedLocked()
	}
}
