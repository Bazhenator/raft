package raft

import (
	"fmt"
	"slices"
	"time"
)

// Linearizable reads without writing to the log: ReadIndex (Raft dissertation §6.4, paper §8).
//
// A leader can't just answer from its state machine: it may already be deposed
// and not know it yet, and then it would return stale data. So a read waits until:
//  1. the leader has committed an entry of its own term (the no-op appended on election),
//     so its commitIndex covers every write acknowledged before; readIndex := commitIndex;
//  2. a majority answered AppendEntries sent AFTER the read started, so this node was
//     still the leader at that moment;
//  3. lastApplied >= readIndex, so the state machine contains all those writes.
//
// Like Submit, ReadIndex never wakes the replication loop: confirmation comes with the
// heartbeats of the next tick.

// readWaiter is a ReadIndex call waiting for its read point.
type readWaiter struct {
	since time.Time  // leadership must be confirmed by AppendEntries sent after this moment
	index int        // read point; 0 until the leader has committed an entry of its term
	ch    chan error // buffered(1); nil = the state machine may be read now
}

// ReadIndex waits until the state machine reflects every write completed before the call.
// After it returns nil the caller can read the state machine directly.
// Errors: ErrNodeDown, *NotLeaderError, ErrTimeout.
func (n *Node) ReadIndex() error {
	n.mu.Lock()
	if err := n.checkLeaderLocked(); err != nil {
		n.mu.Unlock()
		return err
	}
	w := &readWaiter{since: time.Now(), ch: make(chan error, 1)}
	n.readWaiters = append(n.readWaiters, w)
	n.serveReadsLocked() // a one-node cluster may answer right away
	timeout := n.clientTimeoutLocked()
	n.mu.Unlock()

	select {
	case err := <-w.ch:
		return err
	case <-time.After(timeout):
		n.mu.Lock()
		n.readWaiters = slices.DeleteFunc(n.readWaiters, func(x *readWaiter) bool { return x == w })
		n.mu.Unlock()
		return fmt.Errorf("%w: leadership not confirmed by a majority within %s", ErrTimeout, timeout)
	}
}

// serveReadsLocked answers the reads whose conditions are met. Called when something they
// depend on changes: a peer answered (replicateTo), entries were applied, the loop ticked,
// the node stepped down.
func (n *Node) serveReadsLocked() {
	if len(n.readWaiters) == 0 {
		return
	}
	if err := n.checkLeaderLocked(); err != nil {
		n.failReadsLocked(err)
		return
	}

	ownTermCommitted := false
	if t, _ := n.store.TermAt(n.commitIndex); t == n.store.CurrentTerm() {
		ownTermCommitted = true
	}

	kept := n.readWaiters[:0]
	for _, w := range n.readWaiters {
		if w.index == 0 && ownTermCommitted {
			w.index = n.commitIndex
		}
		if w.index > 0 && n.lastApplied >= w.index && n.confirmedSinceLocked(w.since) {
			w.ch <- nil
			continue
		}
		kept = append(kept, w)
	}
	n.readWaiters = kept
}

// confirmedSinceLocked reports whether a majority (with the leader itself)
// answered AppendEntries sent at or after t.
func (n *Node) confirmedSinceLocked(t time.Time) bool {
	cnt := 1
	for _, sent := range n.ackedSentAt {
		if !sent.Before(t) {
			cnt++
		}
	}
	return cnt*2 > n.clusterSize()
}

// failReadsLocked answers every waiting read with err.
func (n *Node) failReadsLocked(err error) {
	for _, w := range n.readWaiters {
		w.ch <- err
	}
	n.readWaiters = nil
}
