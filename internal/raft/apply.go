package raft

import (
	"fmt"
	"time"

	"github.com/Bazhenator/raft/internal/models"
)

// Command way
// Submit → запись в логе и квитанция → (тик) sendHeartbeats →
// AppendEntries → ответ Success в replicateTo →
// advanceCommitLocked (запись есть у большинства, commitIndex растёт) →
// applyCommittedLocked → результат в w.ch → Submit возвращает ответ.

// Client commands and applying committed entries to the state machine.

// clientTimeout is how long Submit/ReadIndex wait, on top of two heartbeat intervals:
// replication is lazy, so the leader acts only on the next tick of its loop (see heartbeat.go).
const clientTimeout = 2 * time.Second

// minCommandBytesPerSecond is the slowest replication for which a large command is still
// waited for: over Wi-Fi and a proxy a value of several megabytes needs more than clientTimeout.
const minCommandBytesPerSecond = 1 << 20

// submitTimeoutLocked is clientTimeoutLocked plus time to replicate size bytes of a command.
func (n *Node) submitTimeoutLocked(size int) time.Duration {
	return n.clientTimeoutLocked() + time.Duration(size)*time.Second/minCommandBytesPerSecond
}

func (n *Node) clientTimeoutLocked() time.Duration {
	return clientTimeout + 2*n.cfg.HeartbeatInterval
}

// waiter is a Submit call waiting for entry index of term.
// applyCommittedLocked answers it through ch when the entry is applied.
type waiter struct {
	term int
	ch   chan applied // buffered(1): sending never blocks
}

// applied is the answer to a waiter: the state machine's result, or why there is none.
type applied struct {
	result any
	err    error
}

// Submit appends a client command to the leader's log and waits until it is applied.
// command is opaque for Raft: it is given to StateMachine.Apply as is.
//
// Lazy replication: Submit does NOT send AppendEntries, does NOT wake the replication
// loop and does NOT move commitIndex. It only appends the entry and registers a waiter.
// The leader's replication loop (heartbeat.go) picks the entry up on its next tick,
// replicates it, commits it once a majority has it (§5.3, §5.4.2) and applies it;
// applyCommittedLocked then answers the waiter.
//
// Returns the index of the entry and what StateMachine.Apply returned for it.
// Errors: ErrNodeDown, *NotLeaderError, ErrOverwritten (another leader replaced
// the entry), ErrTimeout (the outcome is unknown: the entry may still be applied).
func (n *Node) Submit(command []byte) (int, any, error) {
	n.mu.Lock()
	if err := n.checkLeaderLocked(); err != nil {
		n.mu.Unlock()
		return 0, nil, err
	}

	term := n.store.CurrentTerm()
	n.store.Append(models.LogEntry{Term: term, Type: models.EntryCommand, Command: command})
	idx := n.store.LastIndex()
	w := waiter{term: term, ch: make(chan applied, 1)}
	n.waiters[idx] = w
	n.logf("client command %s -> log index %d (term %d), waiting for the replication loop", short(command), idx, term)
	timeout := n.submitTimeoutLocked(len(command))
	n.mu.Unlock()

	select {
	case a := <-w.ch:
		return idx, a.result, a.err

	case <-time.After(timeout):
		n.mu.Lock()
		if cur, ok := n.waiters[idx]; ok && cur.ch == w.ch {
			delete(n.waiters, idx)
		}
		committed := n.commitIndex >= idx
		n.mu.Unlock()

		if committed {
			return idx, nil, fmt.Errorf("%w: entry %d committed, but not applied within %s", ErrTimeout, idx, timeout)
		}
		return idx, nil, fmt.Errorf("%w: entry %d not committed within %s (no majority?), it stays in the leader's log",
			ErrTimeout, idx, timeout)
	}
}

// checkLeaderLocked returns ErrNodeDown or *NotLeaderError if this node can't serve clients.
func (n *Node) checkLeaderLocked() error {
	if n.paused {
		return ErrNodeDown
	}
	if n.state != Leader {
		if n.leaderID == n.cfg.ID { // just stepped down, leaderID is not reset yet
			return &NotLeaderError{LeaderID: noLeader}
		}
		return &NotLeaderError{LeaderID: n.leaderID, LeaderAddr: n.cfg.Peers[n.leaderID]}
	}
	return nil
}

// Ready returns nil if this node is the leader and has applied an entry of its own
// term (the no-op appended on election). Until then its state machine may miss commands
// committed by the previous leader, so it must not answer from it. Errors: ErrNodeDown,
// *NotLeaderError, ErrNotReady.
func (n *Node) Ready() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.checkLeaderLocked(); err != nil {
		return err
	}
	if t, _ := n.store.TermAt(n.lastApplied); t != n.store.CurrentTerm() {
		return ErrNotReady
	}
	return nil
}

// applyCommittedLocked applies entries lastApplied+1..commitIndex to the state machine
// and answers Submit calls waiting for them. Called right after commitIndex grows:
// on the leader from advanceCommitLocked, on a follower from AppendEntries.
func (n *Node) applyCommittedLocked() {
	if !n.exp.Apply {
		return
	}

	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		e, _ := n.store.Entry(n.lastApplied)
		var res any
		if e.Type == models.EntryNoOp {
			n.logf("applied index %d (term %d): no-op", n.lastApplied, e.Term)
		} else {
			res = n.sm.Apply(e.Command)
			n.logf("applied index %d (term %d): %s -> %v", n.lastApplied, e.Term, short(e.Command), res)
		}
		n.notifyWaiterLocked(n.lastApplied, e.Term, res)
	}
	n.serveReadsLocked() // reads may be waiting for lastApplied to reach their read point
}

// notifyWaiterLocked wakes the Submit call waiting for entry idx, if there is one.
// If the entry at idx has another term, a different leader has put another command there.
func (n *Node) notifyWaiterLocked(idx, term int, result any) {
	w, ok := n.waiters[idx]
	if !ok {
		return
	}
	delete(n.waiters, idx)
	if w.term == term {
		w.ch <- applied{result: result}
	} else {
		w.ch <- applied{err: errOverwritten(idx)}
	}
}

// failWaitersFromLocked answers every waiting command at index >= from: its entry was deleted.
func (n *Node) failWaitersFromLocked(from int) {
	for idx, w := range n.waiters {
		if idx >= from {
			delete(n.waiters, idx)
			w.ch <- applied{err: errOverwritten(idx)}
		}
	}
}

func errOverwritten(idx int) error {
	return fmt.Errorf("%w: entry %d is lost, retry the command", ErrOverwritten, idx)
}

// maxLoggedCommand is how much of a command goes to the node's log.
const maxLoggedCommand = 200

// short cuts a command for the log. Printing a multi-megabyte value under n.mu (to a
// terminal it takes seconds) would block heartbeats and cause needless elections.
func short(cmd []byte) string {
	if len(cmd) <= maxLoggedCommand {
		return string(cmd)
	}
	return fmt.Sprintf("%s... (%d bytes)", cmd[:maxLoggedCommand], len(cmd))
}
