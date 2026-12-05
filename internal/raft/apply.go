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

// commandTimeout is how long POST /command waits for its entry to be committed and applied
// on top of two heartbeat intervals: replication is lazy, so the entry leaves the leader
// only on the next tick of the replication loop (see heartbeat.go).
const commandTimeout = 2 * time.Second

type applyResult struct {
	result string
	err    error
}

// waiter is a POST /command call waiting for entry index of term.
type waiter struct {
	term int
	ch   chan applyResult // buffered(1): sending never blocks
}

// Submit appends a client command to the leader's log and waits until it is applied.
//
// Lazy replication: Submit does NOT send AppendEntries, does NOT wake the replication
// loop and does NOT move commitIndex. It only appends the entry and registers a waiter.
// The leader's replication loop (heartbeat.go) picks the entry up on its next tick,
// replicates it, commits it once a majority has it (§5.3, §5.4.2) and applies it;
// applyCommittedLocked then answers the waiter.
// Errors: ErrNodeDown, *NotLeaderError.
func (n *Node) Submit(command string) (models.CommandResponse, error) {
	n.mu.Lock()
	if n.paused {
		n.mu.Unlock()
		return models.CommandResponse{}, ErrNodeDown
	}
	
	if n.state != Leader {
		err := &NotLeaderError{LeaderID: n.leaderID, LeaderAddr: n.cfg.Peers[n.leaderID]}
		n.mu.Unlock()
		return models.CommandResponse{}, err
	}

	term := n.store.CurrentTerm()
	n.store.Append(models.LogEntry{Term: term, Command: command})
	
	idx := n.store.LastIndex()
	w := waiter{term: term, ch: make(chan applyResult, 1)}
	n.waiters[idx] = w
	
	n.logf("client command %q -> log index %d (term %d), waiting for the replication loop", command, idx, term)
	timeout := commandTimeout + 2*n.cfg.HeartbeatInterval
	n.mu.Unlock()

	resp := models.CommandResponse{Index: idx, Term: term}
	select {
	case r := <-w.ch:
		if r.err != nil {
			resp.Error = r.err.Error()
			return resp, nil
		}
		resp.Committed, resp.Result = true, r.result
		return resp, nil

	case <-time.After(timeout):
		n.mu.Lock()
		if cur, ok := n.waiters[idx]; ok && cur.ch == w.ch {
			delete(n.waiters, idx)
		}
		committed := n.commitIndex >= idx
		n.mu.Unlock()

		resp.Committed = committed
		if committed {
			resp.Error = fmt.Sprintf("committed, but not applied within %s", timeout)
		} else {
			resp.Error = fmt.Sprintf("not committed within %s (no majority?), entry stays in the leader's log", timeout)
		}
		return resp, nil
	}
}

// applyCommittedLocked applies entries lastApplied+1..commitIndex to the state machine.
func (n *Node) applyCommittedLocked() {
	if !n.exp.Apply {
		return
	}

	for n.lastApplied < n.commitIndex {
		n.lastApplied++
		e, _ := n.store.Entry(n.lastApplied)
		res := n.sm.Apply(e.Command)
		n.logf("applied index %d (term %d): %q -> %s", n.lastApplied, e.Term, e.Command, res)

		if w, ok := n.waiters[n.lastApplied]; ok {
			delete(n.waiters, n.lastApplied)
			if w.term == e.Term {
				w.ch <- applyResult{result: res}
			} else {
				w.ch <- applyResult{err: errOverwritten(n.lastApplied)}
			}
		}
	}
}

// failWaitersFromLocked answers every waiting command at index >= from: its entry was deleted.
func (n *Node) failWaitersFromLocked(from int) {
	for idx, w := range n.waiters {
		if idx >= from {
			delete(n.waiters, idx)
			w.ch <- applyResult{err: errOverwritten(idx)}
		}
	}
}

func errOverwritten(idx int) error {
	return fmt.Errorf("entry %d was overwritten by another leader: command is lost, retry it", idx)
}
