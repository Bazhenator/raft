package service

import (
	"errors"
	"time"

	"github.com/Bazhenator/raft/internal/raft"
)

// defaultLeaderWait is how long a request waits for a leader. It is short on purpose: a node
// cut off from the majority must soon answer 503 leader_unknown, before the client gives up.
const defaultLeaderWait = 500 * time.Millisecond

// leaderPoll is how often a waiting request looks whether there is a leader.
const leaderPoll = 10 * time.Millisecond

// withLeader calls op and repeats it while there is no leader (an election is in progress)
// or the new leader is not ready yet, for up to leaderWait. A short network pause then makes
// a request slower instead of failing it with 503.
//
// Only errors that mean "the command was not accepted" are repeated, so a command never gets
// into the log twice. ErrTimeout and ErrOverwritten are returned at once: the outcome of the
// command is unknown and only the client may decide what to do.
func (h *Hashtable) withLeader(op func() error) error {
	deadline := time.Now().Add(h.leaderWait)
	for {
		err := op()
		if !notAccepted(err) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(leaderPoll)
	}
}

func notAccepted(err error) bool {
	var notLeader *raft.NotLeaderError
	if errors.As(err, &notLeader) {
		return !notLeader.Known() // known: the client is redirected right away
	}
	return errors.Is(err, raft.ErrNotReady)
}
