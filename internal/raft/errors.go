package raft

import (
	"errors"
	"fmt"
)

var (
	// ErrNodeDown is returned while the node is paused (failure simulation).
	ErrNodeDown = errors.New("node is down")
	// ErrLinkBlocked is returned for an RPC from a peer whose link is cut (experiments).
	ErrLinkBlocked = errors.New("link is blocked")
	// ErrBadRequest is returned for invalid admin input.
	ErrBadRequest = errors.New("bad request")
	// ErrConflict is returned when the requested switch is already in that position.
	ErrConflict = errors.New("conflict")
	// ErrTimeout is returned by Submit/ReadIndex when the wait is over.
	ErrTimeout = errors.New("timeout")
	// ErrNotReady is returned by Ready while a new leader hasn't applied an entry of its term.
	ErrNotReady = errors.New("leader is not ready yet")
	// ErrOverwritten is returned by Submit when another leader replaced the entry.
	ErrOverwritten = errors.New("entry overwritten by another leader")
)

// NotLeaderError is returned by Submit/ReadIndex on a non-leader; it tells where the leader is.
type NotLeaderError struct {
	LeaderID   int // noLeader (-1) if unknown
	LeaderAddr string
}

func (e *NotLeaderError) Error() string {
	if e.LeaderID == noLeader {
		return "not a leader, leader is unknown"
	}
	return fmt.Sprintf("not a leader, leader is node %d (%s)", e.LeaderID, e.LeaderAddr)
}

// Known reports whether the leader is known.
func (e *NotLeaderError) Known() bool { return e.LeaderID != noLeader && e.LeaderAddr != "" }
