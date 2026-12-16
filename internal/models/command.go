package models

import (
	"encoding/json"
	"time"
)

// KeyValue is the client API pair: body of POST /query (HashtablePostInput),
// answer of GET /query and an element of GET /log (HashtablePostOutput).
// Value is any JSON: string, number, array, object or null.
type KeyValue struct {
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

// LogEntryView is one row of GET /raft/log (debug view of the Raft log).
type LogEntryView struct {
	Index     int             `json:"index"`
	Term      int             `json:"term"`
	Type      EntryType       `json:"type"`
	Command   json.RawMessage `json:"command,omitempty"`
	Committed bool            `json:"committed"`
	Applied   bool            `json:"applied"`
}

// LogView is the answer of GET /raft/log.
type LogView struct {
	CommitIndex int            `json:"commit_index"`
	LastApplied int            `json:"last_applied"`
	Entries     []LogEntryView `json:"entries"`
}

// PeerProgress is the leader's view of one follower (§5.3).
type PeerProgress struct {
	ID         int `json:"id"`
	NextIndex  int `json:"next_index"`
	MatchIndex int `json:"match_index"`
}

// CASInput is the body of POST /cas (HashtableCASInput).
type CASInput struct {
	Key      string          `json:"key"`
	Expected json.RawMessage `json:"expected"`
	New      json.RawMessage `json:"new"`
}

// LockInput is the body of POST /lock. TTL is in seconds (0 < ttl <= 86400).
type LockInput struct {
	Key     string  `json:"key"`
	OwnerID string  `json:"owner_id"`
	TTL     float64 `json:"ttl"`
}

// ReleaseInput is the body of POST /release.
type ReleaseInput struct {
	Key     string `json:"key"`
	OwnerID string `json:"owner_id"`
}

// WriteResult is the answer of every applied POST (HashtableWriteOutput).
// LeaderLogIndex is the log index of the applied command. It is not a lease deadline
// and not a fencing token.
type WriteResult struct {
	LeaderLogIndex int `json:"leader_log_index"`
}

// LeaseInfo is one lease in GET /leases (debug view of a node).
type LeaseInfo struct {
	Key       string    `json:"key"`
	Owner     string    `json:"owner_id"`
	ExpiresAt time.Time `json:"expires_at"`
	Version   uint64    `json:"version"`
}
