package models

import "encoding/json"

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
