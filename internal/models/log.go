// Package models holds plain data types shared by all layers:
// Raft RPC messages, log entries and REST status responses.
// It has no logic and no dependencies on other internal packages.
package models

import "encoding/json"

// EntryType tells what a log entry is.
type EntryType string

const (
	// EntryCommand is a client command for the state machine.
	EntryCommand EntryType = "command"
	// EntryNoOp is an empty entry a new leader appends right after the election (§8):
	// once it is committed, everything before it is committed too.
	EntryNoOp EntryType = "noop"
)

// LogEntry represents log's record: cmd for state machine + term, when cmd have been got by leader.
// Command is opaque for Raft: only the state machine knows its format.
type LogEntry struct {
	Term    int             `json:"term"`
	Type    EntryType       `json:"type,omitempty"`
	Command json.RawMessage `json:"command,omitempty"`
}
