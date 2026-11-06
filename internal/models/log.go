// Package models holds plain data types shared by all layers:
// Raft RPC messages, log entries and REST status responses.
// It has no logic and no dependencies on other internal packages.
package models

// LogEntry represents log's record: cmd for state machine + term, when cmd have been got by leader.
type LogEntry struct {
	Term    int    `json:"term"`
	Command string `json:"command"`
}
