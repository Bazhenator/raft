// Package statemachine is the replicated state machine that committed log
// entries are applied to: a tiny in-memory key-value store.
//
// Commands (case-insensitive verb):
//
//	SET key value   -> "OK"
//	GET key         -> value or "(nil)"   (a read that goes through the log)
//	DEL key         -> "OK" or "(nil)"
//
// Any other command is still applied (it is in the log), the result is an error text.
package statemachine

import (
	"maps"
	"strings"
)

// KV is a key-value store. Not safe for concurrent use: raft.Node calls it under its mutex.
type KV struct {
	data map[string]string
}

func NewKV() *KV { return &KV{data: map[string]string{}} }

// Apply executes one command and returns its result.
func (kv *KV) Apply(command string) string {
	f := strings.Fields(command)
	if len(f) == 0 {
		return "ERR empty command"
	}

	switch strings.ToUpper(f[0]) {
	case "SET":
		if len(f) < 3 {
			return "ERR usage: SET key value"
		}
		kv.data[f[1]] = strings.Join(f[2:], " ")
		return "OK"
	case "GET":
		if len(f) != 2 {
			return "ERR usage: GET key"
		}
		if v, ok := kv.data[f[1]]; ok {
			return v
		}
		return "(nil)"
	case "DEL":
		if len(f) != 2 {
			return "ERR usage: DEL key"
		}
		if _, ok := kv.data[f[1]]; !ok {
			return "(nil)"
		}
		delete(kv.data, f[1])
		return "OK"
	default:
		return "ERR unknown command " + f[0]
	}
}

// Snapshot returns a copy of the current data.
func (kv *KV) Snapshot() map[string]string { return maps.Clone(kv.data) }
