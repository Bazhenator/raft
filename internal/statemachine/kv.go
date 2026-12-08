// Package statemachine is the replicated state machine that committed log
// entries are applied to: an in-memory hash table "key -> any JSON value".
//
// It also owns the format of its commands: Raft stores them as opaque bytes,
// the service layer builds them with EncodePut and reads them with DecodePut.
package statemachine

import (
	"encoding/json"
	"fmt"
	"maps"
	"sync"
)

// opPut is the only command: put value under key (HashtablePost).
const opPut = "put"

// command is how a client command is stored in a Raft log entry.
type command struct {
	Op    string          `json:"op"`
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

// EncodePut builds the log command "put value under key".
func EncodePut(key string, value json.RawMessage) ([]byte, error) {
	if len(value) == 0 {
		value = json.RawMessage("null")
	}
	return json.Marshal(command{Op: opPut, Key: key, Value: value})
}

// DecodePut parses a log command built by EncodePut. ok is false for anything else.
func DecodePut(cmd []byte) (key string, value json.RawMessage, ok bool) {
	var c command
	if err := json.Unmarshal(cmd, &c); err != nil || c.Op != opPut {
		return "", nil, false
	}
	return c.Key, c.Value, true
}

// KV is the hash table. Safe for concurrent use: raft.Node applies commands
// while the service layer reads values.
type KV struct {
	mu   sync.RWMutex
	data map[string]json.RawMessage
}

func NewKV() *KV { return &KV{data: map[string]json.RawMessage{}} }

// Apply executes one committed command (implements raft.StateMachine).
func (kv *KV) Apply(cmd []byte) string {
	key, value, ok := DecodePut(cmd)
	if !ok {
		return fmt.Sprintf("ERR unknown command %s", cmd)
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.data[key] = value
	return "OK"
}

// Get returns the value of key. ok is false if there is no such key.
func (kv *KV) Get(key string) (json.RawMessage, bool) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	v, ok := kv.data[key]
	return v, ok
}

// Snapshot returns a copy of the current data.
func (kv *KV) Snapshot() map[string]json.RawMessage {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	return maps.Clone(kv.data)
}
