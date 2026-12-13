// Package service is the application layer: the client API of the replicated
// hash table (POST /query, GET /query, GET /log) on top of Raft.
//
// It turns client requests into Raft calls and back. It knows the command format
// (statemachine) and Raft's interface, but nothing about HTTP.
package service

import (
	"encoding/json"

	"github.com/Bazhenator/raft/internal/models"
	"github.com/Bazhenator/raft/internal/statemachine"
)

// Raft is what the service needs from the consensus layer. Implemented by *raft.Node.
type Raft interface {
	// Submit appends a command and waits until it is committed and applied.
	Submit(command []byte) (index int, err error)
	// ReadIndex waits until the state machine may be read linearizably.
	ReadIndex() error
	// LogEntries returns this node's log.
	LogEntries() []models.LogEntry
}

// Store is the read side of the state machine. Implemented by *statemachine.KV.
type Store interface {
	Get(key string) (json.RawMessage, bool)
	Snapshot() map[string]json.RawMessage
}

// Hashtable is the client API of one node.
type Hashtable struct {
	raft  Raft
	store Store
}

func NewHashtable(r Raft, s Store) *Hashtable {
	return &Hashtable{raft: r, store: s}
}

// Put writes value under key through the Raft log. It returns after the write
// is committed by a majority and applied on this (leader) node.
// Raft errors are returned as is (*raft.NotLeaderError, raft.ErrTimeout, ...).
func (h *Hashtable) Put(in models.KeyValue) (models.KeyValue, error) {
	cmd, err := statemachine.EncodePut(in.Key, in.Value)
	if err != nil {
		return models.KeyValue{}, err
	}
	if _, err := h.raft.Submit(cmd); err != nil {
		return models.KeyValue{}, err
	}
	return normalize(in), nil
}

// Get returns the current value of key (null if there is no such key).
// The read is linearizable: it sees every Put that finished before Get was called.
func (h *Hashtable) Get(key string) (models.KeyValue, error) {
	if err := h.raft.ReadIndex(); err != nil {
		return models.KeyValue{}, err
	}
	v, _ := h.store.Get(key)
	return normalize(models.KeyValue{Key: key, Value: v}), nil
}

// Log returns the client commands from this node's Raft log in index order.
// No-op entries of new leaders are skipped.
func (h *Hashtable) Log() []models.KeyValue {
	res := []models.KeyValue{}
	for _, e := range h.raft.LogEntries() {
		if e.Type != models.EntryCommand {
			continue
		}
		if key, value, ok := statemachine.DecodePut(e.Command); ok {
			res = append(res, normalize(models.KeyValue{Key: key, Value: value}))
		}
	}
	return res
}

// Snapshot returns the whole table of this node (debug: GET /kv).
func (h *Hashtable) Snapshot() map[string]json.RawMessage {
	return h.store.Snapshot()
}

// normalize turns an absent value into JSON null.
func normalize(kv models.KeyValue) models.KeyValue {
	if len(kv.Value) == 0 {
		kv.Value = json.RawMessage("null")
	}
	return kv
}
