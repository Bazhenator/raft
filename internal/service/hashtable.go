// Package service is the application layer: the client API of the replicated
// hash table (POST/GET /query, POST /cas, GET /log) and of leases (POST /lock,
// POST /release, see lease.go) on top of Raft.
//
// It turns client requests into Raft calls and back. It knows the command format
// (statemachine) and Raft's interface, but nothing about HTTP.
package service

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/Bazhenator/raft/internal/models"
	"github.com/Bazhenator/raft/internal/statemachine"
)

// Raft is what the service needs from the consensus layer. Implemented by *raft.Node.
type Raft interface {
	// Submit appends a command and waits until it is committed and applied.
	// result is what the state machine returned for it.
	Submit(command []byte) (index int, result any, err error)
	// ReadIndex waits until the state machine may be read linearizably.
	ReadIndex() error
	// Ready returns nil if this node is the leader and its state machine is up to date
	// with its term (raft.ErrNotReady otherwise).
	Ready() error
	// LogEntries returns this node's log.
	LogEntries() []models.LogEntry
}

// Store is the read side of the state machine. Implemented by *statemachine.KV.
type Store interface {
	Get(key string) (json.RawMessage, bool)
	Snapshot() map[string]json.RawMessage
	LeaseVersion(key, owner string) uint64
	Leases() []models.LeaseInfo
}

// Hashtable is the client API of one node.
type Hashtable struct {
	raft  Raft
	store Store
	now   func() time.Time // leader's clock for lease commands

	leaderWait time.Duration // see withLeader
}

func NewHashtable(r Raft, s Store) *Hashtable {
	return &Hashtable{raft: r, store: s, now: time.Now, leaderWait: defaultLeaderWait}
}

// Put writes value under key through the Raft log. It returns after the write
// is committed by a majority and applied on this (leader) node.
// Raft errors are returned as is (*raft.NotLeaderError, raft.ErrTimeout, ...).
func (h *Hashtable) Put(in models.KeyValue) (models.WriteResult, error) {
	cmd, err := statemachine.EncodePut(in.Key, in.Value)
	if err != nil {
		return models.WriteResult{}, err
	}
	return h.submit(cmd)
}

// CAS replaces the value of key with in.New if it equals in.Expected, atomically:
// the comparison is done by the state machine when the command is applied.
// Errors: ErrNotFound, ErrMismatch and Raft errors.
func (h *Hashtable) CAS(in models.CASInput) (models.WriteResult, error) {
	cmd, err := statemachine.EncodeCAS(in.Key, in.Expected, in.New)
	if err != nil {
		return models.WriteResult{}, err
	}
	return h.submit(cmd)
}

// Get returns the current value of key; ErrNotFound if there is no such key
// (a stored null is a value). The read is linearizable: it sees every write
// that finished before Get was called.
func (h *Hashtable) Get(key string) (models.KeyValue, error) {
	if err := h.withLeader(h.raft.ReadIndex); err != nil {
		return models.KeyValue{}, err
	}
	v, ok := h.store.Get(key)
	if !ok {
		return models.KeyValue{}, ErrNotFound
	}
	return normalize(models.KeyValue{Key: key, Value: v}), nil
}

// submit proposes cmd and turns the state machine's result into a service answer.
func (h *Hashtable) submit(cmd []byte) (models.WriteResult, error) {
	var idx int
	var res any
	err := h.withLeader(func() (err error) {
		idx, res, err = h.raft.Submit(cmd)
		return err
	})
	if err != nil {
		return models.WriteResult{}, err
	}
	if err := resultError(res); err != nil {
		return models.WriteResult{}, err
	}
	return models.WriteResult{LeaderLogIndex: idx}, nil
}

// resultError maps statemachine.Result to a service error (nil for OK).
func resultError(res any) error {
	switch res {
	case statemachine.OK:
		return nil
	case statemachine.NotFound:
		return ErrNotFound
	case statemachine.Mismatch:
		return ErrMismatch
	case statemachine.LeaseHeld:
		return ErrLeaseHeld
	case statemachine.OwnerRetired:
		return ErrOwnerRetired
	case statemachine.LeaseChanged:
		return ErrLeaseChanged
	}
	return fmt.Errorf("state machine: unexpected result %v", res)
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
