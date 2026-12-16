// Package statemachine is the replicated state machine that committed log
// entries are applied to: an in-memory hash table "key -> any JSON value"
// and, in a separate namespace, leases of keys (see lease.go).
//
// It also owns the format of its commands (command.go): Raft stores them as opaque
// bytes, the service layer builds them with the Encode* functions.
//
// Apply must be deterministic: every replica applies the same commands in the same
// order and must come to the same state and the same Result. So it never reads the
// local clock: lease commands carry the leader's time inside.
package statemachine

import (
	"encoding/json"
	"maps"
	"sync"
	"time"
)

// DefaultLeaseGrace is how long after its expiration a lease is still not given to
// another owner. It covers clock skew between nodes: a new leader whose clock is ahead
// must not hand out the key before the old owner's deadline. The old owner can't renew
// in this window either, so the key is just unavailable for a while.
const DefaultLeaseGrace = 250 * time.Millisecond

// KV is the hash table and the leases. Safe for concurrent use: raft.Node applies
// commands while the service layer reads.
type KV struct {
	mu   sync.RWMutex
	data map[string]json.RawMessage

	leases  map[string]*lease              // lock key -> current lease
	retired map[string]map[string]struct{} // lock key -> owner_ids that may not be used again
	version map[string]uint64              // lock key -> last lease version given out
	clock   int64                          // newest leader time seen in the log, Unix ns
	grace   time.Duration
}

func NewKV() *KV { return NewKVWithGrace(DefaultLeaseGrace) }

// NewKVWithGrace creates a KV with a custom lease grace period (tests, demos).
func NewKVWithGrace(grace time.Duration) *KV {
	return &KV{
		data:    map[string]json.RawMessage{},
		leases:  map[string]*lease{},
		retired: map[string]map[string]struct{}{},
		version: map[string]uint64{},
		grace:   grace,
	}
}

// Apply executes one committed command (implements raft.StateMachine).
func (kv *KV) Apply(cmd []byte) any {
	var c command
	if err := json.Unmarshal(cmd, &c); err != nil {
		return BadCommand
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	switch c.Op {
	case opPut:
		kv.data[c.Key] = orNull(c.Value)
		return OK
	case opCAS:
		return kv.casLocked(c.Key, c.Expected, c.New)
	case opLock:
		return kv.lockLocked(c.Key, c.Owner, time.Duration(c.TTL), kv.tickLocked(c.Now))
	case opRelease:
		return kv.releaseLocked(c.Key, c.Owner, c.Version, kv.tickLocked(c.Now))
	}
	return BadCommand
}

// casLocked replaces the value of an existing key if it equals expected.
func (kv *KV) casLocked(key string, expected, new json.RawMessage) Result {
	cur, ok := kv.data[key]
	if !ok {
		return NotFound // CAS never creates a key, not even with expected = null
	}
	if !jsonEqual(cur, expected) {
		return Mismatch
	}
	kv.data[key] = orNull(new)
	return OK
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
