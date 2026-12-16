package statemachine

import (
	"encoding/json"
	"time"
)

// Log command format. Raft stores commands as opaque bytes; only this package
// and the service layer (through the Encode* functions) know what is inside.

const (
	opPut     = "put"     // HashtablePost: unconditional write
	opCAS     = "cas"     // compare-and-swap
	opLock    = "lock"    // acquire or renew a lease
	opRelease = "release" // release own lease
)

// command is how a client command is stored in a Raft log entry.
//
// Lease commands carry the leader's clock at the moment it accepted the request (Now):
// every replica applies the same command with the same time, so all of them decide
// lease_held / expired identically, whenever and on whichever node they apply it.
type command struct {
	Op    string          `json:"op"`
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value,omitempty"` // put

	Expected json.RawMessage `json:"expected,omitempty"` // cas
	New      json.RawMessage `json:"new,omitempty"`      // cas

	Owner   string `json:"owner_id,omitempty"` // lock, release
	TTL     int64  `json:"ttl_ns,omitempty"`   // lock
	Version uint64 `json:"version,omitempty"`  // release: lease version the leader saw, 0 = don't check
	Now     int64  `json:"now_ns,omitempty"`   // lock, release: leader's wall clock, Unix ns
}

func orNull(v json.RawMessage) json.RawMessage {
	if len(v) == 0 {
		return json.RawMessage("null")
	}
	return v
}

// EncodePut builds the log command "put value under key".
func EncodePut(key string, value json.RawMessage) ([]byte, error) {
	return json.Marshal(command{Op: opPut, Key: key, Value: orNull(value)})
}

// EncodeCAS builds "if key holds expected, replace it with new".
func EncodeCAS(key string, expected, new json.RawMessage) ([]byte, error) {
	return json.Marshal(command{Op: opCAS, Key: key, Expected: orNull(expected), New: orNull(new)})
}

// EncodeLock builds "acquire or renew the lease key for owner for ttl, starting at now".
func EncodeLock(key, owner string, ttl time.Duration, now time.Time) ([]byte, error) {
	return json.Marshal(command{Op: opLock, Key: key, Owner: owner, TTL: int64(ttl), Now: now.UnixNano()})
}

// EncodeRelease builds "release the lease key held by owner". version is the lease
// version the leader saw when it accepted the request (0 if it saw none).
func EncodeRelease(key, owner string, version uint64, now time.Time) ([]byte, error) {
	return json.Marshal(command{Op: opRelease, Key: key, Owner: owner, Version: version, Now: now.UnixNano()})
}

// DecodePut parses a put command. ok is false for anything else.
func DecodePut(cmd []byte) (key string, value json.RawMessage, ok bool) {
	var c command
	if err := json.Unmarshal(cmd, &c); err != nil || c.Op != opPut {
		return "", nil, false
	}
	return c.Key, c.Value, true
}
