package service

import "errors"

// Outcomes of applied commands that are not a success. The command IS in the log and
// applied; it just didn't change anything. Raft errors (*raft.NotLeaderError,
// raft.ErrTimeout, raft.ErrOverwritten, ...) are returned as is.
var (
	ErrNotFound     = errors.New("not_found")     // GET /query, /cas: no such key
	ErrMismatch     = errors.New("mismatch")      // /cas: expected doesn't match
	ErrLeaseHeld    = errors.New("lease_held")    // /lock: leased by another owner
	ErrOwnerRetired = errors.New("owner_retired") // /lock, /release: the token is used up
	ErrLeaseChanged = errors.New("lease_changed") // /release: lease version changed
)
