package service

import (
	"time"

	"github.com/Bazhenator/raft/internal/models"
	"github.com/Bazhenator/raft/internal/statemachine"
)

// Leases (POST /lock, POST /release). The decision (free / held / expired) is made by
// the state machine when the command is applied, with the time this leader put into
// the command, so every replica decides the same way.
//
// A new leader answers raft.ErrNotReady until it has applied an entry of its own term:
// before that its state machine may miss leases granted by the previous leader.

// Lock acquires a free key or renews the owner's lease for in.TTL seconds.
// Errors: ErrLeaseHeld, ErrOwnerRetired, raft.ErrNotReady and Raft errors.
func (h *Hashtable) Lock(in models.LockInput) (models.WriteResult, error) {
	if err := h.withLeader(h.raft.Ready); err != nil {
		return models.WriteResult{}, err
	}
	ttl := time.Duration(in.TTL * float64(time.Second))
	cmd, err := statemachine.EncodeLock(in.Key, in.OwnerID, ttl, h.now())
	if err != nil {
		return models.WriteResult{}, err
	}
	return h.submit(cmd)
}

// Release releases the owner's lease. The command carries the lease version this
// leader sees now: if the lease changes before the command is applied, nothing is
// released (ErrLeaseChanged). Errors: ErrOwnerRetired, ErrLeaseChanged,
// raft.ErrNotReady and Raft errors.
func (h *Hashtable) Release(in models.ReleaseInput) (models.WriteResult, error) {
	if err := h.withLeader(h.raft.Ready); err != nil {
		return models.WriteResult{}, err
	}
	version := h.store.LeaseVersion(in.Key, in.OwnerID)
	cmd, err := statemachine.EncodeRelease(in.Key, in.OwnerID, version, h.now())
	if err != nil {
		return models.WriteResult{}, err
	}
	return h.submit(cmd)
}

// Leases returns the leases of this node (debug: GET /leases).
func (h *Hashtable) Leases() []models.LeaseInfo {
	return h.store.Leases()
}
