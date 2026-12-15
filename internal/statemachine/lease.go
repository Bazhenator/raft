package statemachine

import (
	"sort"
	"time"

	"github.com/Bazhenator/raft/internal/models"
)

// Leases: exclusive, time-limited ownership of a lock key (POST /lock, POST /release).
// Lock keys live in their own namespace: lock "a" and the KV key "a" are unrelated.
//
// Time. A lease command carries the leader's wall clock at the moment it accepted the
// request. The state machine keeps clock = the newest such time it has applied, so time
// never goes back even if a new leader's clock is behind. The lease ends at
// clock(lock) + ttl. The client started counting before it sent the request, so its own
// deadline (send time + ttl) is never later than ours.
//
// Tokens. owner_id is one acquisition. After the lease is released or has expired, the
// token is retired: any later /lock or /release with it gets owner_retired.

type lease struct {
	owner     string
	expiresAt int64 // Unix ns
	version   uint64
}

// tickLocked moves the clock to the leader's time t (never back) and returns it.
func (kv *KV) tickLocked(t int64) int64 {
	if t > kv.clock {
		kv.clock = t
	}
	return kv.clock
}

// lockLocked acquires a free key or renews the owner's own lease.
func (kv *KV) lockLocked(key, owner string, ttl time.Duration, now int64) Result {
	l := kv.leases[key]

	if l != nil && l.owner == owner {
		if now >= l.expiresAt { // too late to renew: the lease is over
			kv.endLocked(key)
			return OwnerRetired
		}
		l.expiresAt = now + int64(ttl)
		l.version = kv.nextVersionLocked(key)
		return OK
	}

	if kv.isRetiredLocked(key, owner) {
		return OwnerRetired
	}
	if l != nil {
		if now < l.expiresAt+int64(kv.grace) {
			return LeaseHeld
		}
		kv.endLocked(key) // expired (and the grace period is over)
	}

	kv.leases[key] = &lease{owner: owner, expiresAt: now + int64(ttl), version: kv.nextVersionLocked(key)}
	return OK
}

// releaseLocked releases the owner's lease. version != 0 must match the current one.
func (kv *KV) releaseLocked(key, owner string, version uint64, now int64) Result {
	l := kv.leases[key]
	if l == nil || l.owner != owner {
		kv.retireLocked(key, owner) // the token is done either way
		return OwnerRetired
	}
	if now >= l.expiresAt {
		kv.endLocked(key)
		return OwnerRetired
	}
	if version != 0 && version != l.version {
		return LeaseChanged
	}
	kv.endLocked(key)
	return OK
}

// endLocked removes the lease of key and retires its owner.
func (kv *KV) endLocked(key string) {
	if l := kv.leases[key]; l != nil {
		kv.retireLocked(key, l.owner)
		delete(kv.leases, key)
	}
}

func (kv *KV) retireLocked(key, owner string) {
	set, ok := kv.retired[key]
	if !ok {
		set = map[string]struct{}{}
		kv.retired[key] = set
	}
	set[owner] = struct{}{}
}

func (kv *KV) isRetiredLocked(key, owner string) bool {
	_, ok := kv.retired[key][owner]
	return ok
}

func (kv *KV) nextVersionLocked(key string) uint64 {
	kv.version[key]++
	return kv.version[key]
}

// LeaseVersion returns the version of owner's lease of key as this replica sees it now
// (0 if owner holds no lease). The leader puts it into a release command.
func (kv *KV) LeaseVersion(key, owner string) uint64 {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	if l := kv.leases[key]; l != nil && l.owner == owner {
		return l.version
	}
	return 0
}

// Leases returns the current leases sorted by key (debug: GET /leases).
// A lease past its expiration stays here until the next command for its key.
func (kv *KV) Leases() []models.LeaseInfo {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	res := make([]models.LeaseInfo, 0, len(kv.leases))
	for k, l := range kv.leases {
		res = append(res, models.LeaseInfo{Key: k, Owner: l.owner, ExpiresAt: time.Unix(0, l.expiresAt), Version: l.version})
	}
	sort.Slice(res, func(i, j int) bool { return res[i].Key < res[j].Key })
	return res
}
