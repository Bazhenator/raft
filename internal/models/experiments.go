package models

// Commit modes of the leader.
const (
	CommitMajority = "majority" // normal Raft: majority has the entry && entry is from the current term
	CommitOff      = "off"      // leader never advances commitIndex
	CommitLocal    = "local"    // UNSAFE: leader commits as soon as the entry is in its own log
)

// Experiments are switches for live demos. Default values give normal Raft.
type Experiments struct {
	Commit        string `json:"commit"`         // CommitMajority / CommitOff / CommitLocal
	AcceptEntries bool   `json:"accept_entries"` // false: follower answers heartbeats but refuses new entries
	Apply         bool   `json:"apply"`          // false: committed entries are not applied to the state machine
	Blocked       []int  `json:"blocked"`        // peers whose link with this node is cut (both directions)

	// DelayMs: leader only. Entries to these peers are delivered this many ms late
	// (heartbeats are not delayed, so the follower doesn't start an election). Key = peer id.
	DelayMs map[int]int64 `json:"delay_ms"`
}

// DefaultExperiments is normal Raft behavior.
func DefaultExperiments() Experiments {
	return Experiments{Commit: CommitMajority, AcceptEntries: true, Apply: true, Blocked: []int{}, DelayMs: map[int]int64{}}
}

// IsDefault reports whether nothing is switched.
func (e Experiments) IsDefault() bool {
	return e.Commit == CommitMajority && e.AcceptEntries && e.Apply && len(e.Blocked) == 0 && len(e.DelayMs) == 0
}

// ExperimentsPatch is the body of POST /admin/experiments: only given fields change.
type ExperimentsPatch struct {
	Commit        *string `json:"commit"`
	AcceptEntries *bool   `json:"accept_entries"`
	Apply         *bool   `json:"apply"`
}
