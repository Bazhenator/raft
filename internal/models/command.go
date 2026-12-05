package models

// CommandRequest is the body of POST /command.
type CommandRequest struct {
	Command string `json:"command"`
}

// CommandResponse is the answer of POST /command on the leader.
type CommandResponse struct {
	Index     int    `json:"index"`
	Term      int    `json:"term"`
	Committed bool   `json:"committed"`
	Result    string `json:"result,omitempty"` // state machine output, when committed and applied
	Error     string `json:"error,omitempty"`
}

// NotLeaderResponse is the 409 answer of POST /command on a non-leader.
type NotLeaderResponse struct {
	Error      string `json:"error"`
	LeaderID   *int   `json:"leader_id"`
	LeaderAddr string `json:"leader_addr,omitempty"`
}

// LogEntryView is one row of GET /log.
type LogEntryView struct {
	Index     int    `json:"index"`
	Term      int    `json:"term"`
	Command   string `json:"command"`
	Committed bool   `json:"committed"`
	Applied   bool   `json:"applied"`
}

// LogView is the answer of GET /log.
type LogView struct {
	CommitIndex int            `json:"commit_index"`
	LastApplied int            `json:"last_applied"`
	Entries     []LogEntryView `json:"entries"`
}

// PeerProgress is the leader's view of one follower (§5.3).
type PeerProgress struct {
	ID         int `json:"id"`
	NextIndex  int `json:"next_index"`
	MatchIndex int `json:"match_index"`
}
