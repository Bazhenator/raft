package models

// RequestVoteArgs is the RequestVote RPC request (§5.2).
type RequestVoteArgs struct {
	Term         int `json:"term"`
	CandidateID  int `json:"candidate_id"`
	LastLogIndex int `json:"last_log_index"`
	LastLogTerm  int `json:"last_log_term"`
}

// RequestVoteReply is the RequestVote RPC response.
type RequestVoteReply struct {
	Term        int  `json:"term"`
	VoteGranted bool `json:"vote_granted"`
}

// AppendEntriesArgs is the AppendEntries RPC request; used as heartbeat with empty Entries.
type AppendEntriesArgs struct {
	Term         int        `json:"term"`
	LeaderID     int        `json:"leader_id"`
	PrevLogIndex int        `json:"prev_log_index"`
	PrevLogTerm  int        `json:"prev_log_term"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit int        `json:"leader_commit"`
}

// AppendEntriesReply is the AppendEntries RPC response.
type AppendEntriesReply struct {
	Term    int  `json:"term"`
	Success bool `json:"success"`

	// ConflictIndex is a hint for the leader when Success is false:
	// the nextIndex to try for this follower (0 if the leader is outdated).
	ConflictIndex int `json:"conflict_index,omitempty"`
}
