package msgs

// MSG structures

// LogEntry represents log's record: cmd for state machine + term, when cmd have been got by leader.
type LogEntry struct {
	Term    int    `json:"term"`
	Command string `json:"command"`
}

type RequestVoteArgs struct {
	Term         int `json:"term"`
	CandidateID  int `json:"candidate_id"`
	LastLogIndex int `json:"last_log_index"`
	LastLogTerm  int `json:"last_log_term"`
}

type RequestVoteReply struct {
	Term        int  `json:"term"`
	VoteGranted bool `json:"vote_granted"`
}

// AppendEntries RPC; Uses as heartbeat with empty Entries.
type AppendEntriesArgs struct {
	Term         int        `json:"term"`
	LeaderID     int        `json:"leader_id"`
	PrevLogIndex int        `json:"prev_log_index"`
	PrevLogTerm  int        `json:"prev_log_term"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit int        `json:"leader_commit"`
}

type AppendEntriesReply struct {
	Term    int  `json:"term"`
	Success bool `json:"success"`
}

// Status represents response of GET /status.
type Status struct {
	ID          int    `json:"id"`
	Addr        string `json:"addr"`
	State       string `json:"state"`
	Term        int    `json:"term"`
	LeaderID    *int   `json:"leader_id"`
	VotedFor    *int   `json:"voted_for"`
	CommitIndex int    `json:"commit_index"`
	LogLength   int    `json:"log_length"`
	Peers       []int  `json:"peers"`
	Paused      bool   `json:"paused"`
	UptimeSec   int    `json:"uptime_sec"`

	ElectionTimeout *int64 `json:"election_timeout,omitempty"`
}

// ClusterNode represents response of GET /cluster (for all nodes).
type ClusterNode struct {
	ID        int     `json:"id"`
	Addr      string  `json:"addr"`
	Reachable bool    `json:"reachable"`
	Status    *Status `json:"status,omitempty"`
}

// ClusterStatus represents response of GET /cluster (for all nodes)
type ClusterStatus struct {
	Leader    *int          `json:"leader"`
	Quorum    int           `json:"quorum"`
	Alive     int           `json:"alive"`      // nodes which are reachable and not paused
	HasQuorum bool          `json:"has_quorum"` // alive >= quorum
	Message   string        `json:"message,omitempty"`
	Nodes     []ClusterNode `json:"nodes"`
}
