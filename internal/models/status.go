package models

// Status represents response of GET /status.
type Status struct {
	ID          int    `json:"id"`
	Addr        string `json:"addr"`
	State       string `json:"state"`
	Term        int    `json:"term"`
	LeaderID    *int   `json:"leader_id"`
	VotedFor    *int   `json:"voted_for"`
	CommitIndex int    `json:"commit_index"`
	LastApplied int    `json:"last_applied"`
	LogLength   int    `json:"log_length"`
	LastLogTerm int    `json:"last_log_term"`
	Peers       []int  `json:"peers"`
	Paused      bool   `json:"paused"`
	UptimeSec   int    `json:"uptime_sec"`

	ElectionTimeout *int64 `json:"election_timeout,omitempty"`

	Replication []PeerProgress `json:"replication,omitempty"` // leader only
	Experiments *Experiments   `json:"experiments,omitempty"` // only if something is switched
}

// ClusterNode is one node in the GET /cluster response.
type ClusterNode struct {
	ID        int     `json:"id"`
	Addr      string  `json:"addr"`
	Reachable bool    `json:"reachable"`
	Status    *Status `json:"status,omitempty"`
}

// ClusterStatus represents response of GET /cluster (for all nodes).
type ClusterStatus struct {
	Leader    *int          `json:"leader"`
	Quorum    int           `json:"quorum"`
	Alive     int           `json:"alive"`      // nodes which are reachable and not paused
	HasQuorum bool          `json:"has_quorum"` // alive >= quorum
	Message   string        `json:"message,omitempty"`
	Nodes     []ClusterNode `json:"nodes"`
}
