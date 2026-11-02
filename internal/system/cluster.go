package system

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/Bazhenator/raft/internal/msgs"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

type Config struct {
	ID                 int
	Addr               string
	Verbose            bool
	Peers              map[int]string
	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
}

// Node is participant of Raft-cluster.
type Node struct {
	cfg    Config
	mu     sync.Mutex
	logger *log.Logger
	client *http.Client
	stop   chan struct{}

	// Persistent
	currentTerm int
	votedFor    int
	log         []msgs.LogEntry

	// Volatile
	commitIndex int
	state       State
	leaderID    int

	// Service
	electionDeadline time.Time
	paused           bool
	startedAt        time.Time
	votes            int               // votes got in the current election (candidate only)
	noLeaderRounds   int               // elections started since the node last saw a leader
	lastAck          map[int]time.Time // leader only: last successful RPC reply from each peer
}

// NewNode creates a new instance of Node.
func NewNode(cfg Config, logger *log.Logger) *Node {
	n := &Node{
		cfg:       cfg,
		logger:    logger,
		stop:      make(chan struct{}),
		votedFor:  -1,
		leaderID:  -1,
		log:       []msgs.LogEntry{{Term: 0}}, // fictive record: ids start from 1
		state:     Follower,
		startedAt: time.Now(),

		client: &http.Client{Timeout: 300 * time.Millisecond},
	}

	// CS
	n.mu.Lock()
	n.resetElectionTimerLocked()
	n.mu.Unlock()

	return n
}

func (n *Node) logf(format string, args ...any) {
	n.logger.Printf(format, args...)
}

func (n *Node) Start() {
	n.logf("starting as UNDEFINED (term 0), address %s, peers: %d", n.cfg.Addr, len(n.cfg.Peers))
	go n.electionLoop()
}

func (n *Node) Stop() { close(n.stop) }

func (n *Node) resetElectionTimerLocked() {
	span := n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin
	delta := n.cfg.ElectionTimeoutMin
	if span > 0 {
		delta += time.Duration(rand.Int63n(int64(span)))
	}

	n.electionDeadline = time.Now().Add(delta)
}

func (n *Node) lastLogInfoLocked() (index, term int) {
	index = len(n.log) - 1
	return index, n.log[index].Term
}

// becomeFollowerLocked updates term if it's newer and resets vote.
func (n *Node) becomeFollowerLocked(term int) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = -1
	}

	n.state = Follower
	n.resetElectionTimerLocked()
}

func (n *Node) becomeLeaderLocked() {
	n.state = Leader
	n.leaderID = n.cfg.ID
	n.noLeaderRounds = 0
	n.logf("got the majority of votes -> LEADER in term %d", n.currentTerm)

	// grace period: every peer counts as reachable right after the election
	n.lastAck = make(map[int]time.Time, len(n.cfg.Peers))
	now := time.Now()
	for id := range n.cfg.Peers {
		n.lastAck[id] = now
	}

	go n.heartbeatLoop(n.currentTerm)
}

// Leader's election.

func (n *Node) electionLoop() {
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()

	for {
		select {
		case <-n.stop:
			return
		case <-t.C:
			n.tryStartElection()
		}
	}
}

func (n *Node) tryStartElection() {
	n.mu.Lock()
	if n.paused || n.state == Leader || time.Now().Before(n.electionDeadline) {
		n.mu.Unlock()
		return
	}
	total := len(n.cfg.Peers) + 1

	if n.noLeaderRounds > 0 {
		n.logf("no leader after %d election round(s): quorum (%d of %d nodes) is probably unavailable, "+
			"leader election is temporarily impossible, retrying", n.noLeaderRounds, total/2+1, total)
	}
	n.noLeaderRounds++

	// Election timeout is out: Follower/Candidate -> Candidate, starting new election
	n.state = Candidate
	n.currentTerm++
	term := n.currentTerm
	n.votedFor = n.cfg.ID
	n.leaderID = -1
	n.resetElectionTimerLocked()

	lastIdx, lastTerm := n.lastLogInfoLocked()
	n.votes = 1
	n.logf("election timeout -> CANDIDATE, term %d, asking for votes (need %d from %d)", term, total/2+1, total)

	// if n.votes*2 > total {
	// 	n.becomeLeaderLocked()
	// 	n.mu.Unlock()
	// 	return
	// }
	n.mu.Unlock() // какой смысл в этои

	args := msgs.RequestVoteArgs{
		Term:         term,
		CandidateID:  n.cfg.ID,
		LastLogIndex: lastIdx,
		LastLogTerm:  lastTerm,
	}

	for id, addr := range n.cfg.Peers {
		go func(id int, addr string) {
			var reply msgs.RequestVoteReply
			if err := n.call(addr, "/raft/request-vote", args, &reply); err != nil {
				if n.cfg.Verbose {
					n.logf("node %d id unavailable for RequestVote: %v", id, err)
				}
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			if n.paused || n.state != Candidate || n.currentTerm != term {
				return
			}

			if reply.Term > term {
				n.logf("node %d answered with newer term %d -> FOLLOWER", id, reply.Term)
				n.becomeFollowerLocked(reply.Term)
				return
			}

			if reply.VoteGranted {
				n.votes++
				n.logf("got voice from node %d (%d/%d)", id, n.votes, total)
				if n.votes*2 > total {
					n.becomeLeaderLocked()
				}
			}
		}(id, addr)
	}
}

func (n *Node) heartbeatLoop(term int) {
	t := time.NewTicker(n.cfg.HeartbeatInterval)
	defer t.Stop()

	for {
		if !n.sendHeartbeats(term) {
			return
		}
		select {
		case <-n.stop:
			return
		case <-t.C:
		}
	}
}

// sendHeartbeats returns false, if node isn't leader in this term anymore.
func (n *Node) sendHeartbeats(term int) bool {
	n.mu.Lock()
	if n.paused || n.state != Leader || n.currentTerm != term {
		n.mu.Unlock()
		return false
	}

	// CheckQuorum: leader steps down if it hasn't heard from a majority of the cluster
	// during the min election timeout
	total := len(n.cfg.Peers) + 1
	if reachable := n.reachableLocked(); reachable*2 <= total {
		n.logf("LEADER lost contact with the majority (reachable %d of %d, need %d) -> FOLLOWER; "+
			"leader election is unavailable until quorum is restored", reachable, total, total/2+1)
		n.becomeFollowerLocked(term)
		n.leaderID = -1
		n.mu.Unlock()
		return false
	}

	lastIdx, lastTerm := n.lastLogInfoLocked()
	args := msgs.AppendEntriesArgs{
		Term: term, LeaderID: n.cfg.ID,
		PrevLogIndex: lastIdx, PrevLogTerm: lastTerm,
		LeaderCommit: n.commitIndex,
	}

	n.mu.Unlock()

	if n.cfg.Verbose {
		n.logf("send heartbeat (term %d)", term)
	}

	for id, addr := range n.cfg.Peers {
		go func(id int, addr string) {
			var reply msgs.AppendEntriesReply
			if err := n.call(addr, "/raft/append-entries", args, &reply); err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			if reply.Term > n.currentTerm {
				n.logf("node %d has bigger term %d -> LEADER transforms to FOLLOWER", id, reply.Term)
				n.becomeFollowerLocked(reply.Term)
				n.leaderID = -1
			}

			if n.state == Leader && n.currentTerm == term {
				n.lastAck[id] = time.Now()
			}
		}(id, addr)
	}

	return true
}

// reachableLocked counts nodes (including the leader itself) which answered
// during the min election timeout.
func (n *Node) reachableLocked() int {
	cnt := 1
	for _, t := range n.lastAck {
		if time.Since(t) < n.cfg.ElectionTimeoutMin {
			cnt++
		}
	}
	return cnt
}

func (n *Node) RequestVote(a msgs.RequestVoteArgs) msgs.RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if a.Term > n.currentTerm {
		n.logf("saw newer term %d (from node %d) -> FOLLOWER", a.Term, a.CandidateID)
		n.becomeFollowerLocked(a.Term)
		n.leaderID = -1
	}
	reply := msgs.RequestVoteReply{Term: n.currentTerm}

	// Give vote if: term has not become outdated, haven't voted for someone else yet,
	// and the candidate's log is no less relevant than ours
	lastIdx, lastTerm := n.lastLogInfoLocked()
	upToDate := a.LastLogTerm > lastTerm || (a.LastLogTerm == lastTerm && a.LastLogIndex >= lastIdx)

	if a.Term == n.currentTerm && (n.votedFor == -1 || n.votedFor == a.CandidateID) && upToDate {
		n.votedFor = a.CandidateID
		n.resetElectionTimerLocked()
		reply.VoteGranted = true
		n.logf("gave vote to node %d in term %d", a.CandidateID, a.Term)
	} else {
		n.logf("rejects node %d (it's term %d, mine term %d, voted for %d)",
			a.CandidateID, a.Term, n.currentTerm, n.votedFor)
	}
	return reply
}

func (n *Node) AppendEntries(a msgs.AppendEntriesArgs) msgs.AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if a.Term > n.currentTerm {
		n.logf("saw newer term %d from leader %d -> FOLLOWER", a.Term, a.LeaderID)
		n.becomeFollowerLocked(a.Term)
	}

	reply := msgs.AppendEntriesReply{
		Term: n.currentTerm,
	}

	if a.Term < n.currentTerm { // outdated leader
		return reply
	}

	// MSG from current leader: set it && drop election timer
	if n.leaderID != a.LeaderID || n.state != Follower {
		n.logf("set node %d as leader of term %d", a.LeaderID, a.Term)
	}

	n.leaderID = a.LeaderID
	n.noLeaderRounds = 0
	n.becomeFollowerLocked(a.Term)

	if n.cfg.Verbose {
		n.logf("got heartbeat from leader %d (term %d)", a.LeaderID, a.Term)
	}

	if a.PrevLogIndex >= len(n.log) || n.log[a.PrevLogIndex].Term != a.PrevLogTerm {
		return reply
	}

	var (
		idx = a.PrevLogIndex + 1
		i   = 0
	)

	for ; i < len(a.Entries) && idx+i < len(n.log); i++ {
		if n.log[idx+i].Term != a.Entries[i].Term {
			n.log = n.log[:idx+i]
			break
		}
	}
	n.log = append(n.log, a.Entries[i:]...)

	if a.LeaderCommit > n.commitIndex {
		n.commitIndex = min(a.LeaderCommit, a.PrevLogIndex+len(a.Entries))
	}

	reply.Success = true
	return reply
}

// Pause fails node. Returns false if the node has been paused already.
func (n *Node) Pause() bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.paused {
		n.logf("repeated pause ignored: node is already paused")
		return false
	}

	n.paused = true
	n.state = Follower
	n.leaderID = -1
	n.logf("!!! FAIL SIMULATION: node is paused (dsnt answer RPC)")
	return true
}

// Resume recovers node. Returns false if the node wasn't paused.
func (n *Node) Resume() bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	if !n.paused {
		n.logf("repeated resume ignored: node is not paused")
		return false
	}

	n.paused = false
	n.state = Follower
	n.resetElectionTimerLocked()
	n.logf("!!! node is recovered, works as FOLLOWER (term %d)", n.currentTerm)
	return true
}

func (n *Node) IsPaused() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.paused
}

func (n *Node) Status() msgs.Status {
	n.mu.Lock()
	defer n.mu.Unlock()

	s := msgs.Status{
		ID:          n.cfg.ID,
		Addr:        n.cfg.Addr,
		State:       n.state.String(),
		Term:        n.currentTerm,
		CommitIndex: n.commitIndex,
		LogLength:   len(n.log) - 1,
		Paused:      n.paused,
		UptimeSec:   int(time.Since(n.startedAt).Seconds()),
	}
	if n.paused {
		s.State = "Stopped"
	}

	if n.leaderID != -1 {
		v := n.leaderID
		s.LeaderID = &v
	}

	if n.votedFor != -1 {
		v := n.votedFor
		s.VotedFor = &v
	}

	for id := range n.cfg.Peers {
		s.Peers = append(s.Peers, id)
	}
	sort.Ints(s.Peers)

	if !n.paused && n.state != Leader {
		ms := time.Until(n.electionDeadline).Milliseconds()
		ms = max(ms, 0)
		s.ElectionTimeout = &ms
	}
	return s
}

// ClusterStatus asks all nodes by /status and collects statistics.
func (n *Node) ClusterStatus() msgs.ClusterStatus {
	type item struct {
		id   int
		addr string
	}

	items := []item{{n.cfg.ID, n.cfg.Addr}}
	for id, addr := range n.cfg.Peers {
		items = append(items, item{id, addr})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].id < items[j].id })

	var wg sync.WaitGroup
	nodes := make([]msgs.ClusterNode, len(items))

	for i, it := range items {
		wg.Add(1)

		go func(i int, it item) {
			defer wg.Done()
			nodes[i] = msgs.ClusterNode{ID: it.id, Addr: it.addr}
			if it.id == n.cfg.ID {
				st := n.Status()
				nodes[i].Reachable, nodes[i].Status = true, &st
				return
			}

			resp, err := n.client.Get("http://" + it.addr + "/status")
			if err != nil {
				return
			}

			defer resp.Body.Close()

			var st msgs.Status
			if json.NewDecoder(resp.Body).Decode(&st) == nil {
				nodes[i].Reachable, nodes[i].Status = true, &st
			}
		}(i, it)
	}

	wg.Wait()

	cs := msgs.ClusterStatus{Quorum: len(items)/2 + 1, Nodes: nodes}
	for _, nd := range nodes {
		if nd.Status != nil && !nd.Status.Paused {
			cs.Alive++
		}
	}
	cs.HasQuorum = cs.Alive >= cs.Quorum

	if !cs.HasQuorum {
		cs.Message = fmt.Sprintf("no quorum: %d of %d nodes alive, need %d; "+
			"leader election is unavailable until quorum is restored", cs.Alive, len(items), cs.Quorum)
		return cs
	}

	best := -1
	for _, nd := range nodes {
		if nd.Status != nil && nd.Status.State == "Leader" && nd.Status.Term > best {
			id := nd.ID
			cs.Leader, best = &id, nd.Status.Term
		}
	}
	if cs.Leader == nil {
		cs.Message = "quorum is available, no leader at the moment: election in progress"
	}
	return cs
}

func (n *Node) call(addr, path string, req, resp any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}

	r, err := n.client.Post("http://"+addr+path, "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer r.Body.Close()

	if r.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", r.StatusCode)
	}
	return json.NewDecoder(r.Body).Decode(resp)
}
