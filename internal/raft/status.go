package raft

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/Bazhenator/raft/internal/models"
	"github.com/Bazhenator/raft/internal/storage"
)

// Status returns this node's state for GET /status.
func (n *Node) Status() models.Status {
	n.mu.Lock()
	defer n.mu.Unlock()

	s := models.Status{
		ID:          n.cfg.ID,
		Addr:        n.cfg.Addr,
		State:       n.state.String(),
		Term:        n.store.CurrentTerm(),
		CommitIndex: n.commitIndex,
		LastApplied: n.lastApplied,
		LogLength:   n.store.LastIndex(),
		Paused:      n.paused,
		UptimeSec:   int(time.Since(n.startedAt).Seconds()),
	}
	if n.paused {
		s.State = "Stopped"
	}
	_, s.LastLogTerm = n.store.LastLogInfo()

	if n.leaderID != noLeader {
		v := n.leaderID
		s.LeaderID = &v
	}

	if v := n.store.VotedFor(); v != storage.NoVote {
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

	if !n.paused && n.state == Leader {
		for _, id := range s.Peers {
			s.Replication = append(s.Replication, models.PeerProgress{
				ID: id, NextIndex: n.nextIndex[id], MatchIndex: n.matchIndex[id],
			})
		}
	}

	if e := n.experimentsLocked(); !e.IsDefault() {
		s.Experiments = &e
	}
	return s
}

// Log returns the whole log with commit/apply marks for GET /raft/log (debug view).
func (n *Node) Log() models.LogView {
	n.mu.Lock()
	defer n.mu.Unlock()

	v := models.LogView{CommitIndex: n.commitIndex, LastApplied: n.lastApplied, Entries: []models.LogEntryView{}}
	for i, e := range n.store.EntriesFrom(1) {
		idx := i + 1
		v.Entries = append(v.Entries, models.LogEntryView{
			Index: idx, Term: e.Term, Type: e.Type, Command: e.Command,
			Committed: idx <= n.commitIndex, Applied: idx <= n.lastApplied,
		})
	}
	return v
}

// LogEntries returns a copy of this node's whole log (index 1..last), committed or not.
func (n *Node) LogEntries() []models.LogEntry {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.store.EntriesFrom(1)
}

// ClusterStatus asks all nodes for their status and collects statistics.
func (n *Node) ClusterStatus() models.ClusterStatus {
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
	nodes := make([]models.ClusterNode, len(items))

	for i, it := range items {
		wg.Add(1)

		go func(i int, it item) {
			defer wg.Done()
			nodes[i] = models.ClusterNode{ID: it.id, Addr: it.addr}
			if it.id == n.cfg.ID {
				st := n.Status()
				nodes[i].Reachable, nodes[i].Status = true, &st
				return
			}

			if st, err := n.transport.Status(it.addr); err == nil {
				nodes[i].Reachable, nodes[i].Status = true, &st
			}
		}(i, it)
	}

	wg.Wait()

	cs := models.ClusterStatus{Quorum: len(items)/2 + 1, Nodes: nodes}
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
		if nd.Status != nil && nd.Status.State == Leader.String() && nd.Status.Term > best {
			id := nd.ID
			cs.Leader, best = &id, nd.Status.Term
		}
	}
	if cs.Leader == nil {
		cs.Message = "quorum is available, no leader at the moment: election in progress"
	}
	return cs
}
