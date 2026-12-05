package raft

import (
	"errors"
	"fmt"
	"io"
	"log"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Bazhenator/raft/internal/config"
	"github.com/Bazhenator/raft/internal/models"
	"github.com/Bazhenator/raft/internal/statemachine"
	"github.com/Bazhenator/raft/internal/storage"
)

// memTransport delivers RPCs between nodes of one process without HTTP
// and counts AppendEntries calls.
type memTransport struct {
	mu      sync.Mutex
	nodes   map[string]*Node
	appends atomic.Int64
}

func (t *memTransport) node(addr string) (*Node, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	n, ok := t.nodes[addr]
	if !ok {
		return nil, errors.New("unknown node")
	}
	return n, nil
}

func (t *memTransport) RequestVote(addr string, a models.RequestVoteArgs) (models.RequestVoteReply, error) {
	n, err := t.node(addr)
	if err != nil {
		return models.RequestVoteReply{}, err
	}
	return n.RequestVote(a)
}

func (t *memTransport) AppendEntries(addr string, a models.AppendEntriesArgs) (models.AppendEntriesReply, error) {
	n, err := t.node(addr)
	if err != nil {
		return models.AppendEntriesReply{}, err
	}
	t.appends.Add(1)
	return n.AppendEntries(a)
}

func (t *memTransport) Status(addr string) (models.Status, error) {
	n, err := t.node(addr)
	if err != nil {
		return models.Status{}, err
	}
	return n.Status(), nil
}

var testTiming = config.Timing{
	HeartbeatInterval:  100 * time.Millisecond,
	ElectionTimeoutMin: 400 * time.Millisecond,
	ElectionTimeoutMax: 700 * time.Millisecond,
}

func startCluster(t *testing.T, size int) ([]*Node, *memTransport) {
	t.Helper()
	tr := &memTransport{nodes: map[string]*Node{}}
	cluster := config.LocalCluster(size, 9000)
	nodes := make([]*Node, 0, size)
	for id := 1; id <= size; id++ {
		cfg, err := cluster.NodeConfig(id, testTiming, false)
		if err != nil {
			t.Fatal(err)
		}
		n := NewNode(cfg, storage.NewMemory(), statemachine.NewKV(), tr, log.New(io.Discard, "", 0))
		tr.nodes[cfg.Addr] = n
		nodes = append(nodes, n)
	}
	for _, n := range nodes {
		n.Start()
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			n.Stop()
		}
	})
	return nodes, tr
}

func waitLeader(t *testing.T, nodes []*Node) *Node {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			if n.Status().State == Leader.String() {
				return n
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no leader elected")
	return nil
}

// Commands from the client are committed by majority and applied on every node.
func TestReplicationThreeNodes(t *testing.T) {
	nodes, _ := startCluster(t, 3)
	leader := waitLeader(t, nodes)

	for i := 0; i < 3; i++ {
		resp, err := leader.Submit(fmt.Sprintf("SET k%d v%d", i, i))
		if err != nil || !resp.Committed || resp.Result != "OK" {
			t.Fatalf("submit %d: resp=%+v err=%v", i, resp, err)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		ok := true
		for _, n := range nodes {
			if n.StateMachine()["k2"] != "v2" {
				ok = false
			}
		}
		if ok {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("entries were not applied on all nodes")
}

// Lazy replication: client requests do not wake the replication loop.
// 30 concurrent commands must not cause more AppendEntries than the ticker does by itself.
func TestClientDoesNotTriggerReplication(t *testing.T) {
	nodes, tr := startCluster(t, 3)
	leader := waitLeader(t, nodes)
	peers := int64(len(nodes) - 1)

	const cmds = 30
	start := time.Now()
	tr.appends.Store(0)

	var wg sync.WaitGroup
	var committed atomic.Int64
	for i := 0; i < cmds; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if resp, err := leader.Submit(fmt.Sprintf("SET c%d %d", i, i)); err == nil && resp.Committed {
				committed.Add(1)
			}
		}(i)
	}
	wg.Wait()

	elapsed := time.Since(start)
	sent := tr.appends.Load()
	ticks := int64(elapsed/testTiming.HeartbeatInterval) + 2
	t.Logf("%d commands committed in %s with %d AppendEntries (ticker allows up to %d)", committed.Load(), elapsed, sent, ticks*peers)

	if committed.Load() != cmds {
		t.Fatalf("committed %d of %d commands", committed.Load(), cmds)
	}
	if sent > ticks*peers {
		t.Fatalf("client requests woke replication: %d AppendEntries in %s, ticker alone sends at most %d", sent, elapsed, ticks*peers)
	}
	// The client waits for the next tick: it can't get an answer instantly.
	if elapsed < 5*time.Millisecond {
		t.Fatalf("commands committed in %s: replication was not lazy", elapsed)
	}
}

// A one-node cluster has nobody to reply, so the loop itself must commit (Submit no longer does).
func TestOneNodeClusterCommitsViaLoop(t *testing.T) {
	nodes, _ := startCluster(t, 1)
	leader := waitLeader(t, nodes)

	resp, err := leader.Submit("SET x 1")
	if err != nil || !resp.Committed || resp.Result != "OK" {
		t.Fatalf("one-node cluster must still commit via its loop: resp=%+v err=%v", resp, err)
	}
}
