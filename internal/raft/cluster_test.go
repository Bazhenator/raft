package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"strconv"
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
	HeartbeatInterval:  10 * time.Millisecond,
	ElectionTimeoutMin: 40 * time.Millisecond,
	ElectionTimeoutMax: 70 * time.Millisecond,
}

func put(key, value string) []byte {
	cmd, err := statemachine.EncodePut(key, json.RawMessage(strconv.Quote(value)))
	if err != nil {
		panic(err)
	}
	return cmd
}

func startCluster(t *testing.T, size int) ([]*Node, *memTransport, []*statemachine.KV) {
	t.Helper()
	tr := &memTransport{nodes: map[string]*Node{}}
	cluster := config.LocalCluster(size, 9000)
	nodes := make([]*Node, 0, size)
	kvs := make([]*statemachine.KV, 0, size)
	for id := 1; id <= size; id++ {
		cfg, err := cluster.NodeConfig(id, testTiming, false)
		if err != nil {
			t.Fatal(err)
		}
		kv := statemachine.NewKV()
		n := NewNode(cfg, storage.NewMemory(), kv, tr, log.New(io.Discard, "", 0))
		kvs = append(kvs, kv)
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
	return nodes, tr, kvs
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
	nodes, _, kvs := startCluster(t, 3)
	leader := waitLeader(t, nodes)

	for i := 0; i < 3; i++ {
		if _, _, err := leader.Submit(put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))); err != nil {
			t.Fatalf("submit %d: %v", i, err)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		ok := true
		for _, kv := range kvs {
			if v, _ := kv.Get("k2"); string(v) != `"v2"` {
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
	nodes, tr, _ := startCluster(t, 3)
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
			if _, _, err := leader.Submit(put(fmt.Sprintf("c%d", i), "x")); err == nil {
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
	nodes, _, kvs := startCluster(t, 1)
	leader := waitLeader(t, nodes)

	if _, _, err := leader.Submit(put("x", "1")); err != nil {
		t.Fatalf("one-node cluster must still commit via its loop: %v", err)
	}
	if err := leader.ReadIndex(); err != nil {
		t.Fatalf("read in one-node cluster: %v", err)
	}
	if v, _ := kvs[0].Get("x"); string(v) != `"1"` {
		t.Fatalf("x = %s", v)
	}
}

// A new leader appends a no-op: it commits entries of previous terms (§5.4.2)
// without any client command.
func TestLeaderAppendsNoOp(t *testing.T) {
	nodes, _, _ := startCluster(t, 3)
	leader := waitLeader(t, nodes)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		v := leader.Log()
		if len(v.Entries) > 0 && v.Entries[0].Type == models.EntryNoOp && v.CommitIndex >= 1 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no committed no-op at index 1: %+v", leader.Log())
}

// ReadIndex sees a completed write and fails on a follower.
func TestReadIndex(t *testing.T) {
	nodes, _, kvs := startCluster(t, 3)
	leader := waitLeader(t, nodes)

	if _, _, err := leader.Submit(put("r", "42")); err != nil {
		t.Fatal(err)
	}
	if err := leader.ReadIndex(); err != nil {
		t.Fatalf("read on leader: %v", err)
	}
	for i, n := range nodes {
		if n == leader {
			if v, _ := kvs[i].Get("r"); string(v) != `"42"` {
				t.Fatalf("leader reads %s", v)
			}
			continue
		}
		var nl *NotLeaderError
		if err := n.ReadIndex(); !errors.As(err, &nl) {
			t.Fatalf("read on follower: want NotLeaderError, got %v", err)
		}
	}
}

// A leader cut off from the majority must not serve reads: it could be stale.
func TestReadIndexNeedsMajority(t *testing.T) {
	nodes, _, _ := startCluster(t, 3)
	leader := waitLeader(t, nodes)
	if _, _, err := leader.Submit(put("a", "1")); err != nil {
		t.Fatal(err)
	}
	for id := range leader.cfg.Peers {
		if err := leader.Block(id); err != nil {
			t.Fatal(err)
		}
	}

	err := leader.ReadIndex()
	var nl *NotLeaderError
	if err == nil || !(errors.Is(err, ErrTimeout) || errors.As(err, &nl)) {
		t.Fatalf("isolated leader served a read: err=%v", err)
	}
}

// Submit gives back what the state machine returned; Ready says when a new leader
// has applied an entry of its term.
func TestSubmitResultAndReady(t *testing.T) {
	nodes, _, _ := startCluster(t, 3)
	leader := waitLeader(t, nodes)

	deadline := time.Now().Add(3 * time.Second)
	for leader.Ready() != nil {
		if time.Now().After(deadline) {
			t.Fatalf("leader not ready: %v", leader.Ready())
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, n := range nodes {
		var nl *NotLeaderError
		if n != leader && !errors.As(n.Ready(), &nl) {
			t.Fatalf("follower Ready: %v", n.Ready())
		}
	}

	cas, _ := statemachine.EncodeCAS("nope", json.RawMessage(`null`), json.RawMessage(`1`))
	idx, res, err := leader.Submit(cas)
	if err != nil || res != statemachine.NotFound || idx == 0 {
		t.Fatalf("cas on a missing key: idx %d, result %v, err %v", idx, res, err)
	}
	_, res, err = leader.Submit(put("k", "v"))
	if err != nil || res != statemachine.OK {
		t.Fatalf("put: %v %v", res, err)
	}
}

// The log is in memory only, so a restarted node comes back empty. The leader must
// notice it (the follower rejects below its old matchIndex) and send the whole log again.
func TestRestartedFollowerCatchesUp(t *testing.T) {
	nodes, tr, _ := startCluster(t, 3)
	leader := waitLeader(t, nodes)
	for i := 0; i < 5; i++ {
		if _, _, err := leader.Submit(put(fmt.Sprintf("k%d", i), "v")); err != nil {
			t.Fatal(err)
		}
	}

	var f *Node
	for _, n := range nodes {
		if n != leader {
			f = n
			break
		}
	}
	for round := 0; round < 2; round++ { // twice: the second restart used to get stuck
		f.Stop()
		fresh := NewNode(f.cfg, storage.NewMemory(), statemachine.NewKV(), tr, log.New(io.Discard, "", 0))
		tr.mu.Lock()
		tr.nodes[f.cfg.Addr] = fresh
		tr.mu.Unlock()
		fresh.Start()
		t.Cleanup(fresh.Stop)
		f = fresh

		if _, _, err := leader.Submit(put(fmt.Sprintf("after%d", round), "v")); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(3 * time.Second)
		for f.Status().LogLength != leader.Status().LogLength {
			if time.Now().After(deadline) {
				t.Fatalf("round %d: restarted node has %d entries, leader %d", round, f.Status().LogLength, leader.Status().LogLength)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}
