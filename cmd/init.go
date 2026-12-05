package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"time"

	"github.com/Bazhenator/raft/internal/config"
	"github.com/Bazhenator/raft/internal/raft"
	"github.com/Bazhenator/raft/internal/statemachine"
	"github.com/Bazhenator/raft/internal/storage"
	"github.com/Bazhenator/raft/internal/transport/httptransport"
)

// rpcTimeout bounds every HTTP call to another node.
const rpcTimeout = 300 * time.Millisecond

const usage = `Usage:
  go run ./cmd -local 5
  go run ./cmd -id 1 -cluster "1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003"`

// flags are the command-line options.
type flags struct {
	id       int
	cluster  string
	local    int
	basePort int
	verbose  bool
	timing   config.Timing
}

// app is one running node: logic + its HTTP server.
type app struct {
	node   *raft.Node
	server *httptransport.Server
}

func mustParseFlags() flags {
	var f flags
	flag.IntVar(&f.id, "id", 0, "node's id (separate processes mode)")
	flag.StringVar(&f.cluster, "cluster", "", "all nodes: 1=127.0.0.1:8001,2=127.0.0.1:8002,...")
	flag.IntVar(&f.local, "local", 0, "starting N nodes in single process (for demo)")
	flag.IntVar(&f.basePort, "base-port", 8001, "first port for -local")
	flag.DurationVar(&f.timing.HeartbeatInterval, "heartbeat", 150*time.Millisecond, "leader's heartbeat")
	flag.DurationVar(&f.timing.ElectionTimeoutMin, "election-min", 900*time.Millisecond, "min election timeout")
	flag.DurationVar(&f.timing.ElectionTimeoutMax, "election-max", 1500*time.Millisecond, "max election timeout")
	flag.BoolVar(&f.verbose, "verbose", false, "each heartbeat logging")
	flag.Parse()

	if err := f.timing.Validate(); err != nil {
		log.Fatal(err)
	}
	return f
}

// mustInitCluster returns the whole cluster and the ids of nodes to run in this process.
func mustInitCluster(f flags) (config.Cluster, []int) {
	switch {
	case f.local > 0:
		cluster := config.LocalCluster(f.local, f.basePort)
		return cluster, sortedIDs(cluster)

	case f.id > 0 && f.cluster != "":
		cluster, err := config.ParseCluster(f.cluster)
		if err != nil {
			log.Fatal(err)
		}
		return cluster, []int{f.id}

	default:
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
		return nil, nil
	}
}

// mustInitApps builds every layer for each node and binds its port.
func mustInitApps(cluster config.Cluster, ids []int, f flags) []app {
	client := httptransport.NewClient(rpcTimeout)

	apps := make([]app, 0, len(ids))
	for _, id := range ids {
		cfg, err := cluster.NodeConfig(id, f.timing, f.verbose)
		if err != nil {
			log.Fatalf("Failed to start node %d: %v", id, err)
		}

		logger := log.New(os.Stdout, fmt.Sprintf("[node %d] ", id), log.Ltime|log.Lmicroseconds)
		node := raft.NewNode(cfg, storage.NewMemory(), statemachine.NewKV(), client, logger)
		server := httptransport.NewServer(cfg.Addr, node, logger)

		if err := server.Start(); err != nil {
			log.Fatalf("Failed to start node %d: %v", id, err)
		}
		apps = append(apps, app{node: node, server: server})
	}
	return apps
}

func printBanner(cluster config.Cluster, ids []int) {
	fmt.Printf("=== Raft: cluster from %d nodes, quorum %d ===\n", len(cluster), cluster.Quorum())
	for _, k := range sortedIDs(cluster) {
		fmt.Printf("  node %d -> http://%s/status\n", k, cluster[k])
	}

	first := cluster[ids[0]]
	fmt.Printf("  notes:    curl http://%s/cluster\n", first)
	fmt.Printf("  command:  curl -d 'SET x 1' http://<leader>/command   (log: /log, data: /kv)\n")
	fmt.Printf("  «failing»: curl -X POST http://%s/admin/pause   (continuing: /admin/resume)\n\n", first)
}

func sortedIDs(cluster config.Cluster) []int {
	ids := make([]int, 0, len(cluster))
	for id := range cluster {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	return ids
}
