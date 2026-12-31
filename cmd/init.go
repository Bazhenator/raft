package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"sort"
	"time"

	"github.com/Bazhenator/raft/internal/config"
	"github.com/Bazhenator/raft/internal/raft"
	"github.com/Bazhenator/raft/internal/service"
	"github.com/Bazhenator/raft/internal/statemachine"
	"github.com/Bazhenator/raft/internal/storage"
	"github.com/Bazhenator/raft/internal/transport/httptransport"
)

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
	bind     string
	public   config.Cluster // -advertise
	timing   config.Timing
}

// peerCheckInterval is how often a node checks its connections to the other nodes.
const peerCheckInterval = 500 * time.Millisecond

// app is one running node: logic + its HTTP server.
type app struct {
	node   *raft.Node
	server *httptransport.Server
	client *httptransport.Client
	peers  map[int]string
}

func mustParseFlags() flags {
	var f flags
	flag.IntVar(&f.id, "id", 0, "node's id (separate processes mode)")
	flag.StringVar(&f.cluster, "cluster", "", "all nodes: 1=127.0.0.1:8001,2=127.0.0.1:8002,...")
	flag.IntVar(&f.local, "local", 0, "starting N nodes in single process (for demo)")
	flag.IntVar(&f.basePort, "base-port", 8001, "first port for -local")
	flag.DurationVar(&f.timing.HeartbeatInterval, "heartbeat", 25*time.Millisecond, "leader's heartbeat")
	flag.DurationVar(&f.timing.ElectionTimeoutMin, "election-min", 1000*time.Millisecond, "min election timeout")
	flag.DurationVar(&f.timing.ElectionTimeoutMax, "election-max", 2000*time.Millisecond, "max election timeout")
	flag.BoolVar(&f.verbose, "verbose", false, "each heartbeat logging")
	flag.StringVar(&f.bind, "bind", "", "host to listen on instead of the node's own; 0.0.0.0 opens the nodes to the local network (demo)")
	advertise := flag.String("advertise", "", "addresses clients see, if the nodes are behind a proxy: 1=10.0.0.5:9001,2=10.0.0.5:9002,... (used in 307 redirects)")
	flag.Parse()

	public, err := config.ParseCluster(*advertise)
	if err != nil {
		log.Fatalf("-advertise: %v", err)
	}
	f.public = public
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
	// Half of the election timeout: enough for a slow network (a proxy, Wi-Fi), and a lost
	// request is still repeated before the peer starts an election.
	client := httptransport.NewClient(f.timing.ElectionTimeoutMin / 2)

	apps := make([]app, 0, len(ids))
	for _, id := range ids {
		cfg, err := cluster.NodeConfig(id, f.timing, f.verbose)
		if err != nil {
			log.Fatalf("Failed to start node %d: %v", id, err)
		}

		logger := log.New(os.Stdout, fmt.Sprintf("[node %d] ", id), log.Ltime|log.Lmicroseconds)
		// Layers: storage + state machine (data) -> raft (consensus) -> service (client API) -> HTTP
		kv := statemachine.NewKV()
		node := raft.NewNode(cfg, storage.NewMemory(), kv, client, logger)
		hashtable := service.NewHashtable(node, kv)
		server := httptransport.NewServer(httptransport.ServerConfig{
			ID:     id,
			Listen: listenAddr(cfg.Addr, f.bind),
			Nodes:  cluster,

			Advertise: f.public,
		}, node, hashtable, logger)

		if err := server.Start(); err != nil {
			log.Fatalf("Failed to start node %d: %v", id, err)
		}
		apps = append(apps, app{node: node, server: server, client: client, peers: cfg.Peers})
	}
	return apps
}

// listenAddr replaces the host of addr with bind (keeps the port). Peers still talk
// to each other by the addresses from -cluster / -local.
func listenAddr(addr, bind string) string {
	if bind == "" {
		return addr
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		log.Fatalf("bad address %q: %v", addr, err)
	}
	return net.JoinHostPort(bind, port)
}

// lanIPs returns this machine's IPv4 addresses in local networks (192.168.x.x, 10.x.x.x, ...),
// or any other non-loopback ones if there are none.
func lanIPs() []string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil
	}
	var private, other []string
	for _, a := range addrs {
		ipn, ok := a.(*net.IPNet)
		if !ok || ipn.IP.To4() == nil || ipn.IP.IsLoopback() || ipn.IP.IsLinkLocalUnicast() {
			continue
		}
		if ipn.IP.IsPrivate() {
			private = append(private, ipn.IP.String())
		} else {
			other = append(other, ipn.IP.String())
		}
	}
	if len(private) > 0 {
		return private
	}
	return other
}

func printBanner(cluster config.Cluster, ids []int, f flags) {
	fmt.Printf("=== Raft: cluster from %d nodes, quorum %d ===\n", len(cluster), cluster.Quorum())
	for _, k := range sortedIDs(cluster) {
		fmt.Printf("  node %d -> http://%s/status\n", k, cluster[k])
	}

	first := cluster[ids[0]]
	fmt.Printf("  notes:    curl http://%s/cluster\n", first)
	fmt.Printf("  write:    curl -d '{\"key\":\"x\",\"value\":1}' http://%s/query   (any node)\n", first)
	fmt.Printf("  read:     curl 'http://%s/query?key=x'   (log: /log, raft log: /raft/log, data: /kv)\n", first)
	fmt.Printf("  cas:      curl -L -d '{\"key\":\"x\",\"expected\":1,\"new\":2}' http://%s/cas\n", first)
	fmt.Printf("  lease:    curl -L -d '{\"key\":\"job\",\"owner_id\":\"t-1\",\"ttl\":30}' http://%s/lock   (/release, debug: /leases)\n", first)
	fmt.Printf("  «failing»: curl -X POST http://%s/admin/pause   (continuing: /admin/resume)\n", first)
	fmt.Printf("  swagger:  http://%s/docs\n", first)

	if f.bind == "0.0.0.0" || f.bind == "::" {
		_, port, _ := net.SplitHostPort(first)
		fmt.Println("  from other devices in the same network (Wi-Fi):")
		for _, ip := range lanIPs() {
			fmt.Printf("            http://%s/docs\n", net.JoinHostPort(ip, port))
		}
	} else {
		fmt.Println("  (only this computer; add -bind 0.0.0.0 to open Swagger to the local network)")
	}
	fmt.Println()
}

func sortedIDs(cluster config.Cluster) []int {
	ids := make([]int, 0, len(cluster))
	for id := range cluster {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	return ids
}
