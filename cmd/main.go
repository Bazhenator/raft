package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Bazhenator/raft/internal/system"
)

// parseCluster parses cluster's string.
func parseCluster(s string) (map[int]string, error) {
	res := map[int]string{}

	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}

		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("invalid element %q, waiting for id=host:port", part)
		}
		id, err := strconv.Atoi(kv[0])
		if err != nil {
			return nil, fmt.Errorf("invalid id %q", kv[0])
		}
		res[id] = kv[1]
	}
	return res, nil
}

// initNode creates node's config, node itself and returns node and it's server.
func initNode(id int, cluster map[int]string, base system.Config) (*system.Node, *http.Server, error) {
	addr, ok := cluster[id]
	if !ok {
		return nil, nil, fmt.Errorf("id %d is absent in -cluster", id)
	}

	cfg := base
	cfg.ID, cfg.Addr = id, addr
	cfg.Peers = map[int]string{}
	for pid, paddr := range cluster {
		if pid != id {
			cfg.Peers[pid] = paddr
		}
	}

	logger := log.New(os.Stdout, fmt.Sprintf("[node %d] ", id), log.Ltime|log.Lmicroseconds)
	node := system.NewNode(cfg, logger)

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, nil, err
	}

	srv := &http.Server{Handler: node.Handler()}
	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Printf("Node's HTTP server %d: %v", id, err)
		}
	}()
	return node, srv, nil
}

func main() {
	var (
		id       = flag.Int("id", 0, "node's id (separate processes mode)")
		clusterS = flag.String("cluster", "", "all nodes: 1=127.0.0.1:8001,2=127.0.0.1:8002,...")
		local    = flag.Int("local", 0, "starting N nodes in single process (for demo)")
		basePort = flag.Int("base-port", 8001, "first port for -local")
		hb       = flag.Duration("heartbeat", 150*time.Millisecond, "leader's heartbeat")
		elMin    = flag.Duration("election-min", 900*time.Millisecond, "min election timeout")
		elMax    = flag.Duration("election-max", 1500*time.Millisecond, "max election timeout")
		verbose  = flag.Bool("verbose", false, "each heartbeat logging")
	)
	flag.Parse()

	base := system.Config{
		HeartbeatInterval:  *hb,
		ElectionTimeoutMin: *elMin,
		ElectionTimeoutMax: *elMax,
		Verbose:            *verbose,
	}
	if base.ElectionTimeoutMax < base.ElectionTimeoutMin || base.ElectionTimeoutMin <= 2*base.HeartbeatInterval {
		log.Fatal("need: election-min > 2*heartbeat && election-max >= election-min (broadcastTime << electionTimeout)")
	}

	var (
		cluster = map[int]string{}
		ids     []int
	)

	switch {
	case *local > 0:
		for i := 1; i <= *local; i++ {
			cluster[i] = fmt.Sprintf("127.0.0.1:%d", *basePort+i-1)
			ids = append(ids, i)
		}
	case *id > 0 && *clusterS != "":
		var err error
		if cluster, err = parseCluster(*clusterS); err != nil {
			log.Fatal(err)
		}
		ids = []int{*id}
	default:
		fmt.Fprintln(os.Stderr, "Usage:\n  go run . -local 5\n  go run . -id 1 -cluster \"1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003\"")
		os.Exit(2)
	}

	var (
		nodes   []*system.Node
		servers []*http.Server
	)

	for _, nid := range ids {
		node, srv, err := initNode(nid, cluster, base)
		if err != nil {
			log.Fatalf("Failed to start node %d: %v", nid, err)
		}
		nodes, servers = append(nodes, node), append(servers, srv)
	}

	var all []int
	for k := range cluster {
		all = append(all, k)
	}
	sort.Ints(all)
	fmt.Printf("=== Raft: cluster from %d nodes, quorum %d ===\n", len(cluster), len(cluster)/2+1)
	for _, k := range all {
		fmt.Printf("  node %d -> http://%s/status\n", k, cluster[k])
	}
	
	fmt.Printf("  notes:    curl http://%s/cluster\n", cluster[ids[0]])
	fmt.Printf("  «failing»: curl -X POST http://%s/admin/pause   (continuing: /admin/resume)\n\n", cluster[ids[0]])

	for _, n := range nodes {
		n.Start()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	fmt.Println("\nraft stopped...")
	for _, n := range nodes {
		n.Stop()
	}
	
	sctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	
	for _, s := range servers {
		_ = s.Shutdown(sctx)
	}
}
