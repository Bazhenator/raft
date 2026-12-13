// Package config describes a node's configuration and how the cluster
// membership is built from command-line input.
package config

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Timing holds the Raft timeouts shared by every node of the cluster.
type Timing struct {
	HeartbeatInterval  time.Duration
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
}

// Validate checks broadcastTime << electionTimeout (§5.6).
func (t Timing) Validate() error {
	if t.ElectionTimeoutMax < t.ElectionTimeoutMin || t.ElectionTimeoutMin <= 2*t.HeartbeatInterval {
		return errors.New("need: election-min > 2*heartbeat && election-max >= election-min (broadcastTime << electionTimeout)")
	}
	return nil
}

// Config is the configuration of one Raft node.
type Config struct {
	Timing

	ID      int
	Addr    string
	Peers   map[int]string // every other node of the cluster: id -> host:port
	Verbose bool           // log each heartbeat
}

// Cluster maps node id to its host:port.
type Cluster map[int]string

// Quorum is the majority size: N/2+1.
func (c Cluster) Quorum() int { return len(c)/2 + 1 }

// NodeConfig builds the config of node id: its own address and everyone else as peers.
func (c Cluster) NodeConfig(id int, timing Timing, verbose bool) (Config, error) {
	addr, ok := c[id]
	if !ok {
		return Config{}, fmt.Errorf("id %d is absent in -cluster", id)
	}

	cfg := Config{Timing: timing, ID: id, Addr: addr, Verbose: verbose, Peers: map[int]string{}}
	for pid, paddr := range c {
		if pid != id {
			cfg.Peers[pid] = paddr
		}
	}
	return cfg, nil
}

// LocalCluster builds n nodes on 127.0.0.1 with ports basePort, basePort+1, ...
func LocalCluster(n, basePort int) Cluster {
	c := Cluster{}
	for i := 1; i <= n; i++ {
		c[i] = fmt.Sprintf("127.0.0.1:%d", basePort+i-1)
	}
	return c
}

// ParseCluster parses "1=127.0.0.1:8001,2=127.0.0.1:8002,...".
func ParseCluster(s string) (Cluster, error) {
	res := Cluster{}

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

