package jepsen

import (
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"sync"
	"testing"

	"sharddb/internal/cluster"
	"sharddb/internal/node"
)

// Cluster manages a set of nodes for testing.
type Cluster struct {
	mu        sync.Mutex
	config    *cluster.Config
	nodes     map[string]*node.Node
	listeners map[string]net.Listener
	peers     map[int][]string // ShardID -> []Addr

	// State tracking
	killed map[string]bool

	// Logs
	t           *testing.T // Abstract testing.T or similar
	dataDir     string
	numShards   int
	numReplicas int
}

type Logger interface {
	Logf(format string, args ...interface{})
	Fatalf(format string, args ...interface{})
}

func NewCluster(t *testing.T, numShards int, numReplicas int) *Cluster {
	c := &Cluster{
		numShards:   numShards,
		numReplicas: numReplicas,
		nodes:       make(map[string]*node.Node),
		listeners:   make(map[string]net.Listener),
		peers:       make(map[int][]string),
		killed:      make(map[string]bool),
		t:           t,
		dataDir:     t.TempDir(),
	}

	// 1. Pre-allocate Addresses
	shards := make(map[int][]string)
	for i := 0; i < numShards; i++ {
		var addrs []string
		for j := 0; j < numReplicas; j++ {
			// Find free port by listening
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("Failed to listen: %v", err)
			}
			addr := l.Addr().String()
			l.Close() // Close to re-open during Start
			addrs = append(addrs, addr)
		}
		shards[i] = addrs
		c.peers[i] = addrs
	}

	c.config = &cluster.Config{
		N:      numShards,
		Shards: shards,
	}

	return c
}

func (c *Cluster) Start() {
	c.mu.Lock()
	defer c.mu.Unlock()

	for shardID, addrs := range c.peers {
		for _, addr := range addrs {
			c.startNodeLocked(addr, addrs, shardID)
		}
	}
	// Wait for elections
	// time.Sleep(2 * time.Second) // Removed as per diff, but time import is still needed for other parts.
}

func (c *Cluster) startNodeLocked(addr string, peers []string, shardID int) {
	if _, exists := c.nodes[addr]; exists {
		return // Already running
	}

	l, err := net.Listen("tcp", addr)
	if err != nil {
		c.t.Fatalf("Failed to listen on %s: %v", addr, err)
	}

	// Start Node
	n := node.NewNode(addr, peers, shardID, c.dataDir)
	n.Run()

	server := rpc.NewServer()
	server.Register(n.GetRaft())
	server.RegisterName("Shard", n)

	go func(l net.Listener, s *rpc.Server) {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go s.ServeConn(conn)
		}
	}(l, server)

	c.nodes[addr] = n
	c.listeners[addr] = l
	c.killed[addr] = false
	c.t.Logf("[Control] Started Node %s (Shard %d)", addr, shardID)
}

func (c *Cluster) Stop() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for addr := range c.nodes {
		c.stopNodeLocked(addr)
	}
	// Cleanup WALs
	// We might want to keep them for "Revive" tests, but for full teardown we delete.
	// Actually node.NewNode uses predictable filenames. We should cleanup.
	// But let user handle cleanup if they want to inspect.
}

func (c *Cluster) stopNodeLocked(addr string) {
	if n, ok := c.nodes[addr]; ok {
		n.GetRaft().Stop()
		delete(c.nodes, addr)
	}
	if l, ok := c.listeners[addr]; ok {
		l.Close()
		delete(c.listeners, addr)
	}
	c.killed[addr] = true
	c.t.Logf("[Control] Stopped Node %s", addr)
}

// Kill simulates a crash (stops node, keeps disk)
func (c *Cluster) Kill(addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopNodeLocked(addr)
}

// Revive restarts a crashed node
func (c *Cluster) Revive(addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Find shardID and peers
	var shardID int
	var peers []string
	found := false
	for sid, p := range c.peers {
		for _, pAddr := range p {
			if pAddr == addr {
				shardID = sid
				peers = p
				found = true
				break
			}
		}
		if found {
			break
		}
	}

	if !found {
		c.t.Fatalf("Revive: Unknown address %s", addr)
	}

	c.startNodeLocked(addr, peers, shardID)
}

func (c *Cluster) Config() *cluster.Config {
	return c.config
}

func (c *Cluster) RandomNode() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var all []string
	for _, addrs := range c.peers {
		all = append(all, addrs...)
	}
	return all[rand.Intn(len(all))]
}

func (c *Cluster) CleanupWALs() {
	// Delete all wal and raft json files
	files, _ := os.ReadDir(".")
	for _, f := range files {
		if (len(f.Name()) > 5 && f.Name()[len(f.Name())-5:] == ".json") ||
			(len(f.Name()) > 4 && f.Name()[len(f.Name())-4:] == ".wal") {
			os.Remove(f.Name())
		}
	}
}
