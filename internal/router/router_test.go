package router

import (
	"fmt"
	"net"
	"net/rpc"
	"testing"
	"time"

	"sharddb/internal/cluster"
	"sharddb/internal/node"
	raftrpc "sharddb/internal/rpc"
)

// Helper to start a shard with N nodes
func startShard(t *testing.T, shardID int, n int) ([]*node.Node, []net.Listener, []string) {
	nodes := make([]*node.Node, n)
	listeners := make([]net.Listener, n)
	addrs := make([]string, n)
	peers := make([]string, n)

	dir := t.TempDir() // Use a temporary directory for node data

	// 1. Pre-allocate listeners to get addresses
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = l
		addrs[i] = l.Addr().String()
		peers[i] = addrs[i]
	}

	// 2. Start Nodes and RPC servers
	for i := 0; i < n; i++ {
		nodes[i] = node.NewNode(addrs[i], peers, shardID, dir)
		nodes[i].Run()

		server := rpc.NewServer()
		server.Register(nodes[i].GetRaft())
		server.RegisterName("Shard", nodes[i])

		go func(l net.Listener, s *rpc.Server) {
			for {
				conn, err := l.Accept()
				if err != nil {
					return
				}
				go s.ServeConn(conn)
			}
		}(listeners[i], server)
	}

	// Wait for leader election
	time.Sleep(2 * time.Second)

	return nodes, listeners, addrs
}

func cleanupShard(nodes []*node.Node, listeners []net.Listener) {
	for _, n := range nodes {
		n.GetRaft().Stop()
	}
	for _, l := range listeners {
		l.Close()
	}
}

func TestKeyDistribution(t *testing.T) {
	// Setup 2 shards with 1 node each (for speed)
	nodes0, l0, addrs0 := startShard(t, 0, 1)
	defer cleanupShard(nodes0, l0)
	nodes1, l1, addrs1 := startShard(t, 1, 1)
	defer cleanupShard(nodes1, l1)

	cfg := &cluster.Config{
		N: 2,
		Shards: map[int][]string{
			0: addrs0,
			1: addrs1,
		},
	}
	r := NewRouter(cfg)

	// Distribution: 0->Shard0, 1->Shard1 (assuming hash%2)
	// Actually we need to verify where keys go.
	// Let's put 10 keys and check kv stores.

	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("key-%d", i)
		req := &raftrpc.ClientRequest{
			ClientId: "test-client",
			Seq:      i,
			Op:       "PUT",
			Key:      key,
			Value:    "val",
		}
		reply, err := r.Route(req)
		if err != nil || reply.Err != "" {
			t.Fatalf("Route failed for %s: %v %s", key, err, reply.Err)
		}
	}

	// Verify persistence in correct shards
	keys0 := 0
	keys1 := 0

	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("key-%d", i)
		expectedShard := cfg.GetShard(key)

		// Verify via Router GET
		getReq := &raftrpc.ClientRequest{Op: "GET", Key: key, ClientId: "checker", Seq: 100 + i}
		reply, _ := r.Route(getReq)
		if reply.Value != "val" {
			t.Errorf("GET failed for %s", key)
		}

		// Pure Verification: Check direct KV Store
		_, in0 := nodes0[0].GetKVStore().Get(key)
		_, in1 := nodes1[0].GetKVStore().Get(key)

		if expectedShard == 0 {
			if !in0 {
				t.Errorf("Key %s missing from Shard 0", key)
			}
			if in1 {
				t.Errorf("Key %s wrongly present in Shard 1", key)
			}
			keys0++
		} else {
			if !in1 {
				t.Errorf("Key %s missing from Shard 1", key)
			}
			if in0 {
				t.Errorf("Key %s wrongly present in Shard 0", key)
			}
			keys1++
		}
	}

	if keys0 == 0 || keys1 == 0 {
		t.Errorf("Poor distribution: Shard0=%d, Shard1=%d", keys0, keys1)
	}
}

func TestRouterHandlesLeaderFailover(t *testing.T) {
	// Setup Shard 0 with 3 nodes
	nodes, l, addrs := startShard(t, 0, 3)
	defer cleanupShard(nodes, l)

	cfg := &cluster.Config{
		N: 1, // 1 Shard
		Shards: map[int][]string{
			0: addrs,
		},
	}
	r := NewRouter(cfg)

	key := "test-key"
	// 1. Initial PUT
	req := &raftrpc.ClientRequest{ClientId: "c1", Seq: 1, Op: "PUT", Key: key, Value: "v1"}
	if _, err := r.Route(req); err != nil {
		t.Fatal(err)
	}

	// 2. Identify Leader and Kill it
	leaderIdx := -1
	for i, n := range nodes {
		_, _, isLeader := n.GetRaft().Start(raftrpc.ClientRequest{}) // Hack to check status
		// Better way: Check Raft state directly if exposed, or use the one Router found.
		// Since we did a request, Router likely has it in cache.
		if isLeader {
			leaderIdx = i
			break
		}
	}

	if leaderIdx == -1 {
		t.Fatal("No leader found")
	}

	fmt.Printf("Killing leader %s\n", addrs[leaderIdx])
	nodes[leaderIdx].GetRaft().Stop()
	l[leaderIdx].Close() // Close listener to simulate network failure/unreachability

	// 3. Send Request (should failover)
	// Router might try old leader, fail (RPC error), invalidate cache, pick random, find new leader.
	req2 := &raftrpc.ClientRequest{ClientId: "c1", Seq: 2, Op: "PUT", Key: key, Value: "v2"}

	start := time.Now()
	reply, err := r.Route(req2)
	duration := time.Since(start)

	if err != nil || reply.Err != "" {
		t.Fatalf("Route failed after failover: %v %s", err, reply.Err)
	}
	fmt.Printf("Failover recovered in %v\n", duration)
}

func TestShardIsolation(t *testing.T) {
	// Setup Shard 0 (2 nodes) and Shard 1 (2 nodes)
	n0, l0, a0 := startShard(t, 0, 2)
	defer cleanupShard(n0, l0)
	n1, l1, a1 := startShard(t, 1, 2)
	defer cleanupShard(n1, l1)

	cfg := &cluster.Config{
		N: 2,
		Shards: map[int][]string{
			0: a0,
			1: a1,
		},
	}
	r := NewRouter(cfg)

	// Ensure both working
	k0 := "key-shard-0" // hash(k0)%2 == 0 ideally.
	if cfg.GetShard(k0) != 0 {
		k0 = "key-shard-0-alt"
	} // brute force find shard 0 key
	if cfg.GetShard(k0) != 0 {
		k0 = "key-0"
	}

	k1 := "key-shard-1"
	if cfg.GetShard(k1) != 1 {
		k1 = "key-shard-1-alt"
	}
	if cfg.GetShard(k1) != 1 {
		k1 = "key-1"
	}

	// Sanity check keys
	if cfg.GetShard(k0) != 0 || cfg.GetShard(k1) != 1 {
		t.Logf("Warning: keys mapping might be off: %s->%d, %s->%d", k0, cfg.GetShard(k0), k1, cfg.GetShard(k1))
	}

	// 1. Write to both
	if _, err := r.Route(&raftrpc.ClientRequest{Op: "PUT", Key: k0, Value: "v0", ClientId: "c", Seq: 1}); err != nil {
		t.Fatalf("Initial write to Shard 0 failed: %v", err)
	}
	if _, err := r.Route(&raftrpc.ClientRequest{Op: "PUT", Key: k1, Value: "v1", ClientId: "c", Seq: 2}); err != nil {
		t.Fatalf("Initial write to Shard 1 failed: %v", err)
	}

	// 2. Kill ALL replicas of Shard 1
	fmt.Println("Killing Shard 1 completely...")
	cleanupShard(n1, l1) // Stops all nodes in shard 1

	// 3. Shard 0 should still work
	if _, err := r.Route(&raftrpc.ClientRequest{Op: "GET", Key: k0, ClientId: "c", Seq: 3}); err != nil {
		t.Errorf("Shard 0 should be alive but failed: %v", err)
	}

	// 4. Shard 1 should fail fast (ShardUnavailable)
	reply, err := r.Route(&raftrpc.ClientRequest{Op: "GET", Key: k1, ClientId: "c", Seq: 4})
	if err == nil && reply.Err != "ShardUnavailable" {
		t.Errorf("Shard 1 request should fail with ShardUnavailable, got: %v, %s", err, reply.Err)
	}
}
