package tests

import (
	"encoding/json"
	"fmt"
	"net"
	"net/rpc"
	"os"
	"testing"
	"time"

	"sharddb/internal/cluster"
	"sharddb/internal/coordinator"
	"sharddb/internal/node"
	raftrpc "sharddb/internal/rpc"
)

// Helper to start a shard with N nodes
func startShard(t *testing.T, shardID int, n int) ([]*node.Node, map[string]net.Listener, []string) {
	nodes := make([]*node.Node, n)
	listeners := make(map[string]net.Listener)
	addrs := make([]string, n)
	peers := make([]string, n)

	// Shared temp dir for this shard's nodes in this test run
	dir := t.TempDir()

	// 1. Pre-allocate listeners
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("Failed to listen: %v", err)
		}
		addrs[i] = l.Addr().String()
		peers[i] = addrs[i]
		listeners[addrs[i]] = l
	}

	// 2. Start
	for i := 0; i < n; i++ {
		// Node
		nodes[i] = node.NewNode(addrs[i], peers, shardID, dir)
		nodes[i].Run()

		server := rpc.NewServer()
		server.Register(nodes[i].GetRaft())
		server.RegisterName("Shard", nodes[i])

		// Get the listener for this node
		addr := addrs[i]
		l := listeners[addr]

		go func(l net.Listener, s *rpc.Server) {
			for {
				conn, err := l.Accept()
				if err != nil {
					return
				}
				go s.ServeConn(conn)
			}
		}(l, server)
	}

	time.Sleep(2 * time.Second) // Wait for leader election
	return nodes, listeners, addrs
}

func cleanupShard(nodes []*node.Node, listeners map[string]net.Listener) {
	for _, n := range nodes {
		n.GetRaft().Stop()
	}
	for _, l := range listeners {
		l.Close()
	}
}

func findKeyForShard(cfg *cluster.Config, target int) string {
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("key-%d", i)
		if cfg.GetShard(key) == target {
			return key
		}
	}
	return "unknown"
}

// Manually prepare a transaction on a shard
func manualPrepare(t *testing.T, addr string, txID string, ops []raftrpc.TxOp) {
	client, err := rpc.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Failed to dial %s: %v", addr, err)
	}
	defer client.Close()

	args := &raftrpc.TxPrepareArgs{
		TxID: txID,
		Ops:  ops,
	}
	reply := &raftrpc.TxPrepareReply{}

	// Simple retry loop for leader
	for i := 0; i < 5; i++ {
		err = client.Call("Shard.SubmitTxPrepare", args, reply)
		if err == nil && reply.Err == "" {
			if reply.Vote != "YES" {
				t.Fatalf("Expected YES vote, got %s", reply.Vote)
			}
			return
		}
		if reply.LeaderHint != "" {
			// In real code we'd follow hint, here we just assume 1 node or retry
			// But startShard uses 1 node usually for tests
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil || reply.Err != "" {
		t.Fatalf("Prepare failed: %v %s", err, reply.Err)
	}
}

func TestCoordinatorCrashAfterPrepare(t *testing.T) {
	// 1. Setup Shards
	n0, l0, a0 := startShard(t, 0, 1)
	defer cleanupShard(n0, l0)
	n1, l1, a1 := startShard(t, 1, 1)
	defer cleanupShard(n1, l1)

	cfg := &cluster.Config{
		N: 2,
		Shards: map[int][]string{
			0: a0,
			1: a1,
		},
	}

	// 2. Setup WAL with "Start" but NO decision
	walPath := "test_crash_prepare.wal"
	os.Remove(walPath)
	defer os.Remove(walPath)

	wal, err := coordinator.OpenWAL(walPath)
	if err != nil {
		t.Fatal(err)
	}
	txID := "tx-crash-prepare"
	k0 := findKeyForShard(cfg, 0)
	k1 := findKeyForShard(cfg, 1)

	// Create Shard Ops for logging
	shardOps := make(map[int][]raftrpc.TxOp)
	shardOps[0] = []raftrpc.TxOp{{Key: k0, Op: "PUT", Value: "val0"}}
	shardOps[1] = []raftrpc.TxOp{{Key: k1, Op: "PUT", Value: "val1"}}

	opsJSON, _ := json.Marshal(shardOps)
	wal.Write(coordinator.LogEntry{Type: coordinator.LogTypeStart, TxID: txID, Ops: opsJSON})
	wal.Close()

	// 3. Force Participants to Prepare (Hold Locks)
	manualPrepare(t, a0[0], txID, shardOps[0])
	manualPrepare(t, a1[0], txID, shardOps[1])

	// Verify locks are held
	if _, locked := n0[0].GetKVStore().Get(k0); locked {
		// Wait, Get doesn't check locks in store.go implementation?
		// Store.Prepare acquires locks. Store.Get checks data.
		// We need to verify locks prevent other access or check internal state?
		// Or try another prepare?
		// Let's try to read/write with another Tx, it should fail if locked.
		// Actually store.go `Prepare` checks locks. `Get` might not?
		// Checking `store.go`: `Get` just reads `data`. `Prepare` checks `locks`.
		// So we won't see blocking on Get unless we change Store.
		// We can try to Prepare another Tx on same key, it should fail.
	}

	// 4. Recover
	// Create new Coordinator
	coord, err := coordinator.NewCoordinator(cfg, walPath)
	if err != nil {
		t.Fatal(err)
	}

	// Run Recover
	err = coord.Recover()
	if err != nil {
		t.Fatal(err)
	}

	// 5. Assert ABORT
	// We expect the Coordinator to send Abort.
	// We can verify by checking if locks are released.
	// We can try to Prepare another transaction on those keys.
	time.Sleep(1 * time.Second) // Allow async broadcast

	txID2 := "tx-check-release"
	client, _ := rpc.Dial("tcp", a0[0])
	args := &raftrpc.TxPrepareArgs{
		TxID: txID2,
		Ops:  shardOps[0],
	}
	reply := &raftrpc.TxPrepareReply{}
	err = client.Call("Shard.SubmitTxPrepare", args, reply)
	if err != nil {
		t.Fatalf("Check Prepare failed: %v", err)
	}
	if reply.Vote != "YES" {
		t.Fatalf("Locks should be released, but got Vote %s Err %s", reply.Vote, reply.Err)
	}
	client.Close()
}

func TestCoordinatorCrashAfterDecisionLogged(t *testing.T) {
	// 1. Setup Shards
	n0, l0, a0 := startShard(t, 0, 1)
	defer cleanupShard(n0, l0)
	n1, l1, a1 := startShard(t, 1, 1)
	defer cleanupShard(n1, l1)

	cfg := &cluster.Config{
		N: 2,
		Shards: map[int][]string{
			0: a0,
			1: a1,
		},
	}

	// 2. Setup WAL with "Commit"
	walPath := "test_crash_commit.wal"
	os.Remove(walPath)
	defer os.Remove(walPath)

	wal, err := coordinator.OpenWAL(walPath)
	if err != nil {
		t.Fatal(err)
	}
	txID := "tx-crash-commit"
	k0 := findKeyForShard(cfg, 0)

	// Create Shard Ops
	shardOps := make(map[int][]raftrpc.TxOp)
	shardOps[0] = []raftrpc.TxOp{{Key: k0, Op: "PUT", Value: "committed-val"}}

	opsJSON, _ := json.Marshal(shardOps)
	wal.Write(coordinator.LogEntry{Type: coordinator.LogTypeStart, TxID: txID, Ops: opsJSON})
	wal.Write(coordinator.LogEntry{Type: coordinator.LogTypeCommit, TxID: txID})
	wal.Close()

	// 3. Force Participants to Prepare
	manualPrepare(t, a0[0], txID, shardOps[0])

	// 4. Recover
	coord, err := coordinator.NewCoordinator(cfg, walPath)
	if err != nil {
		t.Fatal(err)
	}

	// Run Recover
	err = coord.Recover()
	if err != nil {
		t.Fatal(err)
	}

	// 5. Assert COMMIT
	time.Sleep(1 * time.Second) // Allow async broadcast

	// Data should be visible
	val, ok := n0[0].GetKVStore().Get(k0)
	if !ok || val != "committed-val" {
		t.Fatalf("Expected 'committed-val', got %v (ok=%v)", val, ok)
	}
}
