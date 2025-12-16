package coordinator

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

// Helper to start a shard with N nodes (Copied/Adapted from router_test)
func startShard(t *testing.T, shardID int, peers []string) ([]*node.Node, map[string]net.Listener) {
	nodes := make([]*node.Node, len(peers))
	listeners := make(map[string]net.Listener)

	dir := t.TempDir()

	// 1. Pre-allocate and Start
	for i, peerAddr := range peers {
		l, err := net.Listen("tcp", peerAddr)
		if err != nil {

	// 2. Start
	for i := 0; i < n; i++ {
		nodes[i] = node.NewNode(addrs[i], peers, shardID)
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

func TestAtomicCommit(t *testing.T) {
	// Setup 2 shards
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

	tc, _ := NewCoordinator(cfg, "")

	// Ensure we have keys mapping to different shards
	// Shard 0 key: "key-0"
	// Shard 1 key: "key-1" (assuming hash works out, or we abuse knowledge)
	// Let's use specific keys we know map correctly or check helper.
	// But GetShard use hash.
	// Let's brute force find keys.
	k0 := findKeyForShard(cfg, 0)
	k1 := findKeyForShard(cfg, 1)

	ops := []Op{
		{Key: k0, Op: "PUT", Value: "val0"},
		{Key: k1, Op: "PUT", Value: "val1"},
	}

	// EXECUTE
	err := tc.ExecuteTransaction(ops)
	if err != nil {
		t.Fatalf("Transaction failed: %v", err)
	}

	// VERIFY
	if val, ok := n0[0].GetKVStore().Get(k0); !ok || val != "val0" {
		t.Errorf("Shard 0 missing data: got %v", val)
	}
	if val, ok := n1[0].GetKVStore().Get(k1); !ok || val != "val1" {
		t.Errorf("Shard 1 missing data: got %v", val)
	}
}

func TestAbortOnFailure(t *testing.T) {
	// Setup 2 shards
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

	tc, _ := NewCoordinator(cfg, "")
	k0 := findKeyForShard(cfg, 0)
	k1 := findKeyForShard(cfg, 1)

	// ARTIFICIALLY INDUCE FAILURE on Shard 1
	// By locking the key with another transaction ID beforehand.
	// We can manually inject into KVStore or send a fake Prepare.

	// Manually inject lock on Shard 1
	// We need access to KVStore internal lock map?
	// Or just use public API if exposed?
	// `Prepare` is exposed via RPC.

	// Let's use RPC client to lock k1
	client, _ := rpc.Dial("tcp", a1[0])
	fakeArgs := &raftrpc.TxPrepareArgs{
		TxID: "fake-tx",
		Ops:  []raftrpc.TxOp{{Key: k1, Op: "PUT", Value: "blocker"}},
	}
	fakeReply := &raftrpc.TxPrepareReply{}
	err := client.Call("Shard.SubmitTxPrepare", fakeArgs, fakeReply)
	if err != nil || fakeReply.Vote != "YES" {
		t.Fatalf("Failed to setup pre-lock: %v %v", err, fakeReply)
	}
	client.Close()

	// Now try standard transaction
	ops := []Op{
		{Key: k0, Op: "PUT", Value: "should-abort"},
		{Key: k1, Op: "PUT", Value: "will-fail"},
	}

	err = tc.ExecuteTransaction(ops)
	if err == nil {
		t.Fatal("Transaction should have failed due to lock conflict")
	}

	// VERIFY ATOMIC ABORT
	// Shard 0 should NOT have the value, even though it voted YES (initially)
	if val, ok := n0[0].GetKVStore().Get(k0); ok {
		t.Errorf("Shard 0 should be empty/aborted, but has: %v", val)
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
