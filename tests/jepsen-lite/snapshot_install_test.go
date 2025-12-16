package jepsen

import (
	"fmt"
	"math/rand"
	"net/rpc"
	"os"
	"sync"
	"testing"
	"time"

	raftrpc "sharddb/internal/rpc"
)

// TestSnapshotInstallChaos verifies that a node can catch up via InstallSnapshot
// even if it crashes during the process and concurrent operations are happening.
func TestSnapshotInstallChaos(t *testing.T) {
	// Set strict snapshot threshold
	os.Setenv("SNAPSHOT_THRESHOLD", "10")
	defer os.Unsetenv("SNAPSHOT_THRESHOLD")

	// 1. Setup Cluster
	c := NewCluster(t, 1, 3)
	c.CleanupWALs()
	defer c.Stop() // Cleanup

	c.Start()
	time.Sleep(5 * time.Second) // Wait for elections

	// 2. Identify Leader and Follower
	leader := ""
	follower := ""

	nodes := c.peers[0] // Shard 0
	for _, addr := range nodes {
		client, err := rpc.Dial("tcp", addr)
		if err != nil {
			continue
		}

		req := &raftrpc.ClientRequest{
			Op:       "GET",
			Key:      "ping",
			ClientId: "leader_check",
			Seq:      int(rand.Int31()),
		}
		reply := &raftrpc.ClientReply{}

		err = client.Call("Shard.SubmitRequest", req, reply)
		client.Close()

		if err == nil && reply.Err == "" {
			leader = addr
		} else {
			follower = addr
		}
	}

	if leader == "" {
		t.Fatal("No leader found")
	}
	if follower == "" {
		for _, addr := range nodes {
			if addr != leader {
				follower = addr
				break
			}
		}
	}
	fmt.Printf("Leader: %s, Follower to isolate: %s\n", leader, follower)

	// 3. Setup Accounts (Initialize data)
	// We need accounts for the workload generator
	accounts := make([]string, 10)
	for i := 0; i < 10; i++ {
		accounts[i] = fmt.Sprintf("acc-%d", i)
	}
	// Note: We skip initialization phase because RunClient doesn't require pre-existing data IF we used key-value writes.
	// But `RunClient` does transfers (Inc -A, Inc +B). This works even if keys are empty (0).
	// So initialization is optional for basic function, but good for invariant.
	// We assume 0 start is fine. Invariant sum = 0.

	// 4. Partition Follower
	c.Kill(follower)
	fmt.Printf("Killed %s to induce lag\n", follower)

	// 5. Start Concurrent Ops on Leader
	history := &History{}
	var wg sync.WaitGroup
	duration := 20 * time.Second // Total duration
	start := time.Now()

	clientStop := make(chan struct{})

	// Launch Clients
	numClients := 5
	for i := 0; i < numClients; i++ {
		wg.Add(1)
		gen := NewGenerator(int64(i), accounts)
		// RunClient runs for `duration`. But we want to kill them when we stop.
		// `RunClient` loop checks `time.Since(start) < duration`.
		// So we pass duration.
		go RunClient(i, gen, c, history, duration, &wg)
	}

	// 6. Wait for log growth
	time.Sleep(8 * time.Second)

	// 7. Revive Follower
	fmt.Printf("Reviving %s... Expecting InstallSnapshot\n", follower)
	c.Revive(follower)

	// 8. Chaos Loop (Concurrent with clients)
	chaosStop := make(chan struct{})
	go func() {
		for {
			select {
			case <-chaosStop:
				return
			case <-time.After(time.Duration(200+rand.Intn(500)) * time.Millisecond):
			}
			// Only kill follower if we are within test duration
			if time.Since(start) >= duration {
				return
			}
			fmt.Printf("Restarting %s\n", follower)
			c.Kill(follower)
			time.Sleep(200 * time.Millisecond)
			c.Revive(follower)
		}
	}()

	// Wait for clients to finish
	wg.Wait()
	close(chaosStop)
	close(clientStop)

	fmt.Printf("Clients done. Stabilizing...\n")

	// 9. Stabilize
	c.Revive(follower) // Ensure it's up
	time.Sleep(10 * time.Second)

	// 10. Verify
	fmt.Println("Verifying Invariant...")
	// We need `CheckInvariant`. It takes `initialTotal`. If we started with 0, total must be 0.
	CheckInvariant(c, history, accounts, 0)
	fmt.Println("PASS: Snapshot Install Chaos survived.")
}
