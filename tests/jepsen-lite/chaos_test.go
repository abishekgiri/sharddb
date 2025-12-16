package jepsen

import (
	"encoding/json"
	"fmt"
	"net/rpc"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	raftrpc "sharddb/internal/rpc"
)

// TestChaosBank runs the Jepsen-lite Chaos Bank test.
// Invariant: Sum of all accounts must remain constant (1000).
// Workload: Concurrent transfers using 2PC "Inc" operations.
// Faults: Random node kills via Nemesis.
func TestChaosBank(t *testing.T) {
	// Configuration
	numShards := 1
	numReplicas := 3
	numAccounts := 10
	initialBalance := 100
	initialTotal := numAccounts * initialBalance

	duration := 10 * time.Second
	if d := os.Getenv("CHAOS_DURATION"); d != "" {
		if parsed, err := time.ParseDuration(d); err == nil {
			duration = parsed
		}
	}

	// 1. Setup Cluster
	c := NewCluster(t, numShards, numReplicas)
	c.CleanupWALs() // Clean start
	defer c.CleanupWALs()

	c.Start()
	defer c.Stop()

	// 2. Initialize Accounts
	t.Logf("Initializing %d accounts with %d each...", numAccounts, initialBalance)
	accounts := make([]string, numAccounts)
	for i := 0; i < numAccounts; i++ {
		accounts[i] = fmt.Sprintf("acc-%d", i)
		// Write initial value
		// Find leader for shard
		shardID := c.Config().GetShard(accounts[i])
		success := false

		// Retry loop to init data
		for retry := 0; retry < 50; retry++ {
			addrs := c.peers[shardID]
			for _, addr := range addrs {
				client, err := rpc.Dial("tcp", addr)
				if err != nil {
					continue
				}

				req := raftrpc.ClientRequest{
					ClientId: "init",
					Seq:      i*1000 + retry, // Unique enough
					Key:      accounts[i],
					Op:       "PUT",
					Value:    strconv.Itoa(initialBalance),
				}
				var reply raftrpc.ClientReply
				err = client.Call("Shard.SubmitRequest", &req, &reply)

				if err == nil && reply.Err == "" {
					success = true
					client.Close()
					break
				}
				client.Close()
			}

			if success {
				break
			} else {
			}
			time.Sleep(500 * time.Millisecond)
		}
		if !success {
			t.Fatalf("Failed to initialize account %s (Shard %d) after 50 retries", accounts[i], shardID)
		}
	}

	// 3. Start Components
	history := &History{}
	seed := time.Now().UnixNano()
	t.Logf("Test Seed: %d", seed)

	// Start Nemesis
	nemesis := NewNemesis(c)
	nemesis.Start()

	// Start Clients
	var wg sync.WaitGroup
	numClients := 5
	for i := 0; i < numClients; i++ {
		wg.Add(1)
		gen := NewGenerator(seed+int64(i), accounts)
		go RunClient(i, gen, c, history, duration, &wg)
	}

	// 4. Wait
	t.Logf("Running Chaos Test for %v...", duration)
	wg.Wait() // Wait for clients (they stop themselves after duration)

	// Stop Nemesis
	nemesis.Stop()

	// 5. Stabilize
	t.Logf("Stabilizing Cluster...")
	// Ensure all nodes are up for checker
	c.mu.Lock()
	var nodesToRevive []string
	for addr, killed := range c.killed {
		if killed {
			nodesToRevive = append(nodesToRevive, addr)
		}
	}
	c.mu.Unlock()

	for _, addr := range nodesToRevive {
		c.t.Logf("Stabilize: Reviving %s", addr)
		c.Revive(addr)
	}

	time.Sleep(20 * time.Second) // Let Raft catch up (increased to 20s)

	// 6. Check Invariant
	CheckInvariant(c, history, accounts, initialTotal)

	// Print Stats
	ok := 0
	abort := 0
	unknown := 0
	for _, op := range history.Ops {
		switch op.Outcome {
		case OutcomeOk:
			ok++
		case OutcomeAbort:
			abort++
		case OutcomeUnknown:
			unknown++
		}
	}
	t.Logf("Stats: Ok=%d, Abort=%d, Unknown=%d", ok, abort, unknown)

	// 7. Linearizability Export
	data, err := json.MarshalIndent(history.Ops, "", "  ")
	if err != nil {
		t.Logf("Failed to marshal history: %v", err)
	} else {
		if err := os.WriteFile("history.json", data, 0644); err != nil {
			t.Logf("Failed to write history.json: %v", err)
		} else {
			t.Logf("Exported history to history.json (%d ops)", len(history.Ops))
		}
	}

	// 8. Run Linearizability Checker
	// We call the external checker (defined in checker.go)
	VerifyLinearizability(t, history.Ops)
}
