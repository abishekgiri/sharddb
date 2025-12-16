package jepsen

import (
	"fmt"
	"math/rand"
	"net"
	"net/rpc"
	"sync"
	"time"

	"sharddb/internal/coordinator"
	raftrpc "sharddb/internal/rpc"
)

// Outcome enum
type Outcome string

const (
	OutcomeOk      Outcome = "Ok"
	OutcomeAbort   Outcome = "Abort"
	OutcomeUnknown Outcome = "Unknown"
)

// Operation Record
type Operation struct {
	TxID    string
	Outcome Outcome
	Ops     []coordinator.Op
	// Timestamps for Linearizability Checking (UnixNano)
	StartTime int64
	EndTime   int64
	Type      string // "Transfer" or "Read"
	ReadValue int    // For Read ops
}

// Public accessor for outcome to fix validation scope if needed,
// but strictly replacing existing `Outcome` field with capitalized if exported.
// Wait, existing code uses Outcome (Capitalized type and field).
// I should stick to existing naming convention.

// History
type History struct {
	mu  sync.Mutex
	Ops []Operation
}

func (h *History) Append(op Operation) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.Ops = append(h.Ops, op)
}

// Workload Generator
type Generator struct {
	Accounts []string
	Rand     *rand.Rand
}

func NewGenerator(seed int64, accounts []string) *Generator {
	return &Generator{
		Accounts: accounts,
		Rand:     rand.New(rand.NewSource(seed)),
	}
}

func (g *Generator) Next() (from, to string, amount int) {
	// Pick two distinct accounts
	idx1 := g.Rand.Intn(len(g.Accounts))
	idx2 := g.Rand.Intn(len(g.Accounts))
	for idx1 == idx2 {
		idx2 = g.Rand.Intn(len(g.Accounts))
	}
	// Amount 1-10
	amt := 1 + g.Rand.Intn(10)
	return g.Accounts[idx1], g.Accounts[idx2], amt
}

// Client logic
func RunClient(id int, gen *Generator, cluster *Cluster, history *History, duration time.Duration, wg *sync.WaitGroup) {
	defer wg.Done()

	// Use separate coordinator per client thread or shared?
	// Shared creates bottleneck? Let's create one per client.
	// We need a dummy WAL path or valid one. Client coordinator doesn't need WAL usually if it's just a proxy?
	// No, Coordinator IS the entry point. In real world, App Server talks to Coordinator.
	// Here, we spin up a Coordinator instance just to drive the request.
	// Or we use RPC to talk to a "Service" that acts as Coordinator?
	// The `Coordinator` struct in our code IS the service logic.
	// We can instantiate it locally.

	// Create a unique WAL for this client's Coordinator to handle crashes?
	// Wait, the Coordinator ITSELF is the one under test?
	// Or are we testing Shard failover?
	// The users said "Kill nodes". Nodes are Shards.
	// Coordinator is usually a service.
	// Let's instantiate one Coordinator for this Client.
	walPath := fmt.Sprintf("client_%d.wal", id)
	coord, _ := coordinator.NewCoordinator(cluster.Config(), walPath)
	defer coord.Close() // Cleanup RPC clients when done
	// We assume this coordinator is "outside" the chaos (stable client driver),
	// OR we assume the coordinator is part of the system.
	// If Coordinator is outside, it won't crash. Only Shards crash.
	// This simplifies testing Shard Fault Tolerance.
	// If we want to test Coordinator Crash, we need Nemesis to kill Coordinator nodes.
	// Our `Cluster` only tracks Shard nodes.
	// So we are testing "Shards Crash, Coordinator Stable".

	start := time.Now()
	for time.Since(start) < duration {
		// Linearizability: Record Start Time
		opStart := time.Now().UnixNano()

		// 10% Chance of Read Operation
		if rand.Intn(100) < 10 {
			acc, _, _ := gen.Next() // Pick random account
			valStr, err := coord.Get(acc)

			opEnd := time.Now().UnixNano()

			res := OutcomeOk
			val := 0
			if err != nil {
				res = OutcomeUnknown // Or Abort? Read fails.
			} else {
				fmt.Sscanf(valStr, "%d", &val)
			}

			history.Append(Operation{
				TxID:      fmt.Sprintf("read-%d-%d", id, opStart),
				Outcome:   res,
				Ops:       []coordinator.Op{{Key: acc, Op: "GET", Value: valStr}},
				StartTime: opStart,
				EndTime:   opEnd,
				Type:      "Read",
				ReadValue: val,
			})
			time.Sleep(10 * time.Millisecond)
			continue
		}

		// Write (Transfer)
		from, to, amt := gen.Next()

		// Build 2PC Ops: Debit A, Credit B
		// Need to read values? 2PC usually handles blind writes or read-modify-write.
		// Our `TxOp` is "PUT" / "GET". we don't have "INCREMENT".
		// So we must Read, then Write.
		// But 2PC should be atomic.
		// If we do Read A, Read B in client, then Prepare(Put A', Put B'),
		// we might race.
		// For Correctness, we need locks during Read.
		// Our implementation doesn't support "Interactive Transaction" (Lock, Read, Write, Commit).
		// It supports "ExecuteTransaction(Batch)".
		// So we can only do Blind Writes or we need CAS?
		// User said: "Transfer(A->B, amt) should be a single distributed transaction: read/validate A, write A-amt, write B+amt"
		// This implies the Transaction logic runs ON the Coordinator or via interactive Tx.
		// Our Coordinator `ExecuteTransaction` takes `[]Op`. It doesn't support Read-Then-Write logic inside the Tx scope on the server.
		// It just executes the batch.
		// Limitiation: We can't do safe RMW with current `ExecuteTransaction` which takes static Ops.
		// WORKAROUND: We will do "Blind Swaps" or "Blind Writes" if possible? No.
		// We need to implement RMW or accept purely additive model?
		// "Bank Transfer" requires RMW.
		// If we can't lock, we can't guarantee safety against race.
		// BUT: Validation invariant is Sum(Balances).
		// If we just blindly add/sub, order doesn't matter for Sum!
		// A += 10, B -= 10. Even if concurrent, Sum is preserved.
		// As long as we don't care about negative balances.
		// User said "Optional: min(balance) >= 0".
		// Let's stick to simple Add/Sub. It's commutative!
		// BUT we need `GET` to check balance at end.
		// AND we need `GET` if we want to validte "A >= amt" (Condition).
		// Let's drop the conditional "A >= amt" for simplicity (allow negative), and just verify Sum.
		// So `ExecuteTransaction` will do: `PUT A (oldA - amt)`, `PUT B (oldB + amt)`.
		// Wait, we don't know `oldA`.
		// We HAVE to read.
		// If we Read outside Tx, we get race.
		// e.g. T1 reads A=100. T2 reads A=100. T1 writes 90. T2 writes 90.
		// We lost 10!
		// PROBLEM: Current `sharddb` doesn't support atomic RMW.
		// SOLUTION: We must implement `CAS` or `Increment` Op?
		// OR we rely on the fact that existing `TxOp` is limited.
		// User requested this Phase 6.
		// Maybe we just assume no concurrency on same keys? (Use many accounts).
		// Or we implement `OpType: "Inc"`.
		// Let's implement `Inc` in `shard/store.go`?
		// That would be a code change.
		// Is it allowed? Yes.
		// Let's add "Increment" support to `shard/store.go`. It's robust.

		// Ops
		ops := []coordinator.Op{
			{Key: from, Op: "Inc", Value: fmt.Sprintf("-%d", amt)},
			{Key: to, Op: "Inc", Value: fmt.Sprintf("%d", amt)},
		}

		// txID := fmt.Sprintf("tx-%d-%d", id, time.Now().UnixNano())
		// Actually Coordinator generates ID.
		// But we need to track it.
		// We can't easily inject ID into `ExecuteTransaction`.
		// Let's assume `ExecuteTransaction` returns the ID it used? No.
		// We can change `ExecuteTransaction` to take ID or return it?
		// Or we just rely on the fact that if `ExecuteTransaction` returns nil, it succeeded.
		// We track our INTENT.

		err := coord.ExecuteTransaction(ops)

		res := OutcomeOk
		if err != nil {
			// Distinguish Abort vs Unknown
			// If err says "Transaction Aborted", it's Abort.
			// If timeout, it's Unknown.
			errMsg := err.Error()
			if errMsg == "Transaction Aborted" || errMsg == "Vote-NO" {
				res = OutcomeAbort
			} else {
				res = OutcomeUnknown
			}
		}

		// Linearizability: Record End Time
		opEnd := time.Now().UnixNano()

		history.Append(Operation{
			TxID:      "?", // We don't know the ID the coordinator picked.
			Outcome:   res,
			Ops:       ops,
			StartTime: opStart,
			EndTime:   opEnd,
			Type:      "Transfer",
		})

		// Sleep random jitter
		time.Sleep(time.Duration(rand.Intn(100)) * time.Millisecond)
	}
}

// Checker
func CheckInvariant(t *Cluster, history *History, accounts []string, initialTotal int) {
	// 1. Calculate Expected Total from History (Only Ok transactions)
	// Actually, if we use "Inc", the total should remain constant regardless of Ok txs?
	// Yes, "Debit A, Credit B" preserves total.
	// So Expected Total = Initial Total.
	// We just need to verify Final State matches Initial Total.
	// This proves Atomicity: Either BOTH Inc happened, or NEITHER.
	// If Partial Commit: A-=10, B unchanged -> Total decreases.

	// So we don't strictly need to replay history for Sum Invariant.
	// We DO need replay if we want to check individual account balances, but that's hard with "Unknown".

	t.t.Logf("[Checker] Verifying Sum Invariant (Total %d)...", initialTotal)

	// Fetch all balances
	total := 0
	success := false

	for attempt := 0; attempt < 30; attempt++ {
		currentTotal := 0
		allFound := true

		for _, acc := range accounts {
			// Find leader for shard
			shardID := t.Config().GetShard(acc)
			val := ""
			found := false

			// Try all replicas until found
			var lastErr error
			var lastReplyErr string
			for _, addr := range t.peers[shardID] {
				// Use DialTimeout to avoid hanging on dead nodes
				conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
				if err != nil {
					lastErr = err
					continue
				}
				client := rpc.NewClient(conn)

				// We need a ClientRequest
				req := raftrpc.ClientRequest{
					ClientId: "checker",
					Seq:      int(time.Now().UnixNano()),
					Key:      acc,
					Op:       "GET",
				}
				var reply raftrpc.ClientReply
				// Use Call with timeout? Client.Call is blocking.
				// For checker, blocking is okay-ish if Dial worked.
				// But let's wrap it in Go+Select if we want to be paranoid.
				// Simple Call is likely fine if node is reachable.
				err = client.Call("Shard.SubmitRequest", &req, &reply)
				client.Close()

				if err == nil && reply.Err == "" {
					val = reply.Value
					found = true
					break
				}
				if err != nil {
					lastErr = err
				} else {
					lastReplyErr = reply.Err
				}
			}

			if !found {
				t.t.Logf("Attempt %d: Failed to read account %s (LastNetErr: %v, LastReplyErr: %s)", attempt, acc, lastErr, lastReplyErr)
				allFound = false
				break
			}

			if val != "" {
				var bal int
				fmt.Sscanf(val, "%d", &bal)
				currentTotal += bal
			}
		}

		if allFound {
			total = currentTotal
			success = true
			break
		}
		time.Sleep(2 * time.Second)
	}

	if !success {
		t.t.Fatalf("Failed to verify invariant: Cluster unavailable after 30 attempts")
	}

	if total != initialTotal {
		t.t.Fatalf("Invariant Violated! Expected Total %d, Got %d. Possible Partial Commit.", initialTotal, total)
	} else {
		t.t.Logf("Invariant Holds: Total Is %d", total)
	}
}
