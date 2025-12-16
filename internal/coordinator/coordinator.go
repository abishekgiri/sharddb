package coordinator

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/rpc"
	"sync"
	"time"

	"sharddb/internal/cluster"
	raftrpc "sharddb/internal/rpc"
)

type Coordinator struct {
	config *cluster.Config
	mu     sync.Mutex
	txID   int

	// Leader Cache to avoid brute-force scanning
	leaderCache map[int]string
	clientCache map[string]*rpc.Client

	wal *WAL
}

func NewCoordinator(cfg *cluster.Config, walPath string) (*Coordinator, error) {
	c := &Coordinator{
		config:      cfg,
		leaderCache: make(map[int]string),
		clientCache: make(map[string]*rpc.Client),
	}
	if walPath != "" {
		wal, err := OpenWAL(walPath)
		if err != nil {
			return nil, err
		}
		c.wal = wal
	}
	return c, nil
}

func (c *Coordinator) nextTxID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.txID++
	return fmt.Sprintf("tx-%d-%d", time.Now().UnixNano(), c.txID)
}

// Get performs a linearizable read of a key.
func (c *Coordinator) Get(key string) (string, error) {
	shardID := c.config.GetShard(key)
	req := &raftrpc.ClientRequest{
		Op:       "GET",
		Key:      key,
		ClientId: "linearizability_checker",
		Seq:      0, // Read-only, seq not strictly enforced for dedupe
	}
	reply := &raftrpc.ClientReply{}

	// Timeout 5s
	err := c.callShard(shardID, "Shard.SubmitRequest", req, reply, 5*time.Second)
	if err != nil {
		return "", err
	}
	if reply.Err != "" {
		return "", fmt.Errorf(reply.Err)
	}
	return reply.Value, nil
}

// Op represents a single operation in a transaction
type Op struct {
	Key   string
	Op    string // "PUT"
	Value string
}

// ExecuteTransaction runs a 2PC transaction for a set of operations.
// Returns nil on commit, error on abort.
func (c *Coordinator) ExecuteTransaction(ops []Op) error {
	txID := c.nextTxID()

	// 1. Group by Shard
	shardOps := make(map[int][]raftrpc.TxOp)
	for _, op := range ops {
		sid := c.config.GetShard(op.Key)
		shardOps[sid] = append(shardOps[sid], raftrpc.TxOp{
			Key:   op.Key,
			Op:    op.Op,
			Value: op.Value,
		})
	}

	// WAL: Log Start
	if c.wal != nil {
		opsJSON, _ := json.Marshal(shardOps) // Just for debug/recovery context if helpful, though we re-derive from args usually.
		// Actually, to support FULL recovery of a "Start" state to "Abort", we just need ID.
		// If we wanted to re-drive from Start -> Prepare, we'd need Ops.
		// For Presumed Abort, we just need to know it started so we can Abort it if we crash.
		// But let's log the detailed ops just in case we want to support "Resume Prepare" later (though hard).
		c.wal.Write(LogEntry{Type: LogTypeStart, TxID: txID, Ops: opsJSON})
	}

	// 2. Phase 1: Prepare
	type PrepareResult struct {
		ShardID int
		Vote    string
		Err     string
	}

	results := make(chan PrepareResult, len(shardOps))

	for sid, sOps := range shardOps {
		go func(shardID int, txOps []raftrpc.TxOp) {
			args := &raftrpc.TxPrepareArgs{
				TxID: txID,
				Ops:  txOps,
			}
			reply := &raftrpc.TxPrepareReply{}

			// Retryable Prepare Call with Timeout
			log.Printf("[Coordinator] Sending Prepare to Shard %d", shardID)
			err := c.callShard(shardID, "Shard.SubmitTxPrepare", args, reply, 2*time.Second)

			if err != nil {
				log.Printf("[Coordinator] Prepare Error Shard %d: %v", shardID, err)
				results <- PrepareResult{ShardID: shardID, Vote: "NO", Err: err.Error()}
				return
			}
			if reply.Vote != "YES" {
				errMsg := reply.Err
				if errMsg == "" {
					errMsg = "Vote-NO"
				}
				results <- PrepareResult{ShardID: shardID, Vote: "NO", Err: errMsg}
				return
			}
			results <- PrepareResult{ShardID: shardID, Vote: "YES"}
		}(sid, sOps)
	}

	// Wait for votes
	votesYes := 0
	abort := false
	var abortReasons []string

	for i := 0; i < len(shardOps); i++ {
		res := <-results
		if res.Vote == "NO" {
			abort = true
			abortReasons = append(abortReasons, fmt.Sprintf("Shard %d: %s", res.ShardID, res.Err))
		} else {
			votesYes++
		}
	}

	if abort {
		log.Printf("[Tx %s] Aborting. Reasons: %v", txID, abortReasons)
	}

	// 3. Phase 2: Decision
	decision := "Commit"
	if abort {
		decision = "Abort"
	}

	// WAL: Log Decision BEFORE sending
	if c.wal != nil {
		// If decision is Commit, log Commit. If Abort, log Abort.
		dtype := LogTypeCommit
		if abort {
			dtype = LogTypeAbort
		}
		if err := c.wal.Write(LogEntry{Type: dtype, TxID: txID}); err != nil {
			return fmt.Errorf("WAL write failed: %v", err)
		}
	}

	// WaitGroup to ensure we attempt to deliver decision to ALL
	var wg sync.WaitGroup
	errCh := make(chan error, len(shardOps))

	for sid := range shardOps {
		wg.Add(1)
		go func(shardID int) {
			defer wg.Done()
			args := &raftrpc.TxDecisionArgs{
				TxID:     txID,
				Decision: decision,
			}
			reply := &raftrpc.TxDecisionReply{}

			// Reliable Delivery: Retry until success or timeout
			// For Commit, we really want to persist until success.
			// Ideally infinite retry, but for Phase 4 we use a generous timeout.
			log.Printf("[Coordinator] Sending Decision %s to Shard %d", decision, shardID)
			err := c.callShard(shardID, "Shard.SubmitTxDecision", args, reply, 5*time.Second)
			if err != nil {
				log.Printf("[Tx %s] Failed to deliver %s to shard %d: %v", txID, decision, shardID, err)
				errCh <- err
			}
		}(sid)
	}
	wg.Wait()
	close(errCh)

	if abort {
		return fmt.Errorf("Transaction Aborted")
	}

	// If we committed but some ACK failed, technically the system is inconsistent (Durable on some, not others).
	// In a real system we'd mark 'InDoubt' for Phase 5 recovery.
	// For this scope, if we gathered all Yes votes, we return Success, knowing we tried best effort to Commit.
	// If a shard fails to receive Commit, it keeps locks. Future reads block.
	// We'll report error if delivery failed.
	if len(errCh) > 0 {
		return fmt.Errorf("Transaction Committed but failed to ack on some shards (locks may leak)")
	}

	return nil
}

// callShard handles leader discovery, caching, and retries.
func (c *Coordinator) callShard(shardID int, method string, args interface{}, reply interface{}, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)

	// Helper to check deadline
	checkDeadline := func() bool {
		return time.Now().After(deadline)
	}

	for {
		if checkDeadline() {
			return fmt.Errorf("timeout calling shard %d", shardID)
		}

		// 1. Get Leader
		c.mu.Lock()
		addr, ok := c.leaderCache[shardID]
		if !ok || addr == "" {
			// Round robin or pick random if no cache
			replicas := c.config.Shards[shardID]
			if len(replicas) > 0 {
				// Simple shuffle or just pick based on time to spread?
				// Just pick [0] for now or rotate on failure
				addr = replicas[0]
			}
		}
		c.mu.Unlock()

		if addr == "" {
			time.Sleep(100 * time.Millisecond)
			continue
		}

		// 2. Call
		log.Printf("[Coordinator Debug] Shard %d Dialing %s", shardID, addr)
		// We use a simplified Dial (no keep-alive pool for now purely to fix liveness without complex pool mgmt in snippet)
		// Or using cached clients if valid.
		// NOTE: User requested "small per-address client cache".
		// Implementing simple one.

		client, err := c.getClient(addr)
		if err != nil {
			log.Printf("[Coordinator Debug] Shard %d Connect Fail %s: %v", shardID, addr, err)
			// Connect fail, invalidate cache if it was the reason
			c.invalidateLeader(shardID, addr)
			// Choose another replica next loop
			c.rotateLeaderCandidate(shardID, addr)
			continue
		}

		callCh := make(chan error, 1)
		go func() {
			callCh <- client.Call(method, args, reply)
		}()

		select {
		case err := <-callCh:
			if err != nil {
				log.Printf("[Coordinator Debug] Shard %d RPC Error %s: %v", shardID, addr, err)
				if err == rpc.ErrShutdown {
					c.closeClient(addr)
				}
				c.invalidateLeader(shardID, addr)
				c.rotateLeaderCandidate(shardID, addr)
				continue
			}

			// 3. Check specific application errors (NotLeader)
			// Using type assertions based on known types in rpc package
			isNotLeader := false
			var leaderHint string

			if r, ok := reply.(*raftrpc.TxPrepareReply); ok {
				if r.Err == raftrpc.ErrNotLeader {
					isNotLeader = true
					leaderHint = r.LeaderHint
				}
			} else if r, ok := reply.(*raftrpc.TxDecisionReply); ok {
				if r.Err == raftrpc.ErrNotLeader {
					isNotLeader = true
					leaderHint = r.LeaderHint
				}
			}

			if isNotLeader {
				c.invalidateLeader(shardID, addr)
				if leaderHint != "" {
					c.updateLeaderKey(shardID, leaderHint)
				}
				continue
			}

			// Success
			return nil

		case <-time.After(time.Until(deadline)):
			return fmt.Errorf("timeout waiting for shard %d", shardID)
		}
	}
}

func (c *Coordinator) getClient(addr string) (*rpc.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if client, ok := c.clientCache[addr]; ok {
		return client, nil
	}

	// Dial with timeout and wrap with TimeoutConn
	conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
	if err != nil {
		return nil, err
	}
	tConn := raftrpc.NewTimeoutConn(conn, 2*time.Second)
	client := rpc.NewClient(tConn)
	c.clientCache[addr] = client
	return client, nil
}

func (c *Coordinator) closeClient(addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if client, ok := c.clientCache[addr]; ok {
		client.Close()
		delete(c.clientCache, addr)
	}
}

func (c *Coordinator) invalidateLeader(shardID int, badAddr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.leaderCache[shardID] == badAddr {
		delete(c.leaderCache, shardID)
	}
}

func (c *Coordinator) rotateLeaderCandidate(shardID int, badAddr string) {
	// Pick next replica that isn't badAddr
	c.mu.Lock()
	defer c.mu.Unlock()

	replicas := c.config.Shards[shardID]
	for _, r := range replicas {
		if r != badAddr {
			c.leaderCache[shardID] = r
			return
		}
	}
	// If all else fails, clear it let loop pick
	delete(c.leaderCache, shardID)
}

func (c *Coordinator) updateLeaderKey(shardID int, leaderAddr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leaderCache[shardID] = leaderAddr
}

// Recover replays the WAL to resolve pending transactions.
func (c *Coordinator) Recover() error {
	if c.wal == nil {
		return nil
	}

	log.Printf("[Coordinator] Starting Recovery...")
	state, err := c.wal.Recover()
	if err != nil {
		return err
	}

	for txID, entry := range state {
		switch entry.Type {
		case LogTypeCommit:
			// Must ensure Commit is delivered
			log.Printf("[Recovery] Resuming COMMIT for %s", txID)
			go c.broadcastDecision(txID, "Commit")
		case LogTypeAbort:
			// Must ensure Abort is delivered
			log.Printf("[Recovery] Resuming ABORT for %s", txID)
			go c.broadcastDecision(txID, "Abort")
		case LogTypeStart:
			// Pending Prepares? Presumed Abort!
			log.Printf("[Recovery] Found pending Tx %s (No decision). Presuming ABORT.", txID)
			// Log Abort decision first to verify decision
			c.wal.Write(LogEntry{Type: LogTypeAbort, TxID: txID})
			go c.broadcastDecision(txID, "Abort")
		}
	}
	return nil
}

func (c *Coordinator) broadcastDecision(txID, decision string) {
	// Simple broadcast to all shards.
	// We know config.N
	var wg sync.WaitGroup
	for i := 0; i < c.config.N; i++ {
		wg.Add(1)
		go func(shardID int) {
			defer wg.Done()
			args := &raftrpc.TxDecisionArgs{
				TxID:     txID,
				Decision: decision,
			}
			reply := &raftrpc.TxDecisionReply{}
			// Use a robust timeout for recovery
			c.callShard(shardID, "Shard.SubmitTxDecision", args, reply, 10*time.Second)
		}(i)
	}
	wg.Wait()
	log.Printf("[Recovery] Finished broadcasting %s for %s", decision, txID)
}

// Close closes all RPC client connections
func (c *Coordinator) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for addr, client := range c.clientCache {
		client.Close()
		delete(c.clientCache, addr)
	}
}
