package node

import (
	"encoding/gob"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"sharddb/internal/raft"
	raftrpc "sharddb/internal/rpc"
	"sharddb/internal/shard"
	"sharddb/internal/storage"
)

type Node struct {
	mu      sync.Mutex
	rf      *raft.Raft
	kv      *shard.KVStore
	applyCh chan raftrpc.LogEntry

	// Wait channels for pending requests (index -> chan interface{})
	notifyCh map[int]chan interface{}
}

func init() {
	gob.Register(raftrpc.ClientRequest{})
	gob.Register(raftrpc.TxPrepareArgs{})
	gob.Register(raftrpc.TxDecisionArgs{})
}

func NewNode(id string, peers []string, shardID int, dataDir string) *Node {
	n := &Node{
		kv:       shard.NewKVStore(),
		applyCh:  make(chan raftrpc.LogEntry),
		notifyCh: make(map[int]chan interface{}),
	}
	// Use logical ID for filename, scoped by shard
	cleanID := strings.ReplaceAll(id, ":", "_")
	filename := filepath.Join(dataDir, fmt.Sprintf("raft_shard%d_%s.json", shardID, cleanID))
	store := storage.NewFileStorage(filename)

	// Recover state machine from snapshot if available
	snapData, err := store.ReadSnapshot()
	if err == nil && len(snapData) > 0 {
		n.kv.Restore(snapData)
		log.Printf("[%s] Restored KV state from snapshot (%d bytes)", id, len(snapData))
	}

	n.rf = raft.NewRaft(id, peers, shardID, n.applyCh, store)
	return n
}

func (n *Node) Run() {
	// Start Applier
	go n.applier()
}

func (n *Node) GetRaft() *raft.Raft {
	return n.rf
}

func (n *Node) GetKVStore() *shard.KVStore {
	return n.kv
}

func (n *Node) applier() {
	itemsApplied := 0
	for entry := range n.applyCh {
		if entry.IsSnapshot {
			n.kv.Restore(entry.Snapshot)
			// log.Printf("[%s] Installed snapshot at index %d", n.rf.GetId(), entry.Index)

			// Notify waiting RPCs that they were part of a snapshot or skipped
			// We cannot return a result because we don't have the command execution result.
			// Clients must retry.
			n.mu.Lock()
			for idx, ch := range n.notifyCh {
				if idx <= entry.Index {
					close(ch) // signaling retry
					delete(n.notifyCh, idx)
				}
			}
			n.mu.Unlock()
			continue
		}

		if entry.Command == nil {
			continue
		}

		var result interface{}

		switch cmd := entry.Command.(type) {
		case raftrpc.ClientRequest:
			n.kv.Apply(cmd)
			reply := raftrpc.ClientReply{}
			val, found := n.kv.Get(cmd.Key)
			if cmd.Op == "GET" {
				if found {
					reply.Value = val
				} else {
					reply.Err = "NotFound"
				}
			}
			result = reply

		case raftrpc.TxPrepareArgs:
			vote, errStr := n.kv.Prepare(cmd.TxID, cmd.Ops)
			reply := raftrpc.TxPrepareReply{
				Vote: "NO",
				Err:  errStr,
			}
			if vote {
				reply.Vote = "YES"
			}
			result = reply

		case raftrpc.TxDecisionArgs:
			if cmd.Decision == "Commit" {
				n.kv.Commit(cmd.TxID)
			} else {
				n.kv.Abort(cmd.TxID)
			}
			result = raftrpc.TxDecisionReply{} // Ack
		}

		// Notify waiting RPC handler
		n.mu.Lock()
		if ch, ok := n.notifyCh[entry.Index]; ok {
			select {
			case ch <- result:
			default:
			}
			delete(n.notifyCh, entry.Index)
		}
		n.mu.Unlock()

		itemsApplied++

		// Trigger Snapshot based on threshold
		threshold := 100
		if val, err := strconv.Atoi(os.Getenv("SNAPSHOT_THRESHOLD")); err == nil && val > 0 {
			threshold = val
		}

		if itemsApplied >= threshold {
			snap := n.kv.Snapshot()
			// We need to call Snapshot on Raft
			n.rf.Snapshot(entry.Index, snap)
			itemsApplied = 0
			log.Printf("Created snapshot at index %d", entry.Index)
		}
	}
}

// RPC Handler for Clients
func (n *Node) SubmitRequest(req *raftrpc.ClientRequest, reply *raftrpc.ClientReply) error {
	// 1. Connect to Raft Start()
	index, _, isLeader := n.rf.Start(*req)

	if !isLeader {
		reply.Err = raftrpc.ErrNotLeader
		reply.LeaderHint = n.rf.GetLeader()
		return nil
	}

	// 2. Wait for commit
	n.mu.Lock()
	ch := make(chan interface{}, 1)
	n.notifyCh[index] = ch
	n.mu.Unlock()

	select {
	case result, ok := <-ch:
		if !ok {
			// Channel closed (snapshot installed or shutdown)
			reply.Err = raftrpc.ErrNotLeader // Force retry
			n.mu.Lock()
			delete(n.notifyCh, index)
			n.mu.Unlock()
			return nil
		}
		if r, ok := result.(raftrpc.ClientReply); ok {
			*reply = r
		} else {
			reply.Err = "InternalTypeMismatch"
		}
	case <-time.After(5 * time.Second):
		reply.Err = raftrpc.ErrTimeout
		n.mu.Lock()
		delete(n.notifyCh, index)
		n.mu.Unlock()
	}
	return nil
}

// RPC Handler for 2PC Prepare
func (n *Node) SubmitTxPrepare(req *raftrpc.TxPrepareArgs, reply *raftrpc.TxPrepareReply) error {
	log.Printf("[Node] SubmitTxPrepare TxID %s", req.TxID)
	index, _, isLeader := n.rf.Start(*req)
	if !isLeader {
		reply.Err = raftrpc.ErrNotLeader
		reply.LeaderHint = n.rf.GetLeader()
		return nil
	}

	n.mu.Lock()
	ch := make(chan interface{}, 1)
	n.notifyCh[index] = ch
	n.mu.Unlock()

	log.Printf("[Node] Waiting for index %d", index)
	select {
	case result := <-ch:
		log.Printf("[Node] Index %d applied", index)
		if r, ok := result.(raftrpc.TxPrepareReply); ok {
			*reply = r
		} else {
			reply.Err = "InternalTypeMismatch"
			reply.Vote = "NO"
		}
	case <-time.After(5 * time.Second):
		log.Printf("[Node] Index %d timeout", index)
		reply.Err = raftrpc.ErrTimeout
		reply.Vote = "NO"
		n.mu.Lock()
		delete(n.notifyCh, index)
		n.mu.Unlock()
	}
	log.Printf("[Node] SubmitTxPrepare Done")
	return nil
}

// RPC Handler for 2PC Decision
func (n *Node) SubmitTxDecision(req *raftrpc.TxDecisionArgs, reply *raftrpc.TxDecisionReply) error {
	index, _, isLeader := n.rf.Start(*req)
	if !isLeader {
		reply.Err = raftrpc.ErrNotLeader
		reply.LeaderHint = n.rf.GetLeader()
		return nil
	}

	n.mu.Lock()
	ch := make(chan interface{}, 1)
	n.notifyCh[index] = ch
	n.mu.Unlock()

	select {
	case result := <-ch:
		if r, ok := result.(raftrpc.TxDecisionReply); ok {
			*reply = r
		} else {
			reply.Err = "InternalTypeMismatch"
		}
	case <-time.After(5 * time.Second):
		reply.Err = raftrpc.ErrTimeout
		n.mu.Lock()
		delete(n.notifyCh, index)
		n.mu.Unlock()
	}
	return nil
}
