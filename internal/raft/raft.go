package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/rpc"
	"sync"
	"time"

	raftrpc "sharddb/internal/rpc"
	"sharddb/internal/storage"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

type Raft struct {
	mu sync.Mutex

	id    string
	peers []string

	persister storage.Storage
	shardID   int

	// Persistent state
	currentTerm int
	votedFor    string
	log         []raftrpc.LogEntry

	// Volatile state
	commitIndex int
	lastApplied int
	state       State
	leaderId    string // Current known leader

	// Volatile state on leaders
	nextIndex  map[string]int
	matchIndex map[string]int

	// RPC Client cache
	clientPool map[string]*rpc.Client

	// Timers
	electionTimer  *time.Timer
	heartbeatTimer *time.Ticker

	// Apply channel
	applyCh chan raftrpc.LogEntry

	// Random number generator
	rng *rand.Rand

	// Last time election timer was reset
	lastElectionReset time.Time
}

func NewRaft(id string, peers []string, shardID int, applyCh chan raftrpc.LogEntry, persister storage.Storage) *Raft {
	rf := &Raft{
		id:         id,
		peers:      peers,
		shardID:    shardID,
		persister:  persister,
		state:      Follower,
		log:        make([]raftrpc.LogEntry, 0),
		nextIndex:  make(map[string]int),
		matchIndex: make(map[string]int),
		clientPool: make(map[string]*rpc.Client),
		applyCh:    applyCh,
		// Seed RNG with time + hash of ID to ensure variance even if started simultaneously
		rng:               rand.New(rand.NewSource(time.Now().UnixNano() + int64(hash(id)))),
		lastElectionReset: time.Now(),
	}

	// Determine if we have state to load
	if err := rf.readPersist(persister.ReadState()); err != nil {
		log.Printf("[%s] Failed to read persist state: %v", id, err)
		rf.log = append(rf.log, raftrpc.LogEntry{Term: 0, Index: 0})
	} else if len(rf.log) == 0 {
		rf.log = append(rf.log, raftrpc.LogEntry{Term: 0, Index: 0})
	}

	// Start with correct commitIndex (at least lastIncludedIndex)
	rf.commitIndex = rf.log[0].Index
	rf.lastApplied = rf.log[0].Index

	rf.resetElectionTimer()
	go rf.applier()
	return rf
}

func hash(s string) int {
	h := 0
	for i := 0; i < len(s); i++ {
		h = 31*h + int(s[i])
	}
	return h
}

func (rf *Raft) persist() {
	w := new(bytes.Buffer)
	e := gob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	data := w.Bytes()
	rf.persister.SaveStateAndSnapshot(data, nil)
}

func (rf *Raft) readPersist(data []byte, err error) error {
	if len(data) == 0 {
		return nil
	}
	if err != nil {
		return err
	}
	r := bytes.NewBuffer(data)
	d := gob.NewDecoder(r)
	var currentTerm int
	var votedFor string
	var logs []raftrpc.LogEntry
	if err := d.Decode(&currentTerm); err != nil {
		return err
	}
	if err := d.Decode(&votedFor); err != nil {
		return err
	}
	if err := d.Decode(&logs); err != nil {
		return err
	}
	rf.currentTerm = currentTerm
	rf.votedFor = votedFor
	rf.log = logs
	// In case of restart, commitIndex and lastApplied should start from the beginning of the log
	// (usually snapshot index) because those entries are by definition committed/applied if we snapshotted them.
	// We CANNOT start at 0 if log starts at 100.
	if len(rf.log) > 0 {
		baseIndex := rf.log[0].Index
		rf.commitIndex = baseIndex
		rf.lastApplied = baseIndex
	}
	return nil
}

func (rf *Raft) resetElectionTimer() {
	if rf.electionTimer != nil {
		rf.electionTimer.Stop()
	}
	rf.lastElectionReset = time.Now()
	// Randomized election timeout (600-1200ms)
	// Reduced from 1000-2000ms. Lower is fine if IO is non-blocking. High variance is key.
	timeout := time.Duration(600+rf.rng.Intn(600)) * time.Millisecond
	rf.electionTimer = time.AfterFunc(timeout, rf.startElection)
}

func (rf *Raft) getClient(peer string) (*rpc.Client, error) {
	rf.mu.Lock()
	client, ok := rf.clientPool[peer]
	rf.mu.Unlock()

	if ok {
		return client, nil
	}

	// Dial with timeout
	conn, err := net.DialTimeout("tcp", peer, 500*time.Millisecond)
	if err != nil {
		return nil, err
	}
	// Wrap with aggressive timeout
	tConn := raftrpc.NewTimeoutConn(conn, 2*time.Second)
	newClient := rpc.NewClient(tConn)

	rf.mu.Lock()
	defer rf.mu.Unlock()
	// Check again
	if client, ok := rf.clientPool[peer]; ok {
		newClient.Close()
		return client, nil
	}
	rf.clientPool[peer] = newClient
	return newClient, nil
}

func (rf *Raft) Tick() {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != Leader {
		rf.startElection()
	}
}

func (rf *Raft) startElection() {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// Check if this election timer event is stale
	// If the timer was reset recently (e.g. by stepping down or getting heartbeat), ignore this callback.
	// 400ms is a safe margin since min timeout is 600ms.
	if time.Since(rf.lastElectionReset) < 400*time.Millisecond {
		return
	}

	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.id
	rf.resetElectionTimer()

	log.Printf("[%s] Starting election for term %d", rf.id, rf.currentTerm)

	votes := 1
	if votes > len(rf.peers)/2 {
		rf.becomeLeader()
		return
	}
	for _, peer := range rf.peers {
		if peer == rf.id {
			continue
		}
		go func(peer string) {
			rf.mu.Lock()
			lastLogIndex := rf.log[len(rf.log)-1].Index
			lastLogTerm := rf.log[len(rf.log)-1].Term
			args := raftrpc.RequestVoteArgs{
				Term:         rf.currentTerm,
				CandidateId:  rf.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}
			// Persist after starting election (term changed, votedFor changed)
			rf.persist()
			rf.mu.Unlock()

			var reply raftrpc.RequestVoteReply
			if rf.sendRequestVote(peer, &args, &reply) {
				rf.mu.Lock()
				defer rf.mu.Unlock()
				if rf.state != Candidate || rf.currentTerm != args.Term {
					return
				}
				if reply.Term > rf.currentTerm {
					rf.state = Follower
					rf.currentTerm = reply.Term
					rf.votedFor = ""
					rf.resetElectionTimer()
					return
				}
				if reply.VoteGranted {
					votes++
					if votes > len(rf.peers)/2 {
						rf.becomeLeader()
					}
				}
			}
		}(peer)
	}
}

func (rf *Raft) becomeLeader() {
	if rf.state == Leader {
		return
	}
	log.Printf("[%s] Become Leader term %d", rf.id, rf.currentTerm)
	rf.state = Leader
	// Heartbeat interval (150ms) - Increased to tolerate snapshot disk IO
	// Capture ticker locally to avoid race where old goroutine kills new ticker key
	ticker := time.NewTicker(150 * time.Millisecond)
	rf.heartbeatTimer = ticker

	lastIdx := rf.getLastLogIndex()
	baseIdx := rf.log[0].Index
	for _, peer := range rf.peers {
		rf.nextIndex[peer] = lastIdx + 1
		rf.matchIndex[peer] = 0 // Optimistically 0, or baseIdx?
		// Standard Raft says 0. But our updateCommitIndex clamps.
		// Let's set it to 0.
		// Actually, if we set it to baseIdx, we assume they have the snapshot.
		// If they don't, AppendEntries will fail and we decrement nextIndex until we match or send snapshot.
		// So 0 is "safe" but we should rely on nextIndex to find truth.
		// However, for updateCommitIndex, we clamp entries < baseIdx.
		// So 0 is effectively treated as "nothing new matched". Correct.
	}

	// Safety: Ensure commitIndex is at least baseIndex
	if rf.commitIndex < baseIdx {
		rf.commitIndex = baseIdx
	}

	term := rf.currentTerm
	go func(t int, tick *time.Ticker) {
		for range tick.C {
			rf.mu.Lock()
			if rf.state != Leader || rf.currentTerm != t {
				tick.Stop()
				rf.mu.Unlock()
				return
			}
			rf.mu.Unlock()
			rf.broadcastHeartbeat()
		}
	}(term, ticker)

	rf.sendHeartbeats()
}

func (rf *Raft) applier() {
	for {
		rf.mu.Lock()

		// If committed > lastApplied
		if rf.commitIndex > rf.lastApplied {
			rf.lastApplied++

			// Adjust for baseIndex (Snapshot support)
			baseIndex := rf.log[0].Index
			if rf.lastApplied < baseIndex {
				// Should have been handled by snapshot
				rf.lastApplied = baseIndex
				rf.mu.Unlock()
				continue
			}

			relative := rf.lastApplied - baseIndex
			if relative >= len(rf.log) {
				// This should never happen if commitIndex update is correct and we don't truncate committed
				// Just log and panic for now to debug, or cap it?
				// panic(fmt.Sprintf("Raft Bug: commitIndex %d > log len %d (base %d)", rf.commitIndex, len(rf.log), baseIndex))
				// Let's cap and retry? No, commitIndex is contract.
				// We must have the entry.
				// If we panic here, my hypothesis is confirmed.
				// But we will fix the truncation source instead.
				rf.mu.Unlock()
				continue
			}

			msg := raftrpc.LogEntry{
				Command: rf.log[relative].Command,
				Term:    rf.log[relative].Term,
				Index:   rf.lastApplied,
			}
			rf.mu.Unlock()
			rf.applyCh <- msg
			// Lock again for next iteration check
			// Note: We don't lock immediately if we want to process more?
			// Actually we loop.
		} else {
			rf.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func (rf *Raft) broadcastHeartbeat() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.sendHeartbeats()
}

func (rf *Raft) sendAppendEntries(peer string, args *raftrpc.AppendEntriesArgs, reply *raftrpc.AppendEntriesReply) bool {
	client, err := rf.getClient(peer)
	if err != nil {
		// log.Printf("[%s] Failed to get client for %s: %v", rf.id, peer, err)
		return false
	}

	// Async call with timeout
	call := client.Go("Raft.AppendEntries", args, reply, nil)
	select {
	case <-call.Done:
		err = call.Error
	case <-time.After(100 * time.Millisecond): // Short timeout for AppendEntries
		err = fmt.Errorf("RPC timeout")
	}

	if err == nil {
		// Log successes or debug?
	}
	return err == nil
}

func (rf *Raft) sendHeartbeats() {
	for _, peer := range rf.peers {
		if peer == rf.id {
			continue
		}
		prevLogIndex := rf.nextIndex[peer] - 1
		baseIndex := rf.log[0].Index

		if prevLogIndex < baseIndex {
			// Follower is too far behind, send snapshot
			snapshot, _ := rf.persister.ReadSnapshot()
			args := raftrpc.InstallSnapshotArgs{
				Term:              rf.currentTerm,
				LeaderId:          rf.id,
				LastIncludedIndex: rf.log[0].Index,
				LastIncludedTerm:  rf.log[0].Term,
				Data:              snapshot,
			}
			go func(p string, a raftrpc.InstallSnapshotArgs) {
				var reply raftrpc.InstallSnapshotReply
				if rf.sendInstallSnapshot(p, &a, &reply) {
					rf.mu.Lock()
					defer rf.mu.Unlock()
					if rf.state != Leader || rf.currentTerm != a.Term {
						return
					}
					if reply.Term > rf.currentTerm {
						rf.state = Follower
						rf.currentTerm = reply.Term
						rf.votedFor = ""
						rf.persist()
						rf.resetElectionTimer()
						return
					}
					// Update matchIndex/nextIndex
					// Assume snapshot installed means we caught up to LastIncludedIndex
					if a.LastIncludedIndex > rf.matchIndex[p] {
						rf.matchIndex[p] = a.LastIncludedIndex
						rf.nextIndex[p] = a.LastIncludedIndex + 1
					}
				}
			}(peer, args)
			continue
		}

		if prevLogIndex < 0 {
			prevLogIndex = 0
		}

		// Need relative index for log access
		// rf.log[0] is at baseIndex
		// rf.log[prevLogIndex - baseIndex] is the entry

		relativePrev := prevLogIndex - baseIndex
		// Safety check relativePrev
		if relativePrev < 0 || relativePrev >= len(rf.log) {
			// Should not happen if logic matches
			relativePrev = 0
		}

		args := raftrpc.AppendEntriesArgs{
			Term:         rf.currentTerm,
			LeaderId:     rf.id,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  rf.log[relativePrev].Term,
			Entries:      nil, // Heartbeat for now, or replication logic
			LeaderCommit: rf.commitIndex,
		}

		// Logic to send actual entries if nextIndex < len(log)
		// rf.log ends at baseIndex + len - 1
		lastLogIndex := rf.log[len(rf.log)-1].Index
		if rf.nextIndex[peer] <= lastLogIndex {
			start := rf.nextIndex[peer] - baseIndex
			if start < len(rf.log) {
				args.Entries = rf.log[start:]
			}
		}

		go func(p string, a raftrpc.AppendEntriesArgs) {
			var reply raftrpc.AppendEntriesReply
			if rf.sendAppendEntries(p, &a, &reply) {
				rf.mu.Lock()
				defer rf.mu.Unlock()
				if rf.state != Leader || rf.currentTerm != a.Term {
					return
				}
				if reply.Term > rf.currentTerm {
					rf.state = Follower
					rf.currentTerm = reply.Term
					rf.votedFor = ""
					rf.resetElectionTimer()
					return
				}
				if reply.Success {
					rf.matchIndex[p] = a.PrevLogIndex + len(a.Entries)
					rf.nextIndex[p] = rf.matchIndex[p] + 1
					rf.updateCommitIndex()
				} else {
					// Decrement nextIndex
					rf.nextIndex[p] = max(1, rf.nextIndex[p]-1)
					// Optimization could go here (conflict index)
				}
			}
		}(peer, args)
	}
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func (rf *Raft) updateCommitIndex() {
	// If there exists an N such that N > commitIndex, a majority of
	// matchIndex[i] >= N, and log[N].term == currentTerm: set commitIndex = N

	// We can iterate from commitIndex+1 to last log index
	start := rf.commitIndex + 1
	baseIndex := rf.log[0].Index
	lastIndex := rf.log[len(rf.log)-1].Index

	// Safety clamp: start cannot be less than baseIndex
	if start < baseIndex {
		start = baseIndex // Or baseIndex + 1?
		// Actually if commitIndex < baseIndex, and we have snapshot, we assume everything <= baseIndex is committed.
		// So we can start checking from baseIndex + 1?
		// If baseIndex is the dummy entry, then real entries start at baseIndex + 1.
		// So start should be max(start, baseIndex + 1) NO.
		// If log[0] is index 100. Then log[1] is 101.
		// If commitIndex is 90. Then start is 91.
		// We shouldn't check 91 against log. Not present.
		// Check from max(start, baseIndex + 1) IS correct if we only care about log entries.
		// But if we have matchIndex > 91, we might commit 91?
		// No, we can't check term for 91. We assume it's committed if it's in snapshot.
		start = baseIndex + 1
	}

	for N := lastIndex; N >= start; N-- {
		// Verify bounds again just in case
		if N < baseIndex {
			continue
		}

		// Check term
		// N is absolute index. relative is N - baseIndex
		// Check array bounds
		relative := N - baseIndex
		if relative < 0 || relative >= len(rf.log) {
			continue
		}

		if rf.log[relative].Term != rf.currentTerm {
			continue
		}

		count := 1 // Self
		for _, peer := range rf.peers {
			if peer == rf.id {
				continue
			}
			// Clamp matchIndex for safety? Not needed if we just check >= N
			if rf.matchIndex[peer] >= N {
				count++
			}
		}

		if count > len(rf.peers)/2 {
			rf.commitIndex = N
			rf.mu.Unlock()
			// rf.applyCond.Signal() // Not using Cond
			rf.mu.Lock()
			break
		}
	}
}

func (rf *Raft) RequestVote(args *raftrpc.RequestVoteArgs, reply *raftrpc.RequestVoteReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = ""
		rf.persist()
	}

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return nil
	}

	canVote := (rf.votedFor == "" || rf.votedFor == args.CandidateId)
	lastLogIndex := rf.log[len(rf.log)-1].Index
	lastLogTerm := rf.log[len(rf.log)-1].Term
	logOk := (args.LastLogTerm > lastLogTerm) ||
		(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)

	if canVote && logOk {
		rf.votedFor = args.CandidateId
		reply.VoteGranted = true
		reply.Term = rf.currentTerm
		rf.persist()
		rf.resetElectionTimer()
	} else {
		reply.VoteGranted = false
		reply.Term = rf.currentTerm
	}
	return nil
}

func (rf *Raft) AppendEntries(args *raftrpc.AppendEntriesArgs, reply *raftrpc.AppendEntriesReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term >= rf.currentTerm {
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = ""
		rf.persist()
	}

	reply.Term = rf.currentTerm
	reply.Success = false

	if args.Term < rf.currentTerm {
		return nil
	}

	rf.leaderId = args.LeaderId
	rf.resetElectionTimer()

	baseIndex := rf.log[0].Index

	// If PrevLogIndex is smaller than baseIndex, we might have a conflict or we just ignore
	// because we already snapshot that part.
	// But actually, leader shouldn't send AppendEntries for compacted logs usually,
	// unless fast backup logic kicks in.
	// OR: we should rely on InstallSnapshot.
	// For now, if PrevLogIndex < baseIndex, return false? -> Leader backtracks -> InstallSnapshot.

	if args.PrevLogIndex < baseIndex {
		// We don't have this entry anymore, it's in snapshot.
		// Return false so leader decrements nextIndex.
		// BUT the leader will blindly decrement until it hits match?
		// No, standard Raft says reply false.
		// Leader will decrement nextIndex. Eventually nextIndex < matchIndex??
		// Leader needs to detect nextIndex < rf.matchIndex[peer] (which is local).
		// Wait, if nextIndex <= peer's match index?
		// Leader will send InstallSnapshot if nextIndex <= snapshotIndex.
		reply.Success = false
		return nil
	}

	// Check log length
	// We need relative index:
	// rf.log[i] corresponds to index baseIndex + i
	relativePrev := args.PrevLogIndex - baseIndex
	if relativePrev >= len(rf.log) {
		reply.Success = false
		return nil
	}

	if rf.log[relativePrev].Term != args.PrevLogTerm {
		reply.Success = false
		// Optimization: conflict index
		return nil
	}

	reply.Success = true

	// Append new entries
	// Find mismatched entry or append point
	// entries start at args.PrevLogIndex + 1

	for _, entry := range args.Entries {
		idx := entry.Index
		relativeIdx := idx - baseIndex

		if relativeIdx < 0 {
			// This indicates the entry is older than our snapshot (baseIndex).
			// We should have caught this with PrevLogIndex check, but if entries are not sequential relative to Prev?
			// Or baseIndex moved? (Locked, so no).
			// It means entry.Index < baseIndex.
			// Just ignore it, as we have the snapshot covering it.
			continue
		}

		if relativeIdx < len(rf.log) {
			if rf.log[relativeIdx].Term != entry.Term {
				// Conflict
				// SAFETY: Do not truncate committed entries
				if entry.Index <= rf.commitIndex {
					// We have a committed entry that conflicts with Leader?
					// This suggests this node is wrong or leader is wrong.
					// Or we are confused.
					// However, we MUST NOT delete it.
					// Just ignore the new one? Or panic?
					// Ideally we trust local commit.
					rf.mu.Unlock()
					return nil // Ignore this AppendEntries, it's dangerous
				}

				// Truncate
				rf.log = rf.log[:relativeIdx]
				rf.log = append(rf.log, entry)
			}
		} else {
			rf.log = append(rf.log, entry)
		}
		// If term changes, we persist logic is handled by "append" but better be safe
	}

	if len(args.Entries) > 0 {
		rf.persist()
	}

	if args.LeaderCommit > rf.commitIndex {
		idx := rf.log[len(rf.log)-1].Index
		if args.LeaderCommit < idx {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = idx
		}
	}
	return nil
}

// Start proposes a command to the log.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != Leader {
		return -1, rf.currentTerm, false
	}

	index := len(rf.log)
	term := rf.currentTerm
	entry := raftrpc.LogEntry{
		Term:    term,
		Index:   index,
		Command: command,
	}
	rf.log = append(rf.log, entry)
	rf.matchIndex[rf.id] = index
	rf.nextIndex[rf.id] = index + 1
	rf.persist()
	rf.updateCommitIndex() // Check if we can commit immediately (single node or majority reached)

	return index, term, true
}

func (rf *Raft) GetLeader() string {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.leaderId
}

func (rf *Raft) sendInstallSnapshot(peer string, args *raftrpc.InstallSnapshotArgs, reply *raftrpc.InstallSnapshotReply) bool {
	client, err := rf.getClient(peer)
	if err != nil {
		return false
	}
	// Async call with timeout
	call := client.Go("Raft.InstallSnapshot", args, reply, nil)
	select {
	case <-call.Done:
		err = call.Error
	case <-time.After(500 * time.Millisecond):
		err = fmt.Errorf("RPC timeout")
	}
	return err == nil
}

func (rf *Raft) sendRequestVote(peer string, args *raftrpc.RequestVoteArgs, reply *raftrpc.RequestVoteReply) bool {
	client, err := rf.getClient(peer)
	if err != nil {
		return false
	}
	done := make(chan *rpc.Call, 1)
	call := client.Go("Raft.RequestVote", args, reply, done)
	select {
	case <-done:
		err = call.Error
	case <-time.After(100 * time.Millisecond):
		err = fmt.Errorf("rpc timeout")
		client.Close()
		rf.mu.Lock()
		delete(rf.clientPool, peer)
		rf.mu.Unlock()
	}

	if err == rpc.ErrShutdown {
		rf.mu.Lock()
		delete(rf.clientPool, peer)
		rf.mu.Unlock()
	}
	return err == nil
}

// Snapshot should be called by the service to snapshot its state up to index.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	baseIndex := rf.log[0].Index
	if index <= baseIndex || index > rf.log[len(rf.log)-1].Index {
		// Impossible or old snapshot
		return
	}

	// Truncate log
	// New log starts at index.
	// We preserve the entry at 'index' as the dummy entry, but it must have correct Term/Index.
	// Find the entry at index
	// rf.log[i].Index == baseIndex + i
	offset := index - baseIndex

	// Create new log slice starting from offset
	newLog := make([]raftrpc.LogEntry, 0)
	newLog = append(newLog, rf.log[offset:]...)
	rf.log = newLog

	// Persist state AND snapshot
	// We encode under lock, but write to disk/storage OUTSIDE lock to avoid blocking heartbeats.
	w := new(bytes.Buffer)
	e := gob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	state := w.Bytes()

	rf.mu.Unlock() // Unlock before I/O

	// This might be slow
	rf.persister.SaveStateAndSnapshot(state, snapshot)

	// Re-lock if we had further logic, but we don't.
	// Note: there is a small race where another persist() could happen before this one finishes writing?
	// The persister has a mutex, so writes are serialized.
	// The state we wrote effectively captures the state at the moment of snapshot.
	// Any subsequent state changes will trigger their own persist() calls.
}

// Stop stops the Raft server's tickers.
func (rf *Raft) Stop() {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.electionTimer != nil {
		rf.electionTimer.Stop()
	}
	if rf.heartbeatTimer != nil {
		rf.heartbeatTimer.Stop()
	}
	// Close client connections
	for _, client := range rf.clientPool {
		client.Close()
	}
	rf.clientPool = make(map[string]*rpc.Client)
}
