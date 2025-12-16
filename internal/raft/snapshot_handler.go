package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"

	raftrpc "sharddb/internal/rpc"
)

func (rf *Raft) InstallSnapshot(args *raftrpc.InstallSnapshotArgs, reply *raftrpc.InstallSnapshotReply) error {
	rf.mu.Lock()

	reply.Term = rf.currentTerm

	if args.Term < rf.currentTerm {
		rf.mu.Unlock()
		return nil
	}

	if args.Term >= rf.currentTerm {
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = ""
		rf.persist()
	}

	rf.leaderId = args.LeaderId
	rf.resetElectionTimer()

	// Check if this snapshot is older than what we have
	baseIndex := rf.log[0].Index
	if args.LastIncludedIndex <= baseIndex {
		rf.mu.Unlock()
		return nil
	}

	// Prepare to switch state
	var newLog []raftrpc.LogEntry
	relativeIndex := args.LastIncludedIndex - baseIndex

	if relativeIndex < len(rf.log) && rf.log[relativeIndex].Term == args.LastIncludedTerm {
		// Retain suffix
		newLog = make([]raftrpc.LogEntry, 0)
		suffix := rf.log[relativeIndex:]
		newLog = append(newLog, suffix...)
	} else {
		// Discard entire log, creating a new dummy entry
		newLog = []raftrpc.LogEntry{{
			Term:  args.LastIncludedTerm,
			Index: args.LastIncludedIndex,
		}}
	}

	rf.log = newLog
	rf.commitIndex = max(rf.commitIndex, args.LastIncludedIndex)
	rf.lastApplied = max(rf.lastApplied, args.LastIncludedIndex)

	// Persist everything
	// Encode under lock, write outside lock
	w := new(bytes.Buffer)
	e := gob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log)
	state := w.Bytes()

	rf.mu.Unlock() // Unlock before I/O

	rf.persister.SaveStateAndSnapshot(state, args.Data)

	fmt.Printf("[%s] InstallSnapshot accepted from %s (LastIdx: %d)\n", rf.id, args.LeaderId, args.LastIncludedIndex)

	// Send to applier
	// Use a goroutine to avoid deadlock if channel is unbuffered/full,
	// BUT order matters. If we have subsequent AppendEntries, they might arrive?
	// But `InstallSnapshot` implies we are far behind.
	// It's safer to block?
	// If applier is stuck, we are stuck. That's better than out-of-order.
	// But we dropped the lock. So we can block.

	msg := raftrpc.LogEntry{
		IsSnapshot: true,
		Snapshot:   args.Data,
		Term:       args.LastIncludedTerm,
		Index:      args.LastIncludedIndex,
	}
	rf.applyCh <- msg

	return nil
}
