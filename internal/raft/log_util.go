package raft

// getLastLogIndex returns the index of the last entry in the log.
// It handles the case where the log is empty (only dummy entry) or full.
func (rf *Raft) getLastLogIndex() int {
	return rf.log[len(rf.log)-1].Index
}

// getLastLogTerm returns the term of the last entry in the log.
func (rf *Raft) getLastLogTerm() int {
	return rf.log[len(rf.log)-1].Term
}
