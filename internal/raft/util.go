package raft

func (rf *Raft) GetId() string {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.id
}
