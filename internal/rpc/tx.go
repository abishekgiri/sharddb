package rpc

// TxID is a unique identifier for a transaction.
type TxID string

// Transaction States for 2PC
const (
	TxPrepared  = "Prepared"
	TxCommitted = "Committed"
	TxAborted   = "Aborted"
)

// TxOp represents a single operation within a transaction (subset of ClientRequest)
type TxOp struct {
	Key   string
	Op    string // "PUT", "GET"
	Value string
}

// TxPrepareArgs are sent by the Coordinator to Participants.
// Now atomic per shard.
type TxPrepareArgs struct {
	TxID string
	Ops  []TxOp
}

// TxPrepareReply response from Participant.
type TxPrepareReply struct {
	Vote       string // "YES" or "NO"
	Err        string
	LeaderHint string
}

// TxDecisionArgs sent by Coordinator to Participants (Commit or Abort).
type TxDecisionArgs struct {
	TxID     string
	Decision string // "Commit" or "Abort"
}

// TxDecisionReply response (ack).
type TxDecisionReply struct {
	Err        string
	LeaderHint string
}
