package rpc

// ClientRequest represents a request from a client to the shardDB cluster.
type ClientRequest struct {
	ClientId string
	Seq      int    // Monotonically increasing sequence number per client
	Op       string // "GET", "PUT"
	Key      string
	Value    string
}

// ClientReply represents the response to a ClientRequest.
type ClientReply struct {
	Err        string // Empty if success
	Value      string // For GET
	LeaderHint string // Address of the leader if NotLeader error
}

const (
	ErrNotLeader = "NotLeader"
	ErrTimeout   = "Timeout"
)
