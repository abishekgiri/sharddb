package router

import (
	"log"
	"net"
	"net/rpc"
	"sync"
	"time"

	"sharddb/internal/cluster"
	raftrpc "sharddb/internal/rpc"
)

// Router handles client requests and routes them to the correct shard.
type Router struct {
	mu          sync.RWMutex
	config      *cluster.Config
	leaderCache map[int]string // ShardID -> Leader Address
	clients     map[string]*rpc.Client
}

func NewRouter(cfg *cluster.Config) *Router {
	return &Router{
		config:      cfg,
		leaderCache: make(map[int]string),
		clients:     make(map[string]*rpc.Client),
	}
}

// Route handles a request, retrying until success or definitive failure.
func (r *Router) Route(req *raftrpc.ClientRequest) (*raftrpc.ClientReply, error) {
	shardID := r.config.GetShard(req.Key)
	start := time.Now()

	for {
		if time.Since(start) > 5*time.Second {
			return &raftrpc.ClientReply{Err: "ShardUnavailable"}, nil
		}
		// 1. Get Leader Address
		r.mu.RLock()
		leaderAddr, ok := r.leaderCache[shardID]
		r.mu.RUnlock()

		if !ok || leaderAddr == "" {
			// Pick random replica
			replicas := r.config.Shards[shardID]
			if len(replicas) == 0 {
				return &raftrpc.ClientReply{Err: "ShardUnavailable"}, nil
			}
			leaderAddr = replicas[0] // Simplify: just pick first for now, or random
		}

		// 2. Send RPC
		reply := &raftrpc.ClientReply{}
		err := r.call(leaderAddr, "Shard.SubmitRequest", req, reply)

		if err != nil {
			// RPC Error (Network/Unreachable)
			// Invalidate cache and retry
			log.Printf("RPC Error to %s: %v", leaderAddr, err)
			r.mu.Lock()
			if r.leaderCache[shardID] == leaderAddr {
				delete(r.leaderCache, shardID)
			}
			r.mu.Unlock()
			time.Sleep(100 * time.Millisecond)
			continue
		}

		// 3. Check Application Error
		if reply.Err == raftrpc.ErrNotLeader {
			// Update hint if provided
			if reply.LeaderHint != "" {
				r.mu.Lock()
				r.leaderCache[shardID] = reply.LeaderHint
				r.mu.Unlock()
			} else {
				// No hint, invalidate
				r.mu.Lock()
				delete(r.leaderCache, shardID)
				r.mu.Unlock()
			}
			// Retry immediately
			continue
		}

		if reply.Err == raftrpc.ErrTimeout {
			// Leader might have failed or partitioned
			// Invalidate and retry
			r.mu.Lock()
			delete(r.leaderCache, shardID)
			r.mu.Unlock()
			continue
		}

		// Success or other error
		return reply, nil
	}
}

func (r *Router) call(addr string, method string, args interface{}, reply interface{}) error {
	r.mu.Lock()
	client, ok := r.clients[addr]
	if !ok {
		// Dial with timeout and wrap with TimeoutConn
		conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if err != nil {
			r.mu.Unlock()
			return err
		}
		tConn := raftrpc.NewTimeoutConn(conn, 2*time.Second)
		c := rpc.NewClient(tConn)
		r.clients[addr] = c
		client = c
	}
	r.mu.Unlock()

	err := client.Call(method, args, reply)
	if err == rpc.ErrShutdown {
		r.mu.Lock()
		delete(r.clients, addr)
		r.mu.Unlock()
	}
	return err
}
