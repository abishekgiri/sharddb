package cluster

import (
	"hash/fnv"
)

// ShardID is an integer identifier for a shard.
type ShardID int

// Config holds the static configuration for the cluster in Phase 3.
type Config struct {
	// N is the number of shards.
	N int
	// Shards maps ShardID to a list of replica addresses.
	Shards map[int][]string
}

// DefaultConfig returns the hardcoded configuration for Phase 3.
// We assume 2 shards with 3 replicas each for the standard setup.
func DefaultConfig() *Config {
	return &Config{
		N: 2,
		Shards: map[int][]string{
			0: {"127.0.0.1:10001", "127.0.0.1:10002", "127.0.0.1:10003"},
			1: {"127.0.0.1:10004", "127.0.0.1:10005", "127.0.0.1:10006"},
		},
	}
}

// GetShard computes the target shard for a given key.
func (c *Config) GetShard(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32()) % c.N
}
