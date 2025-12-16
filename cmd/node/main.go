package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/rpc"
	"strings"
	"time"

	"sharddb/internal/node"
	raftrpc "sharddb/internal/rpc"
)

func main() {
	id := flag.String("id", "", "Node ID (host:port)")
	peersStr := flag.String("peers", "", "Comma-separated list of peer IDs (host:port)")
	shardID := flag.Int("shard", 0, "Shard ID (0 or 1)")
	flag.Parse()

	if *id == "" {
		log.Fatal("Must specify -id")
	}

	peers := []string{}
	if *peersStr != "" {
		peers = strings.Split(*peersStr, ",")
	}
	// Create Node
	n := node.NewNode(*id, peers, *shardID, ".")
	n.Run()

	// Register Raft RPC
	err := rpc.Register(n.GetRaft())
	if err != nil {
		log.Fatal("Error registering Raft RPC:", err)
	}

	// Register Client RPC (on same port, different service name)
	// We register the Node itself as "Client" service? or "Shard"?
	err = rpc.RegisterName("Shard", n)
	if err != nil {
		log.Fatal("Error registering Shard RPC:", err)
	}

	rpc.HandleHTTP()

	port := strings.Split(*id, ":")[1]
	l, err := net.Listen("tcp", ":"+port)
	if err != nil {
		log.Fatal("listen error:", err)
	}

	fmt.Printf("Node %s starting on port %s...\n", *id, port)

	fmt.Printf("Node %s starting on port %s...\n", *id, port)

	// Replace http.Serve with manual Accept loop to enforce timeouts
	// and handle raw TCP RPC correctly.
	for {
		conn, err := l.Accept()
		if err != nil {
			log.Printf("Accept error: %v", err)
			continue
		}
		// Wrap with aggressive timeout (2s)
		// If no Read/Write happens for 2s, close connection.
		// Heartbeats are ~150ms, so 2s is generous but safe for chaos.
		tConn := raftrpc.NewTimeoutConn(conn, 2*time.Second)
		go rpc.ServeConn(tConn)
	}
}
