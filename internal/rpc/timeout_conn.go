package rpc

import (
	"net"
	"time"
)

// TimeoutConn wraps a net.Conn and updates deadlines on every Read/Write.
// This ensures that idle or stuck connections are closed, freeing resources.
type TimeoutConn struct {
	net.Conn
	Timeout time.Duration
}

func NewTimeoutConn(conn net.Conn, timeout time.Duration) *TimeoutConn {
	// Set initial deadline
	conn.SetDeadline(time.Now().Add(timeout))
	return &TimeoutConn{
		Conn:    conn,
		Timeout: timeout,
	}
}

func (c *TimeoutConn) Read(b []byte) (n int, err error) {
	// Extend deadline
	c.Conn.SetReadDeadline(time.Now().Add(c.Timeout))
	return c.Conn.Read(b)
}

func (c *TimeoutConn) Write(b []byte) (n int, err error) {
	// Extend deadline
	c.Conn.SetWriteDeadline(time.Now().Add(c.Timeout))
	return c.Conn.Write(b)
}
