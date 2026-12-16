// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"bytes"
	"errors"
	"net"
	"sync/atomic"
	"time"
)

// Interrupt only the first connection. Reconnects and the independent broker
// observer use ordinary loopback TCP connections.
type requestFaultDialer struct {
	// An empty subject targets ACK and NACK requests. A nonempty one
	// targets a header-bearing publish to that exact subject.
	subject   string
	loseReply bool
	// When set, delay incoming data after the publish instead of dropping it.
	resumeReply <-chan struct{}
	first       atomic.Bool
	cut         chan struct{}
}

func (d *requestFaultDialer) Dial(network, address string) (net.Conn, error) {
	c, err := net.DialTimeout(network, address, 2*time.Second)
	if err != nil || !d.first.CompareAndSwap(false, true) {
		return c, err
	}
	return &requestFaultConn{Conn: c, fault: d}, nil
}

type requestFaultConn struct {
	net.Conn
	fault       *requestFaultDialer
	replyPrefix atomic.Pointer[[]byte]
}

func (c *requestFaultConn) Write(p []byte) (int, error) {
	command, fieldsWanted := "PUB $JS.ACK.", 4
	if c.fault.subject != "" {
		command, fieldsWanted = "HPUB "+c.fault.subject+" ", 5
	}
	if i := bytes.Index(p, []byte(command)); i >= 0 {
		line, _, _ := bytes.Cut(p[i:], []byte("\r\n"))
		fields := bytes.Fields(line)
		if len(fields) != fieldsWanted {
			return 0, errors.New("expected request with reply inbox")
		}
		if !c.fault.loseReply && c.fault.resumeReply == nil {
			// Model a write accepted by the local socket but lost before delivery.
			c.Close()
			close(c.fault.cut)
			return len(p), nil
		}
		// Match the inbox so unrelated traffic cannot trigger the fault.
		prefix := []byte("MSG " + string(fields[2]) + " ")
		c.replyPrefix.Store(&prefix)
	}
	return c.Conn.Write(p)
}

func (c *requestFaultConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	// Withhold inbound data once the request is sent. The confirmation
	// may be split across TCP reads, so retain the possible prefix.
	if prefix := c.replyPrefix.Load(); prefix != nil {
		if c.fault.resumeReply != nil {
			<-c.fault.resumeReply
			return n, err
		}
		var tail []byte
		for n > 0 {
			tail = append(tail, p[:n]...)
			if bytes.Contains(tail, *prefix) {
				c.Close()
				close(c.fault.cut)
				return 0, net.ErrClosed
			}
			if err != nil {
				return 0, err
			}
			if len(tail) > len(*prefix) {
				tail = tail[len(tail)-len(*prefix):]
			}
			n, err = c.Conn.Read(p)
		}
	}
	return n, err
}
