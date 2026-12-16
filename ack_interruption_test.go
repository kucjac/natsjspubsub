// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"gocloud.dev/pubsub"
)

// Interrupt only the first connection. Reconnects and the independent broker
// observer use ordinary loopback TCP connections.
type ackFaultDialer struct {
	loseReply bool
	first     atomic.Bool
	cut       chan struct{}
}

func (d *ackFaultDialer) Dial(network, address string) (net.Conn, error) {
	c, err := net.DialTimeout(network, address, 2*time.Second)
	if err != nil || !d.first.CompareAndSwap(false, true) {
		return c, err
	}
	return &ackFaultConn{Conn: c, fault: d}, nil
}

type ackFaultConn struct {
	net.Conn
	fault       *ackFaultDialer
	replyPrefix atomic.Pointer[[]byte]
}

func (c *ackFaultConn) Write(p []byte) (int, error) {
	if i := bytes.Index(p, []byte("PUB $JS.ACK.")); i >= 0 {
		if !c.fault.loseReply {
			// Model a write accepted by the local socket but lost before delivery.
			c.Close()
			close(c.fault.cut)
			return len(p), nil
		}
		// PUB <ack subject> <reply inbox> <length>. Match the inbox so
		// a concurrent PING or fetch status cannot trigger this fault.
		line, _, _ := bytes.Cut(p[i:], []byte("\r\n"))
		fields := bytes.Fields(line)
		if len(fields) != 4 {
			return 0, errors.New("expected acknowledgment request with a reply inbox")
		}
		prefix := []byte("MSG " + string(fields[2]) + " ")
		c.replyPrefix.Store(&prefix)
	}
	return c.Conn.Write(p)
}

func (c *ackFaultConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	// Withhold inbound data once the request is sent. The confirmation
	// may be split across TCP reads, so retain the possible prefix.
	if prefix := c.replyPrefix.Load(); prefix != nil {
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

func TestAckInterruption(t *testing.T) {
	for _, tc := range []struct {
		name            string
		mode            SubscriptionMode
		loseReply, nack bool
	}{
		{"pull_lost_ack", SubscriptionModePull, false, false},
		{"pull_lost_confirmation", SubscriptionModePull, true, false},
		{"pull_lost_nack", SubscriptionModePull, false, true},
		{"push_lost_ack", SubscriptionModePush, false, false},
		{"push_lost_confirmation", SubscriptionModePush, true, false},
		{"push_lost_nack", SubscriptionModePush, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := startHarness(t, tc.mode)
			subject := streamTopicNameReplacer.Replace(t.Name())
			fault := &ackFaultDialer{loseReply: tc.loseReply, cut: make(chan struct{})}
			nc, err := nats.Connect(h.s.ClientURL(), nats.SetCustomDialer(fault), nats.ReconnectWait(10*time.Millisecond), nats.ReconnectJitter(0, 0))
			if err != nil {
				t.Fatal(err)
			}
			defer nc.Close()
			js, err := nc.JetStream()
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			const consumer = "reader"
			open := func() (*pubsub.Subscription, error) {
				opts := &SubscriptionOptions{DurableName: consumer, AckWait: time.Second}
				if tc.mode == SubscriptionModePush {
					return OpenPushSubscription(js, subject, opts)
				}
				return OpenPullSubscription(js, subject, consumer, opts)
			}
			sub, err := open()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := h.js.Publish(subject, []byte("original")); err != nil {
				t.Fatal(err)
			}
			msg, err := sub.Receive(ctx)
			if err != nil {
				t.Fatal(err)
			}
			reconnected := nc.StatusChanged(nats.CONNECTED)
			defer nc.RemoveStatusListener(reconnected)
			if tc.nack {
				msg.Nack()
			} else {
				msg.Ack()
			}
			select {
			case <-fault.cut:
			case <-ctx.Done():
				t.Fatal("no acknowledgment on wire")
			}
			select {
			case <-reconnected:
			case <-ctx.Done():
				t.Fatal("client failed to reconnect")
			}
			// Ack and Nack queue background work. Shutdown must report the missing
			// confirmation without relying on cancellation of the caller's context.
			shutdownCtx, stop := context.WithTimeout(ctx, 8*time.Second)
			defer stop()
			err = sub.Shutdown(shutdownCtx)
			if shutdownCtx.Err() != nil {
				t.Fatalf("acknowledgment blocked shutdown until caller timeout: %v", err)
			}
			if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, nats.ErrDisconnected) {
				t.Fatalf("missing confirmation: Shutdown returned %v", err)
			}
			info, err := h.js.ConsumerInfo(subject, consumer)
			if err != nil {
				t.Fatal(err)
			}
			if tc.loseReply {
				if info.AckFloor.Stream != 1 || info.NumAckPending != 0 {
					t.Fatalf("server did not commit ACK: %+v", info)
				}
			} else if info.AckFloor.Stream != 0 || info.NumAckPending != 1 {
				t.Fatalf("lost request changed ACK state: %+v", info)
			}
			recovered, err := open()
			if err != nil {
				t.Fatal(err)
			}
			if !tc.loseReply {
				m := receiveAfterFault(t, ctx, recovered, "original")
				if m.Sequence.Stream != 1 || m.NumDelivered < 2 {
					t.Fatalf("expected redelivery of original: %+v", m)
				}
			}
			if _, err := h.js.Publish(subject, []byte("next")); err != nil {
				t.Fatal(err)
			}
			m := receiveAfterFault(t, ctx, recovered, "next")
			if m.Sequence.Stream != 2 || m.NumDelivered != 1 {
				t.Fatalf("unexpected next delivery: %+v", m)
			}
			if err := recovered.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			info, err = h.js.ConsumerInfo(subject, consumer)
			if err != nil {
				t.Fatal(err)
			}
			if info.AckFloor.Stream != 2 || info.NumAckPending != 0 {
				t.Fatalf("incomplete recovery: %+v", info)
			}
		})
	}
}

func receiveAfterFault(t *testing.T, ctx context.Context, sub *pubsub.Subscription, want string) *nats.MsgMetadata {
	t.Helper()
	msg, err := sub.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if string(msg.Body) != want {
		msg.Nack()
		t.Fatalf("got %q, want %q", msg.Body, want)
	}
	var native *nats.Msg
	if !msg.As(&native) {
		t.Fatal("missing native message")
	}
	meta, err := native.Metadata()
	if err != nil {
		t.Fatal(err)
	}
	msg.Ack()
	return meta
}
