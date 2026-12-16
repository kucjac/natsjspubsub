// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"bufio"
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub"
	"gocloud.dev/pubsub/driver"
)

func TestAvailablePullBatch(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	ds, err := openSubscription(h.modern, t.Name(), &SubscriptionOptions{PullOptions: PullSubscriptionOptions{MaxRequestBatch: 8}})
	if err != nil {
		t.Fatal(err)
	}
	defer ds.Close()
	// A single queued message must not wait for the other seven. Accumulate
	// several polls so one slow scheduling interval does not fail the test.
	start := time.Now()
	for range 5 {
		if _, err := h.modern.Publish(t.Context(), t.Name(), []byte("ready")); err != nil {
			t.Fatal(err)
		}
		msgs, err := ds.ReceiveBatch(t.Context(), 8)
		if err != nil || len(msgs) != 1 {
			t.Fatalf("got %d messages, %v", len(msgs), err)
		}
		if err := ds.SendAcks(t.Context(), []driver.AckID{msgs[0].AckID}); err != nil {
			t.Fatal(err)
		}
	}
	if elapsed := time.Since(start); elapsed > 3*noMessagesPollDuration {
		t.Fatalf("five available partial batches took %v", elapsed)
	}
}

func TestPullByteLimit(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	ds, err := openSubscription(h.modern, t.Name(), &SubscriptionOptions{PullOptions: PullSubscriptionOptions{MaxRequestBatch: 4, MaxRequestBytes: 1024}})
	if err != nil {
		t.Fatal(err)
	}
	defer ds.Close()
	for i, size := range []int{600, 600, 1600} {
		body := make([]byte, size)
		body[0] = byte(i)
		if _, err := h.modern.Publish(t.Context(), t.Name(), body); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 2 {
		msgs, err := ds.ReceiveBatch(t.Context(), 4)
		if err != nil || len(msgs) != 1 || len(msgs[0].Body) != 600 || msgs[0].Body[0] != byte(i) {
			t.Fatalf("fetch %d: got %d messages, %v", i, len(msgs), err)
		}
		if err := ds.SendAcks(t.Context(), []driver.AckID{msgs[0].AckID}); err != nil {
			t.Fatal(err)
		}
	}
	// An oversized message must remain a terminal fetch error.
	before := h.nc.Stats().OutMsgs
	msgs, err := ds.ReceiveBatch(t.Context(), 4)
	if len(msgs) != 0 || err == nil || !errors.Is(err, jetstream.ErrMaxBytesExceeded) || ds.IsRetryable(err) {
		t.Fatalf("oversized message: got %d messages, %v", len(msgs), err)
	}
	if n := h.nc.Stats().OutMsgs - before; n > 8 {
		t.Fatalf("oversized message triggered %d requests", n)
	}
}

func TestReceiveDeadline(t *testing.T) {
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		t.Run(mode.String(), func(t *testing.T) {
			h := startHarness(t, mode)
			ds, _, err := h.CreateSubscription(t.Context(), nil, t.Name())
			if err != nil {
				t.Fatal(err)
			}
			defer ds.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			if msgs, err := ds.ReceiveBatch(ctx, 1); len(msgs) != 0 || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("got %d messages, %v", len(msgs), err)
			}
		})
	}
}

func TestPushReadyDeliveries(t *testing.T) {
	h := startHarness(t, SubscriptionModePush)
	ds, _, err := h.CreateSubscription(t.Context(), nil, t.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer ds.Close()
	const count = 16
	for i := range count {
		if _, err := h.modern.Publish(t.Context(), t.Name(), []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	for i := range count {
		msgs, err := ds.ReceiveBatch(ctx, 1)
		if err != nil || len(msgs) != 1 || len(msgs[0].Body) != 1 || msgs[0].Body[0] != byte(i) {
			t.Fatalf("delivery %d: got %d messages, %v", i, len(msgs), err)
		}
		if err := ds.SendAcks(ctx, []driver.AckID{msgs[0].AckID}); err != nil {
			t.Fatal(err)
		}
	}
}

// partialDialer pauses the first connection after one complete delivery.
// JetStream may send the payload and end-of-batch status in one TCP read.
type partialDialer struct {
	once    sync.Once
	release chan struct{}
}

func (d *partialDialer) Dial(network, address string) (net.Conn, error) {
	c, err := net.DialTimeout(network, address, 2*time.Second)
	if err != nil {
		return nil, err
	}
	d.once.Do(func() { c = &partialConn{Conn: c, reader: bufio.NewReader(c), release: d.release} })
	return c, nil
}

type partialConn struct {
	net.Conn
	reader  *bufio.Reader
	release <-chan struct{}
	pending []byte
	paused  bool
}

func (c *partialConn) Read(p []byte) (int, error) {
	if len(c.pending) == 0 {
		if c.paused {
			<-c.release
			c.paused = false
		}
		line, err := c.reader.ReadBytes('\n')
		if err != nil {
			return 0, err
		}
		c.pending = line
		c.paused = string(line) == "partial\r\n"
	}
	n := copy(p, c.pending)
	c.pending = c.pending[n:]
	return n, nil
}

func TestPartialPull(t *testing.T) {
	for _, scenario := range []string{"expiry", "disconnect"} {
		t.Run(scenario, func(t *testing.T) {
			h := startHarness(t, SubscriptionModePull)
			subject := streamTopicNameReplacer.Replace(t.Name())
			fault := &partialDialer{release: make(chan struct{})}
			nc, err := nats.Connect(h.s.ClientURL(), nats.SetCustomDialer(fault), nats.ReconnectWait(10*time.Millisecond))
			if err != nil {
				t.Fatal(err)
			}
			defer nc.Close()
			release := sync.OnceFunc(func() { close(fault.release) })
			defer release()
			js, err := jetstream.New(nc)
			if err != nil {
				t.Fatal(err)
			}
			ds, err := openSubscription(js, subject, &SubscriptionOptions{DurableName: "reader", PullOptions: PullSubscriptionOptions{MaxRequestBatch: 8}})
			if err != nil {
				t.Fatal(err)
			}
			defer ds.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if _, err := h.modern.Publish(t.Context(), subject, []byte("partial")); err != nil {
				t.Fatal(err)
			}
			type result struct {
				msgs []*driver.Message
				err  error
			}
			done := make(chan result, 1)
			go func() { msgs, err := ds.ReceiveBatch(ctx, 8); done <- result{msgs, err} }()
			// The iterator hands out an available delivery before the server's
			// end-of-batch status, even when that status is withheld.
			var r result
			select {
			case r = <-done:
			case <-ctx.Done():
				t.Fatal("available delivery waited for batch status")
			}
			next := make(chan result, 1)
			go func() { msgs, err := ds.ReceiveBatch(ctx, 1); next <- result{msgs, err} }()
			if scenario == "expiry" {
				time.Sleep(noMessagesPollDuration + 20*time.Millisecond)
			}
			if scenario == "disconnect" {
				connected := nc.StatusChanged(nats.CONNECTED)
				defer nc.RemoveStatusListener(connected)
				if err := nc.ForceReconnect(); err != nil {
					t.Fatal(err)
				}
				release()
				select {
				case <-connected:
				case <-ctx.Done():
					t.Fatal("reconnect timed out")
				}
			}
			release()
			if r.err != nil || len(r.msgs) != 1 || string(r.msgs[0].Body) != "partial" {
				t.Fatalf("partial fetch: got %d messages, %v", len(r.msgs), r.err)
			}
			if err := ds.SendAcks(ctx, []driver.AckID{r.msgs[0].AckID}); err != nil {
				t.Fatal(err)
			}
			if _, err := h.modern.Publish(t.Context(), subject, []byte("next")); err != nil {
				t.Fatal(err)
			}
			nextResult := <-next
			msgs, err := nextResult.msgs, nextResult.err
			// Idle polling may finish before the next publication.
			if err == nil && len(msgs) == 0 {
				msgs, err = ds.ReceiveBatch(ctx, 1)
			}
			if err != nil || len(msgs) != 1 || string(msgs[0].Body) != "next" {
				t.Fatalf("next fetch: got %d messages, %v", len(msgs), err)
			}
			if err := ds.SendAcks(ctx, []driver.AckID{msgs[0].AckID}); err != nil {
				t.Fatal(err)
			}
			info, err := h.consumerInfo(t.Context(), subject, "reader")
			if err != nil {
				t.Fatal(err)
			}
			if info.AckFloor.Stream != 2 || info.NumAckPending != 0 {
				t.Fatalf("unexpected consumer progress: %+v", info)
			}
		})
	}
}

// Ask the iterator to prefetch three messages, then consume only two.
// Shutdown must NACK prefetched messages that Receive never handed out.
func TestBufferedPullShutdown(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	opts := &SubscriptionOptions{AckWait: time.Minute, PullOptions: PullSubscriptionOptions{MaxRequestBatch: 3}}
	open := func() *pubsub.Subscription {
		t.Helper()
		sub, err := OpenPullSubscription(h.modern, t.Name(), "reader", opts)
		if err != nil {
			t.Fatal(err)
		}
		return sub
	}
	sub := open()
	defer sub.Shutdown(ctx)
	for i := range 3 {
		if _, err := h.modern.Publish(t.Context(), t.Name(), []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 2 {
		msg, err := sub.Receive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(msg.Body) != 1 || msg.Body[0] != byte(i) {
			t.Fatalf("message %d: %v", i, msg.Body)
		}
		msg.Ack()
	}
	var info *jetstream.ConsumerInfo
	var err error
	for {
		info, err = h.consumerInfo(t.Context(), t.Name(), "reader")
		if err != nil {
			t.Fatal(err)
		}
		if info.Delivered.Stream == 3 {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("third message was not prefetched: %+v", info)
		}
		time.Sleep(time.Millisecond)
	}
	if err := sub.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	resumed := open()
	defer resumed.Shutdown(ctx)
	msg, err := resumed.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var native jetstream.Msg
	if !msg.As(&native) {
		t.Fatal("missing native message")
	}
	meta, err := native.Metadata()
	if err != nil {
		t.Fatal(err)
	}
	if meta.Sequence.Stream != 3 || meta.NumDelivered != 2 {
		t.Fatalf("expected redelivery of buffered message: %+v", meta)
	}
	msg.Ack()
	if err := resumed.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	info, err = h.consumerInfo(t.Context(), t.Name(), "reader")
	if err != nil {
		t.Fatal(err)
	}
	if info.AckFloor.Stream != 3 || info.NumAckPending != 0 {
		t.Fatalf("unexpected progress: %+v", info)
	}
}

// A delivery may arrive between a poll timeout and the consumer-info reply.
// NumWaiting then falls to zero while the local iterator holds the message.
func TestDeliveryDuringConsumerLookup(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	var once sync.Once
	client := consumerClient{JetStream: h.modern, wrap: func(c jetstream.Consumer) jetstream.Consumer {
		return lookupConsumer{Consumer: c, info: func(ctx context.Context) (*jetstream.ConsumerInfo, error) {
			once.Do(func() {
				if _, err := h.modern.Publish(ctx, t.Name(), []byte("late")); err != nil {
					t.Error(err)
				}
			})
			for {
				info, err := c.Info(ctx)
				if err != nil || info.NumWaiting == 0 && info.NumAckPending == 1 {
					return info, err
				}
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
			}
		}}
	}}
	sub, err := OpenPullSubscription(client, t.Name(), "race", &SubscriptionOptions{AckWait: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	defer sub.Shutdown(ctx)
	msg, err := sub.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if string(msg.Body) != "late" {
		t.Fatalf("got %q", msg.Body)
	}
	msg.Ack()
}

func TestPushCustomInbox(t *testing.T) {
	h := startHarness(t, SubscriptionModePush)
	nc, err := nats.Connect(h.s.ClientURL(), nats.CustomInboxPrefix("APP"))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := OpenPushSubscription(js, t.Name(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Shutdown(t.Context())
	var push jetstream.PushConsumer
	if !sub.As(&push) || !strings.HasPrefix(push.CachedInfo().Config.DeliverSubject, "APP.") {
		t.Fatal("delivery did not use configured inbox prefix")
	}
}
