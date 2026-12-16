// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub"
)

// Wait until JetStream has sent the whole batch, including deliveries that
// have not yet crossed the driver's handoff to Go Cloud.
func waitForPending(t *testing.T, ctx context.Context, h *harness, stream, name string, count int) {
	t.Helper()
	for {
		info, err := h.consumerInfo(ctx, stream, name)
		if err != nil {
			t.Fatal(err)
		}
		if info.NumAckPending == count {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("pending = %d, want %d", info.NumAckPending, count)
		case <-time.After(time.Millisecond):
		}
	}
}

func TestShutdownDeliveryOwnership(t *testing.T) {
	for _, tc := range []struct {
		name  string
		mode  SubscriptionMode
		group string
	}{
		{"pull", SubscriptionModePull, ""}, {"push", SubscriptionModePush, ""}, {"queue", SubscriptionModePush, "workers"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := startHarness(t, tc.mode)
			stream := streamTopicNameReplacer.Replace(t.Name())
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			opts := &SubscriptionOptions{DurableName: "reader", AckWait: time.Minute}
			if tc.mode == SubscriptionModePull {
				opts.PullOptions.MaxRequestBatch = 3
			} else {
				opts.PushOptions.DeliveryGroup = tc.group
			}
			open := func() *pubsub.Subscription {
				t.Helper()
				var sub *pubsub.Subscription
				var err error
				if tc.mode == SubscriptionModePull {
					sub, err = OpenPullSubscription(h.modern, stream, "reader", opts)
				} else {
					sub, err = OpenPushSubscription(h.modern, stream, opts)
				}
				if err != nil {
					t.Fatal(err)
				}
				return sub
			}
			first := open()
			defer first.Shutdown(ctx)
			for _, body := range []string{"processing", "buffered1", "buffered2"} {
				if _, err := h.modern.Publish(ctx, stream, []byte(body)); err != nil {
					t.Fatal(err)
				}
			}
			held, err := first.Receive(ctx)
			if err != nil {
				t.Fatal(err)
			}
			// Deliberately keep this delivery outstanding across shutdown.
			defer held.Ack()
			if string(held.Body) != "processing" {
				t.Fatalf("unexpected first delivery %q", held.Body)
			}
			// Observe the exact delivery reply subject. A spurious NACK must
			// fail this test even if no worker has received the redelivery yet.
			var native jetstream.Msg
			if !held.As(&native) {
				t.Fatal("missing native delivery")
			}
			dispositions, err := h.nc.SubscribeSync(native.Reply())
			if err != nil {
				t.Fatal(err)
			}
			defer dispositions.Unsubscribe()
			waitForPending(t, ctx, h, stream, "reader", 3)
			var next *pubsub.Subscription
			if tc.group != "" {
				next = open()
				defer next.Shutdown(ctx)
			}
			if err := first.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			if err := h.nc.FlushWithContext(ctx); err != nil {
				t.Fatal(err)
			}
			if pending, _, err := dispositions.Pending(); err != nil || pending != 0 {
				t.Fatalf("shutdown sent %d dispositions for application delivery (err %v)", pending, err)
			}
			if next == nil {
				next = open()
				defer next.Shutdown(ctx)
			}
			seen := map[string]bool{}
			for range 2 {
				m, err := next.Receive(ctx)
				if err != nil {
					t.Fatal(err)
				}
				m.Ack()
				body := string(m.Body)
				if (body != "buffered1" && body != "buffered2") || seen[body] {
					t.Fatalf("unexpected redelivery %q", body)
				}
				seen[body] = true
			}
			if err := next.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			info, err := h.consumerInfo(ctx, stream, "reader")
			if err != nil {
				t.Fatal(err)
			}
			if info.NumAckPending != 1 || info.Delivered.Consumer != 5 {
				t.Fatalf("expected only application delivery outstanding: %+v", info)
			}
		})
	}
}

// Drop the confirmation for a NACK issued by Close itself.
func TestPushDrainInterruption(t *testing.T) {
	t.Parallel()
	h := startHarness(t, SubscriptionModePush)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	fault := &requestFaultDialer{loseReply: true, cut: make(chan struct{})}
	nc, err := nats.Connect(h.s.ClientURL(), nats.SetCustomDialer(fault), nats.ReconnectWait(10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := OpenPushSubscription(js, t.Name(), &SubscriptionOptions{DurableName: "reader", AckWait: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Shutdown(ctx)
	if _, err := js.Publish(ctx, t.Name(), []byte("waiting")); err != nil {
		t.Fatal(err)
	}
	waitForPending(t, ctx, h, t.Name(), "reader", 1)
	if err := nc.FlushWithContext(ctx); err != nil {
		t.Fatal(err)
	}
	err = sub.Shutdown(ctx)
	select {
	case <-fault.cut:
	default:
		t.Fatal("shutdown never attempted a confirmed NACK")
	}
	if ctx.Err() != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected bounded drain timeout, got %v (caller %v)", err, ctx.Err())
	}
	resumed, err := OpenPushSubscription(h.modern, t.Name(), &SubscriptionOptions{DurableName: "reader"})
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.Shutdown(ctx)
	meta := receiveAfterFault(t, ctx, resumed, "waiting")
	if meta.NumDelivered != 2 {
		t.Fatalf("unexpected delivery count %d", meta.NumDelivered)
	}
}

// A closed transport can make a stopped iterator look like a clean drain.
// The broker still has a pending delivery and no NACK could be confirmed.
func TestDurableDrainClosedConnection(t *testing.T) {
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		t.Run(mode.String(), func(t *testing.T) {
			h := startHarness(t, mode)
			stream := streamTopicNameReplacer.Replace(t.Name())
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			opts := &SubscriptionOptions{Mode: mode, DurableName: "reader"}
			if mode == SubscriptionModePull {
				opts.PullOptions.MaxRequestBatch = 2
			}
			ds, err := openSubscription(h.modern, stream, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer ds.Close()
			for range 2 {
				if _, err := h.modern.Publish(ctx, stream, []byte("waiting")); err != nil {
					t.Fatal(err)
				}
			}
			if msgs, err := ds.ReceiveBatch(ctx, 1); err != nil || len(msgs) != 1 {
				t.Fatalf("first delivery: %v, %v", msgs, err)
			}
			waitForPending(t, ctx, h, stream, "reader", 2)
			h.nc.Close()
			lifecycleCloseCalls(t, ds.Close, true, nats.ErrConnectionClosed)
		})
	}
}
