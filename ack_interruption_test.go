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

func TestAckInterruption(t *testing.T) {
	for _, tc := range []struct {
		name            string
		mode            SubscriptionMode
		loseReply, nack bool
	}{
		{"pull_lost_ack", SubscriptionModePull, false, false},
		{"pull_lost_confirmation", SubscriptionModePull, true, false},
		{"pull_lost_nack", SubscriptionModePull, false, true},
		{"pull_lost_nack_confirmation", SubscriptionModePull, true, true},
		{"push_lost_ack", SubscriptionModePush, false, false},
		{"push_lost_confirmation", SubscriptionModePush, true, false},
		{"push_lost_nack", SubscriptionModePush, false, true},
		{"push_lost_nack_confirmation", SubscriptionModePush, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := startHarness(t, tc.mode)
			subject := streamTopicNameReplacer.Replace(t.Name())
			fault := &requestFaultDialer{loseReply: tc.loseReply, cut: make(chan struct{})}
			nc, err := nats.Connect(h.s.ClientURL(), nats.SetCustomDialer(fault), nats.ReconnectWait(10*time.Millisecond), nats.ReconnectJitter(0, 0))
			if err != nil {
				t.Fatal(err)
			}
			defer nc.Close()
			js, err := jetstream.New(nc)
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
			if _, err := h.modern.Publish(ctx, subject, []byte("original")); err != nil {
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
			info, err := h.consumerInfo(ctx, subject, consumer)
			if err != nil {
				t.Fatal(err)
			}
			if tc.loseReply && !tc.nack {
				if info.AckFloor.Stream != 1 || info.NumAckPending != 0 {
					t.Fatalf("server did not commit ACK: %+v", info)
				}
			} else if info.AckFloor.Stream != 0 || info.NumAckPending != 1 {
				t.Fatalf("unacknowledged message changed ACK state: %+v", info)
			}
			recovered, err := open()
			if err != nil {
				t.Fatal(err)
			}
			if !tc.loseReply || tc.nack {
				m := receiveAfterFault(t, ctx, recovered, "original")
				if m.Sequence.Stream != 1 || m.NumDelivered < 2 {
					t.Fatalf("expected redelivery of original: %+v", m)
				}
			}
			if _, err := h.modern.Publish(ctx, subject, []byte("next")); err != nil {
				t.Fatal(err)
			}
			m := receiveAfterFault(t, ctx, recovered, "next")
			if m.Sequence.Stream != 2 || m.NumDelivered != 1 {
				t.Fatalf("unexpected next delivery: %+v", m)
			}
			if err := recovered.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			info, err = h.consumerInfo(ctx, subject, consumer)
			if err != nil {
				t.Fatal(err)
			}
			if info.AckFloor.Stream != 2 || info.NumAckPending != 0 {
				t.Fatalf("incomplete recovery: %+v", info)
			}
		})
	}
}

func receiveAfterFault(t *testing.T, ctx context.Context, sub *pubsub.Subscription, want string) *jetstream.MsgMetadata {
	t.Helper()
	msg, err := sub.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if string(msg.Body) != want {
		msg.Nack()
		t.Fatalf("got %q, want %q", msg.Body, want)
	}
	var native jetstream.Msg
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
