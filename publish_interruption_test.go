// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub"
)

func TestPublishInterruption(t *testing.T) {
	for _, loseReply := range []bool{false, true} {
		name := "before_arrival"
		if loseReply {
			name = "after_commit"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := startHarness(t, SubscriptionModePull)
			subject := streamTopicNameReplacer.Replace(t.Name())
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			fault := &requestFaultDialer{subject: subject, loseReply: loseReply, cut: make(chan struct{})}
			// Disable reconnect to make an uncertain in-flight request fail promptly.
			// Send's context does not bound Go Cloud's background batch context.
			nc, err := nats.Connect(h.s.ClientURL(), nats.SetCustomDialer(fault), nats.NoReconnect())
			if err != nil {
				t.Fatal(err)
			}
			defer nc.Close()
			js, err := jetstream.New(nc)
			if err != nil {
				t.Fatal(err)
			}
			topic, err := OpenTopic(js, subject, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer topic.Shutdown(ctx)
			var before, after atomic.Int32
			message := func(id string, ack **jetstream.PubAck) *pubsub.Message {
				return &pubsub.Message{
					Body: []byte(id),
					BeforeSend: func(as func(any) bool) error {
						before.Add(1)
						var native *nats.Msg
						if !as(&native) {
							return errors.New("missing native message")
						}
						if native.Header == nil {
							native.Header = make(nats.Header)
						}
						native.Header.Set(jetstream.MsgIDHeader, id)
						return nil
					},
					AfterSend: func(as func(any) bool) error {
						after.Add(1)
						if !as(ack) {
							return errors.New("missing native acknowledgment")
						}
						return nil
					},
				}
			}
			var ack *jetstream.PubAck
			err = topic.Send(ctx, message("original", &ack))
			if !errors.Is(err, nats.ErrConnectionClosed) && !errors.Is(err, nats.ErrDisconnected) {
				t.Fatalf("expected uncertain connection failure, got %v", err)
			}
			select {
			case <-fault.cut:
			case <-ctx.Done():
				t.Fatal("publish fault was not triggered")
			}
			if before.Load() != 1 || after.Load() != 0 || ack != nil {
				t.Fatalf("uncertain send callbacks: before=%d after=%d ack=%+v", before.Load(), after.Load(), ack)
			}
			info, err := h.stream.Info(ctx)
			if err != nil {
				t.Fatal(err)
			}
			want := uint64(0)
			if loseReply {
				want = 1
			}
			if info.State.Msgs != want {
				t.Fatalf("stored messages=%d, want %d", info.State.Msgs, want)
			}

			recovered, err := OpenTopic(h.modern, subject, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer recovered.Shutdown(ctx)
			// The caller cannot distinguish these two failures. Retry the same ID in
			// both cases; only the committed case must report Duplicate.
			if err := recovered.Send(ctx, message("original", &ack)); err != nil {
				t.Fatal(err)
			}
			if ack == nil || ack.Sequence != 1 || ack.Duplicate != loseReply {
				t.Fatalf("retry acknowledgment: %+v", ack)
			}
			if err := recovered.Send(ctx, message("original", &ack)); err != nil {
				t.Fatal(err)
			}
			if ack == nil || ack.Sequence != 1 || !ack.Duplicate {
				t.Fatalf("repeat acknowledgment: %+v", ack)
			}
			if err := recovered.Send(ctx, message("next", &ack)); err != nil {
				t.Fatal(err)
			}
			if ack == nil || ack.Sequence != 2 || ack.Duplicate {
				t.Fatalf("recovery acknowledgment: %+v", ack)
			}
			if before.Load() != 4 || after.Load() != 3 {
				t.Fatalf("recovery callbacks: before=%d after=%d", before.Load(), after.Load())
			}
			info, err = h.stream.Info(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if info.State.Msgs != 2 || info.State.LastSeq != 2 {
				t.Fatalf("retry created extra messages: %+v", info.State)
			}
			for seq, want := range map[uint64]string{1: "original", 2: "next"} {
				stored, err := h.stream.GetMsg(ctx, seq)
				if err != nil {
					t.Fatal(err)
				}
				if string(stored.Data) != want || stored.Header.Get(jetstream.MsgIDHeader) != want {
					t.Fatalf("stored message %d: %+v", seq, stored)
				}
			}
		})
	}
}

// Hold the publisher's inbound traffic while a separate connection confirms
// storage. This puts cancellation between broker commit and receipt of PubAck.
func TestPublishCanceledAwaitingAck(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	ctx, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	gate, resume := context.WithCancel(ctx)
	fault := &requestFaultDialer{subject: t.Name(), resumeReply: gate.Done()}
	nc, err := nats.Connect(h.s.ClientURL(), nats.SetCustomDialer(fault))
	if err != nil {
		resume()
		t.Fatal(err)
	}
	defer nc.Close()
	defer resume()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	topic, err := OpenTopic(js, t.Name(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { resume(); _ = topic.Shutdown(ctx) }()
	sendCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	sent := make(chan error, 1)
	var after atomic.Int32
	go func() {
		sent <- topic.Send(sendCtx, &pubsub.Message{
			Body:      []byte("committed"),
			Metadata:  map[string]string{jetstream.MsgIDHeader: "one"},
			AfterSend: func(func(any) bool) error { after.Add(1); return nil },
		})
	}()
	for {
		info, err := h.stream.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if info.State.Msgs == 1 {
			break
		}
		select {
		case err := <-sent:
			t.Fatalf("Send finished before cancellation: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	if err := publishLifecycleResult(t, ctx, sent); !errors.Is(err, context.Canceled) {
		t.Fatalf("Send = %v, want canceled", err)
	}
	if after.Load() != 0 {
		t.Fatal("AfterSend ran before confirmation")
	}
	resume()
	if err := topic.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if after.Load() != 1 {
		t.Fatalf("AfterSend calls = %d, want 1", after.Load())
	}
	publishLifecycleCount(t, h, 1)
}
