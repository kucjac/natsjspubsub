// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub"
	"gocloud.dev/pubsub/driver"
)

func TestNativeAccess(t *testing.T) {
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		t.Run(mode.String(), func(t *testing.T) {
			h := startHarness(t, mode)
			subject := streamTopicNameReplacer.Replace(t.Name())
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			topic, err := OpenTopic(h.modern, subject, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer topic.Shutdown(ctx)
			sub, err := newSubscription(ctx, h.modern, subject, &SubscriptionOptions{Mode: mode, DurableName: "reader"})
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Shutdown(ctx)
			if err := topic.Send(ctx, &pubsub.Message{Body: []byte("payload")}); err != nil {
				t.Fatal(err)
			}
			msg, err := sub.Receive(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer msg.Ack()

			var js jetstream.JetStream
			if !topic.As(&js) || js != h.modern {
				t.Fatal("topic did not expose the original JetStream client")
			}
			var pull jetstream.Consumer
			var push jetstream.PushConsumer
			var info *jetstream.ConsumerInfo
			if mode == SubscriptionModePull {
				if !sub.As(&pull) || pull == nil || sub.As(&push) {
					t.Fatal("expected only a pull consumer")
				}
				info = pull.CachedInfo()
			} else {
				if !sub.As(&push) || push == nil || sub.As(&pull) {
					t.Fatal("expected only a push consumer")
				}
				info = push.CachedInfo()
			}
			if info.Stream != subject || info.Name != "reader" {
				t.Fatalf("unexpected consumer: %+v", info)
			}
			var native jetstream.Msg
			if !msg.As(&native) || native == nil || native.Subject() != subject || string(native.Data()) != "payload" {
				t.Fatal("wrong native message")
			}
			meta, err := native.Metadata()
			if err != nil {
				t.Fatal(err)
			}
			if meta.Stream != subject || meta.Consumer != "reader" || meta.Sequence.Stream != 1 || meta.Sequence.Consumer != 1 || meta.NumDelivered != 1 || msg.LoggableID != "1:1" {
				t.Fatalf("unexpected metadata: %+v, ID %q", meta, msg.LoggableID)
			}
			for _, tc := range []struct {
				name   string
				as     func(any) bool
				target any
			}{
				{"topic", topic.As, (*jetstream.JetStream)(nil)},
				{"pull", sub.As, (*jetstream.Consumer)(nil)},
				{"push", sub.As, (*jetstream.PushConsumer)(nil)},
				{"message", msg.As, (*jetstream.Msg)(nil)},
			} {
				t.Run(tc.name, func(t *testing.T) {
					for _, target := range []any{nil, new(string), tc.target} {
						if tc.as(target) {
							t.Errorf("accepted invalid %T target", target)
						}
					}
				})
			}
		})
	}
}

// Run invalid targets synchronously so a regression fails the subtest
// instead of panicking on Go Cloud's background publisher goroutine.
func TestCallbackTargets(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	topic, err := openTopic(h.modern, t.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer topic.Close()
	for _, tc := range []struct {
		name   string
		target any
	}{
		{"before", (**nats.Msg)(nil)}, {"after", (**jetstream.PubAck)(nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			check := func(as func(any) bool) error {
				called = true
				for _, target := range []any{nil, new(string), tc.target} {
					if as(target) {
						return fmt.Errorf("accepted invalid %T target", target)
					}
				}
				return nil
			}
			msg := &driver.Message{Body: []byte("test")}
			if tc.name == "before" {
				msg.BeforeSend = check
			} else {
				msg.AfterSend = check
			}
			if err := topic.SendBatch(t.Context(), []*driver.Message{msg}); err != nil {
				t.Fatal(err)
			}
			if !called {
				t.Fatal("callback skipped")
			}
		})
	}
}

func TestPublishCallbacks(t *testing.T) {
	beforeErr := errors.New("before failed")
	afterErr := errors.New("after failed")
	for _, tc := range []struct {
		name          string
		before, after error
		reject        bool
		wantCalls     []string
		wantStored    uint64
	}{
		{"success", nil, nil, false, []string{"before", "after"}, 1},
		{"before failure", beforeErr, nil, false, []string{"before"}, 0},
		{"broker rejection", nil, nil, true, []string{"before"}, 0},
		{"after failure", nil, afterErr, false, []string{"before", "after"}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := startHarness(t, SubscriptionModePull)
			subject := streamTopicNameReplacer.Replace(t.Name())
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			topic, err := OpenTopic(h.modern, subject, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer topic.Shutdown(ctx)
			stream, err := h.modern.Stream(ctx, subject)
			if err != nil {
				t.Fatal(err)
			}
			// Reuse the same ID with a different payload. Even when AfterSend
			// failed, JetStream must report the original sequence as a duplicate.
			for attempt := range 1 + int(tc.wantStored) {
				var calls []string
				var ack *jetstream.PubAck
				err := topic.Send(ctx, &pubsub.Message{
					Body: []byte("original"), Metadata: map[string]string{"Label": "a+b"},
					BeforeSend: func(as func(any) bool) error {
						calls = append(calls, "before")
						var m *nats.Msg
						if !as(&m) || m == nil || m.Subject != subject || string(m.Data) != "original" || m.Header.Get("Label") != "a%2Bb" {
							return errors.New("missing encoded native message")
						}
						m.Data = fmt.Appendf(nil, "changed-%d", attempt)
						m.Header.Set(jetstream.MsgIDHeader, "event-1")
						if tc.reject {
							m.Header.Set(jetstream.ExpectedStreamHeader, "wrong-stream")
						}
						return tc.before
					},
					AfterSend: func(as func(any) bool) error {
						calls = append(calls, "after")
						if !as(&ack) || ack == nil {
							return errors.New("missing native publish acknowledgment")
						}
						if attempt == 0 {
							return tc.after
						}
						return nil
					},
				})
				if !slices.Equal(calls, tc.wantCalls) {
					t.Fatalf("calls %v, want %v", calls, tc.wantCalls)
				}
				if tc.reject {
					var api *jetstream.APIError
					if !topic.ErrorAs(err, &api) || api.ErrorCode != jetstream.ErrorCode(server.JSStreamNotMatchErr) {
						t.Fatalf("expected stream mismatch, got %v", err)
					}
				} else {
					want := tc.before
					if attempt == 0 && tc.after != nil {
						want = tc.after
					}
					if !errors.Is(err, want) {
						t.Fatalf("Send = %v, want %v", err, want)
					}
				}
				info, err := stream.Info(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if info.State.Msgs != tc.wantStored {
					t.Fatalf("stored %d, want %d", info.State.Msgs, tc.wantStored)
				}
				if tc.wantStored == 0 {
					continue
				}
				if ack == nil || ack.Stream != subject || ack.Sequence != 1 || ack.Duplicate != (attempt == 1) {
					t.Fatalf("attempt %d ack = %+v", attempt, ack)
				}
				stored, err := stream.GetMsg(ctx, ack.Sequence)
				if err != nil {
					t.Fatal(err)
				}
				if string(stored.Data) != "changed-0" || stored.Header.Get(jetstream.MsgIDHeader) != "event-1" {
					t.Fatalf("wrong stored message: %+v", stored)
				}
			}
		})
	}
}
