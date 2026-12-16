// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub"
	"gocloud.dev/pubsub/driver"
)

// Lookup must not silently update a durable to match the caller's options.
func TestConsumerCompatibility(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	ctx := t.Context()
	cfg := jetstream.ConsumerConfig{Durable: "reader", FilterSubject: t.Name(), AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Minute, MaxRequestBatch: 4, MaxRequestMaxBytes: 2048}
	consumer, err := h.modern.CreateConsumer(ctx, t.Name(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	bind := &BindOption{Stream: t.Name(), Consumer: cfg.Durable}
	for _, tc := range []struct {
		name    string
		subject string
		opts    SubscriptionOptions
		want    error
	}{
		{"wrong subject", "other", SubscriptionOptions{Bind: bind}, nil},
		{"wrong mode", t.Name(), SubscriptionOptions{Bind: bind, Mode: SubscriptionModePush}, jetstream.ErrNotPushConsumer},
		{"different ack wait", t.Name(), SubscriptionOptions{Bind: bind, AckWait: 2 * time.Minute}, nil},
		{"larger batch", t.Name(), SubscriptionOptions{Bind: bind, PullOptions: PullSubscriptionOptions{MaxRequestBatch: 5}}, nil},
		{"larger byte limit", t.Name(), SubscriptionOptions{Bind: bind, PullOptions: PullSubscriptionOptions{MaxRequestBytes: 4096}}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sub, err := openSubscription(h.modern, tc.subject, &tc.opts)
			if sub != nil {
				sub.Close()
			}
			if err == nil || tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("unexpected binding result: %v", err)
			}
		})
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.Config.AckWait != cfg.AckWait || info.Config.MaxRequestBatch != 4 || info.Config.MaxRequestMaxBytes != 2048 || info.Config.FilterSubject != cfg.FilterSubject {
		t.Fatalf("binding changed settings: %+v", info.Config)
	}
}

func TestConsumerAPIError(t *testing.T) {
	h := startHarness(t, SubscriptionModePush)
	// The server enforces the minimum positive heartbeat interval.
	sub, err := OpenPushSubscription(h.modern, t.Name(), &SubscriptionOptions{PushOptions: PushSubscriptionOptions{IdleHeartbeat: time.Millisecond}})
	if sub != nil {
		sub.Shutdown(t.Context())
	}
	var api *jetstream.APIError
	if !errors.As(err, &api) || api.ErrorCode == 0 {
		t.Fatalf("expected native JetStream API error, got %v", err)
	}
}

func TestEphemeralCleanup(t *testing.T) {
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		t.Run(mode.String(), func(t *testing.T) {
			h := startHarness(t, mode)
			stream := streamTopicNameReplacer.Replace(t.Name())
			ds, err := openSubscription(h.modern, stream, &SubscriptionOptions{Mode: mode})
			if err != nil {
				t.Fatal(err)
			}
			name := ds.(*subscription).info().Name
			if err := ds.Close(); err != nil {
				t.Fatal(err)
			}
			if err := ds.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := h.modern.Consumer(t.Context(), stream, name); !errors.Is(err, jetstream.ErrConsumerNotFound) {
				t.Fatalf("ephemeral still present: %v", err)
			}
		})
	}
}

func TestDeliveryReceipt(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	ds, err := openSubscription(h.modern, t.Name(), &SubscriptionOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer ds.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err := h.modern.Publish(ctx, t.Name(), []byte("original")); err != nil {
		t.Fatal(err)
	}
	for i, send := range []func(context.Context, []driver.AckID) error{ds.SendNacks, ds.SendAcks} {
		if err := send(ctx, []driver.AckID{(*receipt)(nil)}); err == nil {
			t.Fatal("accepted nil receipt")
		}
		msgs, err := ds.ReceiveBatch(ctx, 1)
		if err != nil || len(msgs) != 1 {
			t.Fatalf("delivery %d: %v, %d messages", i, err, len(msgs))
		}
		id := msgs[0].AckID
		if err := send(ctx, []driver.AckID{id, id}); err != nil {
			t.Fatal(err)
		}
	}
}

// A pre-existing consumer can cap request duration below Messages' one-second
// minimum. Both byte-limited and time-limited pulls must honor that cap.
func TestShortConsumerExpiry(t *testing.T) {
	for _, tc := range []struct {
		name  string
		bytes int
	}{{"time", 0}, {"bytes", 2048}} {
		t.Run(tc.name, func(t *testing.T) {
			h := startHarness(t, SubscriptionModePull)
			subject := streamTopicNameReplacer.Replace(t.Name())
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			_, err := h.modern.CreateConsumer(ctx, subject, jetstream.ConsumerConfig{
				Durable: "reader", FilterSubject: subject, AckPolicy: jetstream.AckExplicitPolicy,
				MaxRequestExpires: 50 * time.Millisecond, MaxRequestMaxBytes: tc.bytes,
			})
			if err != nil {
				t.Fatal(err)
			}
			sub, err := OpenPullSubscription(h.modern, subject, "reader", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Shutdown(ctx)
			if _, err := h.modern.Publish(ctx, subject, []byte("bounded")); err != nil {
				t.Fatal(err)
			}
			msg, err := sub.Receive(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if string(msg.Body) != "bounded" {
				t.Fatalf("unexpected payload %q", msg.Body)
			}
			msg.Ack()
		})
	}
}

func TestConsumerSubjectFilters(t *testing.T) {
	const subject = "orders.created"
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		t.Run(mode.String(), func(t *testing.T) {
			h := startHarness(t, mode)
			ctx := t.Context()
			for stream, pattern := range map[string]string{"ORDERS": "orders.*", "SINGLE": "single"} {
				if _, err := h.modern.CreateStream(ctx, jetstream.StreamConfig{Name: stream, Subjects: []string{pattern}, Storage: jetstream.MemoryStorage}); err != nil {
					t.Fatal(err)
				}
			}
			// A broader consumer could deliver the unrelated message first.
			for _, s := range []string{"orders.canceled", subject, "single"} {
				if _, err := h.modern.Publish(ctx, s, []byte(s)); err != nil {
					t.Fatal(err)
				}
			}
			for i, tc := range []struct {
				name, stream, requested, filter string
				filters                         []string
				accept                          bool
			}{
				{"exact", "ORDERS", subject, subject, nil, true},
				{"exact list", "ORDERS", subject, "", []string{subject}, true},
				{"different", "ORDERS", subject, "orders.canceled", nil, false},
				{"different list", "ORDERS", subject, "", []string{"orders.canceled"}, false},
				{"multiple", "ORDERS", subject, "", []string{subject, "orders.canceled"}, false},
				{"broader", "ORDERS", subject, "orders.*", nil, false},
				{"unfiltered", "ORDERS", subject, "", nil, false},
				{"unfiltered single subject", "SINGLE", "single", "", nil, false},
			} {
				for j, path := range []string{"durable", "BindStream", "Bind", "URL"} {
					t.Run(tc.name+"/"+path, func(t *testing.T) {
						ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
						defer cancel()
						name := fmt.Sprintf("reader%d_%d", i, j)
						cfg := jetstream.ConsumerConfig{Durable: name, FilterSubject: tc.filter, FilterSubjects: tc.filters, AckPolicy: jetstream.AckExplicitPolicy}
						var err error
						if mode == SubscriptionModePush {
							cfg.DeliverSubject = h.nc.NewInbox()
							_, err = h.modern.CreatePushConsumer(ctx, tc.stream, cfg)
						} else {
							_, err = h.modern.CreateConsumer(ctx, tc.stream, cfg)
						}
						if err != nil {
							t.Fatal(err)
						}
						before, err := h.consumerInfo(ctx, tc.stream, name)
						if err != nil {
							t.Fatal(err)
						}
						sub, err := openFilterSubscription(ctx, h, path, mode, tc.stream, name, tc.requested)
						if !tc.accept {
							if sub != nil {
								sub.Shutdown(ctx)
								t.Fatal("attached to incompatible consumer")
							}
							if err == nil || !strings.Contains(err.Error(), "does not filter exclusively") {
								t.Fatalf("expected filter error, got %v", err)
							}
						} else {
							if err != nil {
								t.Fatal(err)
							}
							msg, err := sub.Receive(ctx)
							if err != nil {
								sub.Shutdown(ctx)
								t.Fatal(err)
							}
							if string(msg.Body) != tc.requested {
								t.Errorf("received %q, want %q", msg.Body, tc.requested)
							}
							msg.Ack()
							if err := sub.Shutdown(ctx); err != nil {
								t.Fatal(err)
							}
						}
						after, err := h.consumerInfo(ctx, tc.stream, name)
						if err != nil {
							t.Fatal(err)
						}
						if !after.Created.Equal(before.Created) || after.Config.FilterSubject != before.Config.FilterSubject || !slices.Equal(after.Config.FilterSubjects, before.Config.FilterSubjects) {
							t.Fatal("binding replaced or reconfigured the consumer")
						}
						if !tc.accept && (after.Delivered.Consumer != before.Delivered.Consumer || after.AckFloor.Consumer != before.AckFloor.Consumer) {
							t.Fatal("rejected binding advanced consumer state")
						}
					})
				}
			}
		})
	}
}

func openFilterSubscription(ctx context.Context, h *harness, path string, mode SubscriptionMode, stream, name, subject string) (*pubsub.Subscription, error) {
	opts := &SubscriptionOptions{DurableName: name}
	switch path {
	case "URL":
		opener := URLOpener{JetStream: h.modern}
		return opener.OpenSubscriptionURL(ctx, &url.URL{Scheme: "natsjs", Host: subject, RawQuery: "mode=" + mode.String() + "&bind=" + stream + "&bind=" + name})
	case "Bind":
		opts = &SubscriptionOptions{Bind: &BindOption{Stream: stream, Consumer: name}}
	case "BindStream":
		opts.BindStream = &BindStreamOption{Stream: stream}
	}
	if mode == SubscriptionModePush {
		return OpenPushSubscription(h.modern, subject, opts)
	}
	return OpenPullSubscription(h.modern, subject, opts.DurableName, opts)
}
