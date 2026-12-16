// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/gcerrors"
	"gocloud.dev/pubsub"
	"gocloud.dev/pubsub/driver"
)

func TestPullBatch(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	ds, err := openSubscription(h.modern, t.Name(), &SubscriptionOptions{PullOptions: PullSubscriptionOptions{MaxRequestBatch: 3, MaxRequestBytes: 4096}})
	if err != nil {
		t.Fatal(err)
	}
	defer ds.Close()
	const payload = "message"
	for range 5 {
		if _, err := h.modern.Publish(t.Context(), t.Name(), []byte(payload)); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	received := 0
	for received < 5 {
		request := 5 - received
		msgs, err := ds.ReceiveBatch(ctx, request)
		if err != nil || len(msgs) == 0 || len(msgs) > request {
			t.Fatalf("ReceiveBatch(%d) returned %d messages, %v", request, len(msgs), err)
		}
		var ids []driver.AckID
		for _, msg := range msgs {
			if string(msg.Body) != payload {
				t.Errorf("unexpected body %q", msg.Body)
			}
			ids = append(ids, msg.AckID)
		}
		if err := ds.SendAcks(ctx, ids); err != nil {
			t.Fatal(err)
		}
		received += len(msgs)
	}
	var native jetstream.Consumer
	if !ds.As(&native) {
		t.Fatal("missing native consumer")
	}
	info, err := native.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.Config.MaxRequestBatch != 3 || info.Config.MaxRequestMaxBytes != 4096 {
		t.Fatalf("pull limits not preserved: %+v", info.Config)
	}
}

func TestIdleReceive(t *testing.T) {
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		t.Run(mode.String(), func(t *testing.T) {
			h := startHarness(t, mode)
			ds, _, err := h.CreateSubscription(t.Context(), nil, t.Name())
			if err != nil {
				t.Fatal(err)
			}
			defer ds.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			if msgs, err := ds.ReceiveBatch(ctx, 1); err != nil || len(msgs) != 0 {
				t.Fatalf("idle receive returned %d messages, %v", len(msgs), err)
			}
			cancel()
			if _, err := ds.ReceiveBatch(ctx, 1); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled receive returned %v", err)
			}
		})
	}
}

func TestDurableLifecycle(t *testing.T) {
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		t.Run(mode.String(), func(t *testing.T) {
			h := startHarness(t, mode)
			subject := streamTopicNameReplacer.Replace(t.Name())
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			const durable = "reader"
			open := func() *pubsub.Subscription {
				t.Helper()
				var sub *pubsub.Subscription
				var err error
				opts := SubscriptionOptions{DurableName: durable}
				if mode == SubscriptionModePull {
					sub, err = OpenPullSubscription(h.modern, subject, durable, &opts)
				} else {
					sub, err = OpenPushSubscription(h.modern, subject, &opts)
				}
				if err != nil {
					t.Fatal(err)
				}
				if opts != (SubscriptionOptions{DurableName: durable}) {
					t.Fatal("constructor modified caller options")
				}
				return sub
			}
			for _, body := range []string{"before", "first", "second"} {
				if _, err := h.modern.Publish(t.Context(), subject, []byte(body)); err != nil {
					t.Fatal(err)
				}
				if body == "before" {
					sub := open()
					if err := sub.Shutdown(ctx); err != nil {
						t.Fatal(err)
					}
					continue
				}
				sub := open()
				if mode == SubscriptionModePull {
					var native jetstream.Consumer
					if !sub.As(&native) {
						t.Fatal("missing native pull consumer")
					}
				} else {
					var native jetstream.PushConsumer
					if !sub.As(&native) {
						t.Fatal("missing native push consumer")
					}
				}
				msg, err := sub.Receive(ctx)
				if err != nil {
					t.Fatal(err)
				}
				msg.Ack()
				if string(msg.Body) != body {
					t.Fatalf("received %q, want %q", msg.Body, body)
				}
				if err := sub.Shutdown(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err := sub.Receive(ctx); err == nil {
					t.Fatal("subscription still receives after shutdown")
				}
				if _, err := h.consumerInfo(t.Context(), subject, durable); err != nil {
					t.Fatalf("durable lost on shutdown: %v", err)
				}
			}
		})
	}
}

func TestExistingDurable(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	if _, err := h.modern.Publish(t.Context(), t.Name(), []byte("backlog")); err != nil {
		t.Fatal(err)
	}
	// Durables created by older driver versions use JetStream's deliver-all default.
	if _, err := h.modern.CreateConsumer(t.Context(), t.Name(), jetstream.ConsumerConfig{Durable: "existing", AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: t.Name()}); err != nil {
		t.Fatal(err)
	}
	sub, err := OpenPullSubscription(h.modern, t.Name(), "existing", nil)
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
	msg.Ack()
	if string(msg.Body) != "backlog" {
		t.Fatalf("unexpected body %q", msg.Body)
	}
}

// lookupClient instruments modern stream lookup through an interface wrapper.
type lookupClient struct {
	jetstream.JetStream
	lookup func(ctx context.Context, subject string) (string, error)
}

func (c lookupClient) StreamNameBySubject(ctx context.Context, subject string) (string, error) {
	return c.lookup(ctx, subject)
}

func TestWrappedLegacyDurable(t *testing.T) {
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		t.Run(mode.String(), func(t *testing.T) {
			h := startHarness(t, mode)
			legacy, err := h.nc.JetStream()
			if err != nil {
				t.Fatal(err)
			}
			subject := streamTopicNameReplacer.Replace(t.Name())
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			// v0.1.0 omitted the delivery policy, so JetStream used DeliverAll.
			cfg := nats.ConsumerConfig{
				Durable: "legacy", FilterSubject: subject, AckPolicy: nats.AckExplicitPolicy,
			}
			if mode == SubscriptionModePush {
				cfg.DeliverSubject = nats.NewInbox()
			}
			if _, err := h.modern.Publish(t.Context(), subject, []byte("backlog")); err != nil {
				t.Fatal(err)
			}
			original, err := legacy.AddConsumer(subject, &cfg)
			if err != nil {
				t.Fatal(err)
			}
			open := func(js jetstream.JetStream, opts SubscriptionOptions) (*pubsub.Subscription, error) {
				if mode == SubscriptionModePull {
					return OpenPullSubscription(js, subject, cfg.Durable, &opts)
				}
				opts.DurableName = cfg.Durable
				return OpenPushSubscription(js, subject, &opts)
			}
			bare := struct{ jetstream.JetStream }{h.modern}
			client := lookupClient{h.modern, h.modern.StreamNameBySubject}
			wantConflict := func(js jetstream.JetStream, opts SubscriptionOptions) {
				t.Helper()
				sub, err := open(js, opts)
				if sub != nil {
					sub.Shutdown(ctx)
				}
				// nats.go returns a plain error for a delivery policy mismatch.
				if err == nil || !strings.Contains(err.Error(), "delivery policy") {
					t.Fatalf("expected a delivery policy conflict, got %v", err)
				}
			}

			receive := func(js jetstream.JetStream, opts SubscriptionOptions, want string, floor uint64) {
				t.Helper()
				sub, err := open(js, opts)
				if err != nil {
					t.Fatal(err)
				}
				msg, err := sub.Receive(ctx)
				if err != nil {
					sub.Shutdown(ctx)
					t.Fatal(err)
				}
				msg.Ack()
				if err := sub.Shutdown(ctx); err != nil {
					t.Fatal(err)
				}
				if string(msg.Body) != want {
					t.Fatalf("received %q, want %q", msg.Body, want)
				}
				info, err := legacy.ConsumerInfo(subject, cfg.Durable)
				if err != nil {
					t.Fatal(err)
				}
				if !info.Created.Equal(original.Created) || info.Config.DeliverPolicy != nats.DeliverAllPolicy ||
					info.AckFloor.Stream != floor || info.NumAckPending != 0 {
					t.Fatalf("expected original DeliverAll consumer at sequence %d, got %+v", floor, info)
				}
			}
			receive(bare, SubscriptionOptions{}, "backlog", 1)
			wantConflict(client, SubscriptionOptions{StartAt: StartPositionLastReceived})
			if _, err := h.modern.Publish(t.Context(), subject, []byte("next")); err != nil {
				t.Fatal(err)
			}
			receive(lookupClient{h.modern, func(context.Context, string) (string, error) {
				return "", errors.New("bindstream unexpectedly performed stream lookup")
			}}, SubscriptionOptions{BindStream: &BindStreamOption{Stream: subject}}, "next", 2)
		})
	}
}

func TestWrappedLookupFailure(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	client := lookupClient{h.modern, func(ctx context.Context, subject string) (string, error) {
		return "", nats.ErrTimeout
	}}
	sub, err := OpenPullSubscription(client, t.Name(), "reader", nil)
	if sub != nil {
		sub.Shutdown(t.Context())
	}
	if !errors.Is(err, nats.ErrTimeout) {
		t.Fatalf("lookup returned %v, want nats.ErrTimeout", err)
	}
	if _, err := h.consumerInfo(t.Context(), t.Name(), "reader"); !errors.Is(err, jetstream.ErrConsumerNotFound) {
		t.Fatalf("expected no consumer after lookup failure, got %v", err)
	}
}

func TestDeletedPullConsumer(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	ds, err := openSubscription(h.modern, t.Name(), &SubscriptionOptions{DurableName: "reader"})
	if err != nil {
		t.Fatal(err)
	}
	defer ds.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		for {
			_, err := ds.ReceiveBatch(ctx, 1)
			if err != nil {
				result <- err
				return
			}
		}
	}()
	waitForFetch(t, ctx, h.modern)
	if err := h.modern.DeleteConsumer(t.Context(), t.Name(), "reader"); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, jetstream.ErrConsumerDeleted) || ds.ErrorCode(err) != gcerrors.NotFound {
		t.Fatalf("deleted consumer returned %v (%v)", err, ds.ErrorCode(err))
	}
}

func waitForFetch(t *testing.T, ctx context.Context, js jetstream.JetStream) {
	t.Helper()
	for {
		consumer, err := js.Consumer(ctx, t.Name(), "reader")
		if err != nil {
			t.Fatal(err)
		}
		info, err := consumer.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if info.NumWaiting > 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("no pending fetch")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestPendingFetchReconnect(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	sub, err := OpenPullSubscription(h.modern, t.Name(), "reader", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	defer sub.Shutdown(ctx)
	connected := h.nc.StatusChanged(nats.CONNECTED)
	defer h.nc.RemoveStatusListener(connected)
	result := make(chan error, 1)
	go func() {
		msg, err := sub.Receive(ctx)
		if err == nil {
			msg.Ack()
			if string(msg.Body) != "after reconnect" {
				err = errors.New("unexpected payload")
			}
		}
		result <- err
	}()
	waitForFetch(t, ctx, h.modern)
	if err := h.nc.ForceReconnect(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-connected:
	case <-ctx.Done():
		t.Fatal("NATS did not reconnect")
	}
	if _, err := h.modern.Publish(t.Context(), t.Name(), []byte("after reconnect")); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestSubscriptionRetry(t *testing.T) {
	sub := new(subscription)
	pub := new(topic)
	for _, tc := range []struct {
		err   error
		retry bool
	}{
		{jetstream.ErrNoHeartbeat, true}, {jetstream.ErrConsumerLeadershipChanged, true},
		{jetstream.ErrServerShutdown, true}, {errPullUnavailable, true},
		{jetstream.ErrConsumerDeleted, false}, {jetstream.ErrConsumerNotFound, false},
		{jetstream.ErrStreamNotFound, false}, {nats.ErrConnectionClosed, false},
		{context.Canceled, false}, {errors.New("nats: other 409"), false},
		// Go Cloud uses this policy for acknowledgments too. Only a pull-specific
		// failure can turn an ambiguous transport error into a retry.
		{nats.ErrNoResponders, false}, {nats.ErrDisconnected, false}, {nats.ErrTimeout, false},
		{context.DeadlineExceeded, false}, {nil, false},
	} {
		for _, err := range errorVariants(tc.err) {
			if got := sub.IsRetryable(err); got != tc.retry {
				t.Errorf("subscription IsRetryable(%v) = %v, want %v", err, got, tc.retry)
			}
			if pub.IsRetryable(err) {
				t.Errorf("topic should not retry %v", err)
			}
		}
	}
}

func TestNativeHeaders(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	sub, err := OpenPullSubscription(h.modern, t.Name(), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	defer sub.Shutdown(ctx)
	msg := nats.NewMsg(t.Name())
	msg.Header.Set("Progress", "100%")
	if _, err := h.modern.PublishMsg(t.Context(), msg); err != nil {
		t.Fatal(err)
	}
	got, err := sub.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got.Ack()
	if got.Metadata["Progress"] != "100%" {
		t.Errorf("unexpected metadata %v", got.Metadata)
	}
}

func TestPushQueueMemberLeaves(t *testing.T) {
	h := startHarness(t, SubscriptionModePush)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	opts := &SubscriptionOptions{PushOptions: PushSubscriptionOptions{DeliveryGroup: "workers"}}
	first, err := OpenPushSubscription(h.modern, t.Name(), opts)
	if err != nil {
		t.Fatal(err)
	}
	second, err := OpenPushSubscription(h.modern, t.Name(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Shutdown(ctx)
	if err := first.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := h.modern.Publish(t.Context(), t.Name(), []byte("remaining worker")); err != nil {
		t.Fatal(err)
	}
	msg, err := second.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	msg.Ack()
	if string(msg.Body) != "remaining worker" {
		t.Fatalf("unexpected payload %q", msg.Body)
	}
}

func TestBindStreamThenBindConsumer(t *testing.T) {
	for _, tc := range []struct {
		name  string
		mode  SubscriptionMode
		group string
	}{
		{"pull", SubscriptionModePull, ""},
		{"push", SubscriptionModePush, ""},
		{"queue", SubscriptionModePush, "workers"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := startHarness(t, tc.mode)
			stream := streamTopicNameReplacer.Replace(t.Name())
			const durable = "order-reader_1"
			opts := SubscriptionOptions{
				DurableName: durable,
				BindStream:  &BindStreamOption{Stream: stream},
				PushOptions: PushSubscriptionOptions{DeliveryGroup: tc.group},
			}
			var sub *pubsub.Subscription
			var err error
			if tc.mode == SubscriptionModePull {
				sub, err = OpenPullSubscription(h.modern, stream, durable, &opts)
			} else {
				sub, err = OpenPushSubscription(h.modern, stream, &opts)
			}
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := sub.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			before, err := h.consumerInfo(t.Context(), stream, durable)
			if err != nil {
				t.Fatal(err)
			}
			address := "natsjs://" + stream + "?mode=" + tc.mode.String() + "&bind=" + stream + "&bind=" + durable
			if tc.group != "" {
				address += "&deliverygroup=" + tc.group
			}
			bound, err := testURLMux(t, h).OpenSubscription(ctx, address)
			if err != nil {
				t.Fatal(err)
			}
			defer bound.Shutdown(ctx)
			var after *jetstream.ConsumerInfo
			if tc.mode == SubscriptionModePull {
				var native jetstream.Consumer
				if !bound.As(&native) {
					t.Fatal("missing native pull consumer")
				}
				after, err = native.Info(ctx)
			} else {
				var native jetstream.PushConsumer
				if !bound.As(&native) {
					t.Fatal("missing native push consumer")
				}
				after, err = native.Info(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			if after.Stream != stream || after.Name != durable || !after.Created.Equal(before.Created) {
				t.Fatalf("binding did not reuse %s/%s: %+v", stream, durable, after)
			}
		})
	}
}

func TestExplicitBinding(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	mux := testURLMux(t, h)
	address := "natsjs://" + t.Name() + "?bind=" + t.Name() + "&bind=reader"
	if sub, err := mux.OpenSubscription(ctx, address); err == nil {
		sub.Shutdown(ctx)
		t.Fatal("binding silently created missing consumer")
	}
	if _, err := h.modern.CreateConsumer(t.Context(), t.Name(), jetstream.ConsumerConfig{Durable: "reader", AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: t.Name()}); err != nil {
		t.Fatal(err)
	}
	sub, err := mux.OpenSubscription(ctx, address)
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := h.consumerInfo(t.Context(), t.Name(), "reader"); err != nil {
		t.Fatalf("bound consumer lost on shutdown: %v", err)
	}
}

func TestDeletedBeforeReceive(t *testing.T) {
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		t.Run(mode.String(), func(t *testing.T) {
			h := startHarness(t, mode)
			subject := streamTopicNameReplacer.Replace(t.Name())
			ds, err := openSubscription(h.modern, subject, &SubscriptionOptions{Mode: mode, DurableName: "reader"})
			if err != nil {
				t.Fatal(err)
			}
			defer ds.Close()
			if err := h.modern.DeleteConsumer(t.Context(), subject, "reader"); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			_, err = ds.ReceiveBatch(ctx, 1)
			if !errors.Is(err, jetstream.ErrConsumerNotFound) || ds.IsRetryable(err) || ds.ErrorCode(err) != gcerrors.NotFound {
				t.Fatalf("receive after deletion returned %v (%v)", err, ds.ErrorCode(err))
			}
			if ds.IsRetryable(nats.ErrNoResponders) {
				t.Fatal("unrelated no-responder errors must not retry")
			}
		})
	}
}

// A blocked metadata request must observe cancellation without leaking a lookup.
type lookupConsumer struct {
	jetstream.Consumer
	info func(context.Context) (*jetstream.ConsumerInfo, error)
}

func (c lookupConsumer) Info(ctx context.Context) (*jetstream.ConsumerInfo, error) {
	return c.info(ctx)
}

type consumerClient struct {
	jetstream.JetStream
	wrap func(jetstream.Consumer) jetstream.Consumer
}

func (c consumerClient) Consumer(ctx context.Context, stream, name string) (jetstream.Consumer, error) {
	consumer, err := c.JetStream.Consumer(ctx, stream, name)
	if err != nil {
		return nil, err
	}
	return c.wrap(consumer), nil
}
func (c consumerClient) CreateConsumer(ctx context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	consumer, err := c.JetStream.CreateConsumer(ctx, stream, cfg)
	if err != nil {
		return nil, err
	}
	return c.wrap(consumer), nil
}
func (c consumerClient) CreateOrUpdateConsumer(ctx context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	consumer, err := c.JetStream.CreateOrUpdateConsumer(ctx, stream, cfg)
	if err != nil {
		return nil, err
	}
	return c.wrap(consumer), nil
}
func TestPullLookupCancellation(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	var armed atomic.Bool
	var active, requests atomic.Int32
	started := make(chan struct{})
	client := consumerClient{JetStream: h.modern, wrap: func(consumer jetstream.Consumer) jetstream.Consumer {
		return lookupConsumer{Consumer: consumer, info: func(ctx context.Context) (*jetstream.ConsumerInfo, error) {
			if !armed.Load() {
				return consumer.Info(ctx)
			}
			active.Add(1)
			defer active.Add(-1)
			if requests.Add(1) == 1 {
				close(started)
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}}
	}}
	ds, err := openSubscription(client, t.Name(), &SubscriptionOptions{DurableName: "reader"})
	if err != nil {
		t.Fatal(err)
	}
	defer ds.Close()
	armed.Store(true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := ds.ReceiveBatch(ctx, 1); result <- err }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("lookup did not start")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled fetch returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("lookup prevented cancellation")
	}
	if active.Load() != 0 || requests.Load() != 1 {
		t.Fatalf("lookup leaked or duplicated: active=%d requests=%d", active.Load(), requests.Load())
	}
	armed.Store(false)
	if err := h.modern.DeleteConsumer(t.Context(), t.Name(), "reader"); err != nil {
		t.Fatal(err)
	}
	if _, err := ds.ReceiveBatch(t.Context(), 1); !errors.Is(err, jetstream.ErrConsumerNotFound) && !errors.Is(err, jetstream.ErrConsumerDeleted) {
		t.Fatalf("missing consumer after lookup: %v", err)
	}
}

// Simulate a management outage while the push delivery path stays healthy.
type unavailablePushInfo struct {
	jetstream.PushConsumer
	checks atomic.Int32
}

func (c *unavailablePushInfo) Info(ctx context.Context) (*jetstream.ConsumerInfo, error) {
	c.checks.Add(1)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestIdlePushManagementOutage(t *testing.T) {
	h := startHarness(t, SubscriptionModePush)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	ds, err := openSubscription(h.modern, t.Name(), &SubscriptionOptions{Mode: SubscriptionModePush})
	if err != nil {
		t.Fatal(err)
	}
	defer ds.Close()
	s := ds.(*subscription)
	probe := &unavailablePushInfo{PushConsumer: s.push}
	s.push = probe
	// The first lookup has its own deadline. The second poll should skip it.
	for range 2 {
		if msgs, err := ds.ReceiveBatch(ctx, 1); err != nil || len(msgs) != 0 {
			t.Fatalf("idle receive: %v, %v", msgs, err)
		}
	}
	if n := probe.checks.Load(); n != 1 {
		t.Fatalf("management lookups = %d, want 1", n)
	}
	if _, err := h.modern.Publish(ctx, t.Name(), []byte("available")); err != nil {
		t.Fatal(err)
	}
	msgs, err := ds.ReceiveBatch(ctx, 1)
	if err != nil || len(msgs) != 1 || string(msgs[0].Body) != "available" {
		t.Fatalf("delivery during outage: %v, %v", msgs, err)
	}
	if err := ds.SendAcks(ctx, []driver.AckID{msgs[0].AckID}); err != nil {
		t.Fatal(err)
	}
}
