// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"gocloud.dev/gcerrors"
	"gocloud.dev/pubsub"
	"gocloud.dev/pubsub/driver"
)

func TestPullBatch(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	ds, err := openSubscription(h.js, t.Name(), &SubscriptionOptions{PullOptions: PullSubscriptionOptions{MaxRequestBatch: 3, MaxRequestBytes: 4096}})
	if err != nil {
		t.Fatal(err)
	}
	defer ds.Close()
	const payload = "message"
	for range 5 {
		if _, err := h.js.Publish(t.Name(), []byte(payload)); err != nil {
			t.Fatal(err)
		}
	}
	for _, test := range []struct{ request, want int }{{5, 3}, {2, 2}} {
		msgs, err := ds.ReceiveBatch(t.Context(), test.request)
		if err != nil || len(msgs) != test.want {
			t.Fatalf("ReceiveBatch(%d) returned %d messages, %v; want %d", test.request, len(msgs), err, test.want)
		}
		var ids []driver.AckID
		for _, msg := range msgs {
			if string(msg.Body) != payload {
				t.Errorf("unexpected body %q", msg.Body)
			}
			ids = append(ids, msg.AckID)
		}
		if err := ds.SendAcks(t.Context(), ids); err != nil {
			t.Fatal(err)
		}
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
					sub, err = OpenPullSubscription(h.js, subject, durable, &opts)
				} else {
					sub, err = OpenPushSubscription(h.js, subject, &opts)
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
				if _, err := h.js.Publish(subject, []byte(body)); err != nil {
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
				var ns *nats.Subscription
				if !sub.As(&ns) {
					t.Fatal("missing native subscription")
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
				if ns.IsValid() {
					t.Fatal("native subscription still open")
				}
				if _, err := h.js.ConsumerInfo(subject, durable); err != nil {
					t.Fatalf("durable lost on shutdown: %v", err)
				}
			}
		})
	}
}

func TestExistingDurable(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	if _, err := h.js.Publish(t.Name(), []byte("backlog")); err != nil {
		t.Fatal(err)
	}
	// Durables created by older driver versions use JetStream's deliver-all default.
	if _, err := h.js.AddConsumer(t.Name(), &nats.ConsumerConfig{Durable: "existing", AckPolicy: nats.AckExplicitPolicy, FilterSubject: t.Name()}); err != nil {
		t.Fatal(err)
	}
	sub, err := OpenPullSubscription(h.js, t.Name(), "existing", nil)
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

func TestDeletedPullConsumer(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	ds, err := openSubscription(h.js, t.Name(), &SubscriptionOptions{DurableName: "reader"})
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
	waitForFetch(t, ctx, h.js)
	if err := h.js.DeleteConsumer(t.Name(), "reader"); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, nats.ErrConsumerDeleted) || ds.ErrorCode(err) != gcerrors.NotFound {
		t.Fatalf("deleted consumer returned %v (%v)", err, ds.ErrorCode(err))
	}
}

func waitForFetch(t *testing.T, ctx context.Context, js nats.JetStreamContext) {
	t.Helper()
	for {
		info, err := js.ConsumerInfo(t.Name(), "reader")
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
	sub, err := OpenPullSubscription(h.js, t.Name(), "reader", nil)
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
	waitForFetch(t, ctx, h.js)
	if err := h.nc.ForceReconnect(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-connected:
	case <-ctx.Done():
		t.Fatal("NATS did not reconnect")
	}
	if _, err := h.js.Publish(t.Name(), []byte("after reconnect")); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestSubscriptionRetry(t *testing.T) {
	sub := new(subscription)
	for _, err := range []error{nats.ErrFetchDisconnected, nats.ErrConsumerLeadershipChanged, errors.New("nats: Server Shutdown")} {
		if !sub.IsRetryable(err) {
			t.Errorf("%v should be retried", err)
		}
	}
	for _, err := range []error{nats.ErrConsumerDeleted, nats.ErrConnectionClosed, context.Canceled, errors.New("nats: other 409")} {
		if sub.IsRetryable(err) {
			t.Errorf("%v should stop retries", err)
		}
	}
}

func TestNativeHeaders(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	sub, err := OpenPullSubscription(h.js, t.Name(), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	defer sub.Shutdown(ctx)
	msg := nats.NewMsg(t.Name())
	msg.Header.Set("Progress", "100%")
	if _, err := h.js.PublishMsg(msg); err != nil {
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
	first, err := OpenPushSubscription(h.js, t.Name(), opts)
	if err != nil {
		t.Fatal(err)
	}
	second, err := OpenPushSubscription(h.js, t.Name(), opts)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Shutdown(ctx)
	if err := first.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := h.js.Publish(t.Name(), []byte("remaining worker")); err != nil {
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
	if _, err := h.js.AddConsumer(t.Name(), &nats.ConsumerConfig{Durable: "reader", AckPolicy: nats.AckExplicitPolicy, FilterSubject: t.Name()}); err != nil {
		t.Fatal(err)
	}
	sub, err := mux.OpenSubscription(ctx, address)
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := h.js.ConsumerInfo(t.Name(), "reader"); err != nil {
		t.Fatalf("bound consumer lost on shutdown: %v", err)
	}
}

func TestDeletedBeforePull(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	ds, err := openSubscription(h.js, t.Name(), &SubscriptionOptions{DurableName: "reader"})
	if err != nil {
		t.Fatal(err)
	}
	defer ds.Close()
	if err := h.js.DeleteConsumer(t.Name(), "reader"); err != nil {
		t.Fatal(err)
	}
	_, err = ds.ReceiveBatch(t.Context(), 1)
	if !errors.Is(err, nats.ErrConsumerNotFound) || ds.IsRetryable(err) || ds.ErrorCode(err) != gcerrors.NotFound {
		t.Fatalf("fetch after deletion returned %v (%v)", err, ds.ErrorCode(err))
	}
	if ds.IsRetryable(nats.ErrNoResponders) {
		t.Fatal("unrelated no-responder errors must not retry")
	}
}

// A blocked metadata request must neither trap a canceled pull nor start
// another lookup on every poll. Hold the NATS request until both checks finish.
func TestPullLookupCancellation(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	var armed atomic.Bool
	var requests atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	js, err := h.nc.JetStream(nats.ClientTrace{RequestSent: func(subject string, _ []byte) {
		if armed.Load() && strings.HasPrefix(subject, "$JS.API.CONSUMER.INFO.") {
			if requests.Add(1) == 1 {
				close(started)
			}
			<-release
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	ds, err := openSubscription(js, t.Name(), &SubscriptionOptions{DurableName: "reader"})
	if err != nil {
		t.Fatal(err)
	}
	defer ds.Close()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	if err := h.js.DeleteConsumer(t.Name(), "reader"); err != nil {
		t.Fatal(err)
	}
	armed.Store(true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := ds.ReceiveBatch(ctx, 1)
		result <- err
	}()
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
	if _, err := ds.ReceiveBatch(t.Context(), 1); !ds.IsRetryable(err) {
		t.Fatalf("unresolved lookup should be retryable: %v", err)
	}
	if requests.Load() != 1 {
		t.Fatalf("started %d concurrent lookups", requests.Load())
	}
	unblock()
	if _, err := ds.ReceiveBatch(t.Context(), 1); !errors.Is(err, nats.ErrConsumerNotFound) {
		t.Fatalf("missing consumer after lookup: %v", err)
	}
}
