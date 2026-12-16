// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub/driver"
)

// Exercise the driver directly: Go Cloud's own shutdown guard would hide a
// non-idempotent driver Close from these tests.
func TestTopicCloseLifecycle(t *testing.T) {
	for _, concurrent := range []bool{false, true} {
		name := "sequential"
		if concurrent {
			name = "concurrent"
		}
		t.Run(name, func(t *testing.T) {
			h := startHarness(t, SubscriptionModePull)
			subject := streamTopicNameReplacer.Replace(t.Name())
			dt, err := openTopic(h.modern, subject)
			if err != nil {
				t.Fatal(err)
			}
			lifecycleCloseCalls(t, dt.Close, concurrent, nil)
			if err := dt.SendBatch(t.Context(), []*driver.Message{{Body: []byte("closed")}}); err == nil {
				t.Error("SendBatch after Close succeeded")
			}
			lifecycleConnectionUsable(t, h, subject)
		})
	}
}

func TestSubscriptionCloseLifecycle(t *testing.T) {
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		for _, durable := range []bool{false, true} {
			ownership := "ephemeral"
			if durable {
				ownership = "durable"
			}
			for _, concurrent := range []bool{false, true} {
				calls := "sequential"
				if concurrent {
					calls = "concurrent"
				}
				t.Run(mode.String()+"/"+ownership+"/"+calls, func(t *testing.T) {
					h := startHarness(t, mode)
					subject := streamTopicNameReplacer.Replace(t.Name())
					opts := &SubscriptionOptions{Mode: mode}
					if durable {
						opts.DurableName = "retained"
					}
					ds, err := openSubscription(h.modern, subject, opts)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = ds.Close() })
					info := ds.(*subscription).info()
					lifecycleCloseCalls(t, ds.Close, concurrent, nil)
					if msgs, err := ds.ReceiveBatch(t.Context(), 1); len(msgs) != 0 || !errors.Is(err, nats.ErrBadSubscription) {
						t.Errorf("ReceiveBatch after Close = %d messages, %v", len(msgs), err)
					}
					_, err = h.consumerInfo(t.Context(), info.Stream, info.Name)
					if durable && err != nil {
						t.Errorf("durable was not retained: %v", err)
					}
					if !durable && !errors.Is(err, jetstream.ErrConsumerNotFound) {
						t.Errorf("ephemeral lookup = %v", err)
					}
					lifecycleConnectionUsable(t, h, subject)
				})
			}
		}
	}
}

func TestSubscriptionCloseUnblocksReceive(t *testing.T) {
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		t.Run(mode.String(), func(t *testing.T) {
			h := startHarness(t, mode)
			ds, _, err := h.CreateSubscription(t.Context(), nil, t.Name())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = ds.Close() })
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			started := make(chan struct{})
			received := make(chan error, 1)
			go func() {
				close(started)
				// Empty polls are allowed by the driver. Keep receiving until shutdown
				// or an error, without depending on which idle poll Close interrupts.
				for {
					msgs, err := ds.ReceiveBatch(ctx, 1)
					if len(msgs) != 0 {
						received <- errors.New("unexpected delivery")
						return
					}
					if err != nil {
						received <- err
						return
					}
				}
			}()
			<-started
			select {
			case err := <-received:
				t.Fatalf("idle receive ended before Close: %v", err)
			case <-time.After(20 * time.Millisecond):
			}
			if err := ds.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-received:
				if errors.Is(err, context.DeadlineExceeded) || err == nil {
					t.Errorf("shutdown did not interrupt ReceiveBatch: %v", err)
				}
			case <-ctx.Done():
				t.Fatal("ReceiveBatch remained blocked after Close")
			}
		})
	}
}

func TestSubscriptionCloseAfterConsumerDeletion(t *testing.T) {
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		t.Run(mode.String(), func(t *testing.T) {
			h := startHarness(t, mode)
			ds, _, err := h.CreateSubscription(t.Context(), nil, t.Name())
			if err != nil {
				t.Fatal(err)
			}
			info := ds.(*subscription).info()
			if err := h.modern.DeleteConsumer(t.Context(), info.Stream, info.Name); err != nil {
				t.Fatal(err)
			}
			lifecycleCloseCalls(t, ds.Close, true, nil)
			lifecycleConnectionUsable(t, h, streamTopicNameReplacer.Replace(t.Name()))
		})
	}
}

func TestSubscriptionCloseCleanupError(t *testing.T) {
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		t.Run(mode.String(), func(t *testing.T) {
			h := startHarness(t, mode)
			ds, _, err := h.CreateSubscription(t.Context(), nil, t.Name())
			if err != nil {
				t.Fatal(err)
			}
			h.nc.Close()
			// An owned ephemeral still needs server-side deletion. All Close callers
			// must see the cleanup failure, including callers after cleanup completes.
			lifecycleCloseCalls(t, ds.Close, true, nats.ErrConnectionClosed)
			lifecycleCloseCalls(t, ds.Close, false, nats.ErrConnectionClosed)
		})
	}
}

func lifecycleCloseCalls(t *testing.T, closeDriver func() error, concurrent bool, want error) {
	t.Helper()
	const count = 8
	results := make(chan error, count)
	var wg sync.WaitGroup
	for range count {
		if concurrent {
			wg.Go(func() { results <- closeDriver() })
		} else {
			results <- closeDriver()
		}
	}
	wg.Wait()
	close(results)
	for err := range results {
		if !errors.Is(err, want) {
			t.Errorf("Close = %v, want %v", err, want)
		}
	}
}

func lifecycleConnectionUsable(t *testing.T, h *harness, subject string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := h.modern.Publish(ctx, subject, []byte("shared connection survives")); err != nil {
		t.Errorf("shared connection unusable after Close: %v", err)
	}
}
