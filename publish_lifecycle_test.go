// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gocloud.dev/gcerrors"
	"gocloud.dev/pubsub"
)

func TestPublishCanceledBeforeSend(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	subject := streamTopicNameReplacer.Replace(t.Name())
	topic, err := OpenTopic(h.modern, subject, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer topic.Shutdown(context.Background())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var before, after atomic.Int32
	err = topic.Send(ctx, &pubsub.Message{Body: []byte("canceled"),
		BeforeSend: func(func(any) bool) error { before.Add(1); return nil },
		AfterSend:  func(func(any) bool) error { after.Add(1); return nil },
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Send = %v, want canceled", err)
	}
	if before.Load() != 0 || after.Load() != 0 {
		t.Fatal("callbacks ran for pre-canceled send")
	}
	publishLifecycleCount(t, h, 0)
}

func TestPublishCanceledDuringBeforeSend(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	subject := streamTopicNameReplacer.Replace(t.Name())
	topic, err := OpenTopic(h.modern, subject, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer func() { unblock(); _ = topic.Shutdown(ctx) }()
	sendCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var after atomic.Int32
	sent := make(chan error, 1)
	go func() {
		sent <- topic.Send(sendCtx, &pubsub.Message{Body: []byte("eventual"),
			BeforeSend: func(func(any) bool) error { close(entered); <-release; return nil },
			AfterSend:  func(func(any) bool) error { after.Add(1); return nil },
		})
	}()
	publishLifecycleWait(t, ctx, entered)
	cancel()
	if err := publishLifecycleResult(t, ctx, sent); !errors.Is(err, context.Canceled) {
		t.Fatalf("Send = %v, want canceled", err)
	}
	publishLifecycleCount(t, h, 0)
	if after.Load() != 0 {
		t.Fatal("AfterSend ran while BeforeSend was blocked")
	}
	// Go Cloud's batch owns its context: cancellation returns to the caller but
	// cannot retract a message already handed to the driver.
	unblock()
	if err := topic.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if after.Load() != 1 {
		t.Fatalf("AfterSend calls = %d, want 1", after.Load())
	}
	publishLifecycleCount(t, h, 1)
	msg, err := h.stream.GetLastMsgForSubject(ctx, subject)
	if err != nil || string(msg.Data) != "eventual" {
		t.Fatalf("stored message = %v, %v", msg, err)
	}
}

func TestPublishShutdownPending(t *testing.T) {
	for _, bounded := range []bool{false, true} {
		name := "wait"
		if bounded {
			name = "cancel"
		}
		t.Run(name, func(t *testing.T) {
			h := startHarness(t, SubscriptionModePull)
			subject := streamTopicNameReplacer.Replace(t.Name())
			topic, err := OpenTopic(h.modern, subject, nil)
			if err != nil {
				t.Fatal(err)
			}
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer func() { unblock(); _ = topic.Shutdown(ctx) }()
			var before, after atomic.Int32
			sent := make(chan error, 1)
			go func() {
				sent <- topic.Send(ctx, &pubsub.Message{Body: []byte("pending"),
					BeforeSend: func(func(any) bool) error { before.Add(1); close(entered); <-release; return nil },
					AfterSend:  func(func(any) bool) error { after.Add(1); return nil },
				})
			}()
			publishLifecycleWait(t, ctx, entered)
			shutdownCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			observing := &publishShutdownContext{Context: shutdownCtx, entered: make(chan struct{})}
			stopped := make(chan error, 1)
			go func() { stopped <- topic.Shutdown(observing) }()
			publishLifecycleWait(t, ctx, observing.entered)
			select {
			case err := <-stopped:
				t.Fatalf("Shutdown returned with pending callback: %v", err)
			default:
			}
			err = topic.Send(ctx, &pubsub.Message{Body: []byte("rejected"), BeforeSend: func(func(any) bool) error { before.Add(1); return nil }})
			if gcerrors.Code(err) != gcerrors.FailedPrecondition {
				t.Fatalf("new Send = %v, want FailedPrecondition", err)
			}
			publishLifecycleCount(t, h, 0)
			if bounded {
				cancel()
				if err := publishLifecycleResult(t, ctx, stopped); !errors.Is(err, context.Canceled) {
					t.Fatalf("Shutdown = %v, want canceled", err)
				}
				unblock()
				if err := publishLifecycleResult(t, ctx, sent); err == nil {
					t.Fatal("pending Send succeeded after shutdown cancellation")
				}
				if after.Load() != 0 {
					t.Fatal("AfterSend ran for canceled pending publish")
				}
				publishLifecycleCount(t, h, 0)
			} else {
				unblock()
				if err := publishLifecycleResult(t, ctx, sent); err != nil {
					t.Fatal(err)
				}
				if err := publishLifecycleResult(t, ctx, stopped); err != nil {
					t.Fatal(err)
				}
				if after.Load() != 1 {
					t.Fatalf("AfterSend calls = %d, want 1", after.Load())
				}
				publishLifecycleCount(t, h, 1)
			}
			if before.Load() != 1 {
				t.Fatalf("BeforeSend calls = %d, want 1", before.Load())
			}
		})
	}
}

// Shutdown evaluates Done after installing its guard against new sends.
type publishShutdownContext struct {
	context.Context
	once    sync.Once
	entered chan struct{}
}

func (c *publishShutdownContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.entered) })
	return c.Context.Done()
}

func publishLifecycleWait(t *testing.T, ctx context.Context, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

func publishLifecycleResult(t *testing.T, ctx context.Context, result <-chan error) error {
	t.Helper()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return ctx.Err()
	}
}

func publishLifecycleCount(t *testing.T, h *harness, want uint64) {
	t.Helper()
	info, err := h.stream.Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != want {
		t.Fatalf("stored messages = %d, want %d", info.State.Msgs, want)
	}
}
