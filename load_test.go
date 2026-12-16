// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gocloud.dev/pubsub"
)

// TestSustained exercises concurrent Go Cloud sends, receives and asynchronous
// acknowledgements against a real broker. Qualification runs can increase
// NATSJS_LOAD_MESSAGES and NATSJS_LOAD_TIMEOUT (a Go duration).
func TestSustained(t *testing.T) {
	if testing.Short() {
		t.Skip("sustained broker traffic")
	}
	count := 4000
	if raw := os.Getenv("NATSJS_LOAD_MESSAGES"); raw != "" {
		var err error
		count, err = strconv.Atoi(raw)
		if err != nil || count < 1 || count > 1000000 {
			t.Fatal("NATSJS_LOAD_MESSAGES must be between 1 and 1000000")
		}
	}
	timeout := 2 * time.Minute
	if raw := os.Getenv("NATSJS_LOAD_TIMEOUT"); raw != "" {
		var err error
		timeout, err = time.ParseDuration(raw)
		if err != nil || timeout <= 0 {
			t.Fatal("NATSJS_LOAD_TIMEOUT must be a positive Go duration")
		}
	}
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		t.Run(mode.String(), func(t *testing.T) {
			h := startHarness(t, mode)
			subject := streamTopicNameReplacer.Replace(t.Name())
			topic, err := OpenTopic(h.modern, subject, nil)
			if err != nil {
				t.Fatal(err)
			}
			var sub *pubsub.Subscription
			if mode == SubscriptionModePull {
				sub, err = OpenPullSubscription(h.modern, subject, "sustained", &SubscriptionOptions{PullOptions: PullSubscriptionOptions{MaxRequestBatch: 32}})
			} else {
				sub, err = OpenPushSubscription(h.modern, subject, &SubscriptionOptions{DurableName: "sustained"})
			}
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				if err := topic.Shutdown(cleanupCtx); err != nil {
					t.Errorf("topic shutdown: %v", err)
				}
				if err := sub.Shutdown(cleanupCtx); err != nil {
					t.Errorf("subscription shutdown: %v", err)
				}
			}()
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			const workers = 8
			var sendNext, receiveNext atomic.Int64
			seen := make([]bool, count)
			var seenMu sync.Mutex
			var wg sync.WaitGroup
			failures := make(chan error, 2*workers)
			fail := func(err error) { failures <- err; cancel() }
			started := time.Now()
			for range workers {
				wg.Go(func() {
					for {
						id := int(sendNext.Add(1) - 1)
						if id >= count {
							return
						}
						if err := topic.Send(ctx, &pubsub.Message{Body: []byte(strconv.Itoa(id)), Metadata: map[string]string{"id": strconv.Itoa(id)}}); err != nil {
							fail(fmt.Errorf("send %d: %w", id, err))
							return
						}
					}
				})
				wg.Go(func() {
					for {
						if receiveNext.Add(1) > int64(count) {
							return
						}
						msg, err := sub.Receive(ctx)
						if err != nil {
							fail(fmt.Errorf("receive: %w", err))
							return
						}
						id, err := strconv.Atoi(string(msg.Body))
						if err != nil || id < 0 || id >= count || msg.Metadata["id"] != string(msg.Body) {
							msg.Ack()
							fail(fmt.Errorf("invalid message body %q, metadata %v", msg.Body, msg.Metadata))
							return
						}
						seenMu.Lock()
						duplicate := seen[id]
						seen[id] = true
						seenMu.Unlock()
						msg.Ack()
						if duplicate {
							fail(fmt.Errorf("duplicate ID %d", id))
							return
						}
					}
				})
			}
			wg.Wait()
			close(failures)
			for err := range failures {
				t.Error(err)
			}
			if t.Failed() {
				return
			}
			for id, received := range seen {
				if !received {
					t.Fatalf("missing ID %d", id)
				}
			}
			// Ack() queues work in Go Cloud; wait for broker evidence, not merely the
			// application receive count, before declaring all messages acknowledged.
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for {
				info, err := h.consumerInfo(ctx, subject, "sustained")
				if err != nil {
					t.Fatal(err)
				}
				if info.NumAckPending == 0 && info.NumPending == 0 && info.AckFloor.Stream == uint64(count) {
					t.Logf("%d unique messages acknowledged in %s (8 senders, 8 receivers)", count, time.Since(started))
					break
				}
				select {
				case <-ctx.Done():
					t.Fatalf("waiting for acknowledgements: %v; ack floor=%d pending=%d unacked=%d", ctx.Err(), info.AckFloor.Stream, info.NumPending, info.NumAckPending)
				case <-ticker.C:
				}
			}
		})
	}
}
