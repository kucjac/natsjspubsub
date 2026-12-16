// SPDX-License-Identifier: Apache-2.0

//go:build pullbench

package natsjspubsub

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub"
	"gocloud.dev/pubsub/driver"
)

// legacyPullBaseline retains both historical receive paths for comparison.
// Only header-free messages and successful confirmed acknowledgments are used.
type legacyPullBaseline struct {
	*subscription
	legacy     *nats.Subscription
	limit      int
	fetchBatch bool
}

func (s legacyPullBaseline) ReceiveBatch(ctx context.Context, maxMessages int) ([]*driver.Message, error) {
	poll, cancel := context.WithTimeout(ctx, noMessagesPollDuration)
	defer cancel()
	var messages []*nats.Msg
	if s.fetchBatch {
		batch, err := s.legacy.FetchBatch(min(maxMessages, s.limit), nats.Context(poll))
		if err != nil {
			return nil, pollError(ctx, err)
		}
		// Drain buffered deliveries even when Done is already ready.
		for msg := range batch.Messages() {
			messages = append(messages, msg)
		}
		if len(messages) == 0 {
			return nil, pollError(ctx, batch.Error())
		}
	} else {
		var err error
		messages, err = s.legacy.Fetch(min(maxMessages, s.limit), nats.Context(poll))
		if err != nil {
			return nil, pollError(ctx, err)
		}
	}
	out := make([]*driver.Message, 0, len(messages))
	for _, msg := range messages {
		meta, err := msg.Metadata()
		if err != nil {
			return nil, err
		}
		out = append(out, &driver.Message{
			Body: msg.Data, AckID: msg, LoggableID: fmt.Sprintf("%d:%d", meta.Sequence.Stream, meta.Sequence.Consumer),
			AsFunc: func(v any) bool {
				p, ok := v.(**nats.Msg)
				if ok {
					*p = msg
				}
				return ok
			},
		})
	}
	return out, nil
}

func (s legacyPullBaseline) SendAcks(ctx context.Context, ids []driver.AckID) error {
	for _, id := range ids {
		request, cancel := context.WithTimeout(ctx, ackConfirmationTimeout)
		err := id.(*nats.Msg).AckSync(nats.Context(request))
		cancel()
		if err != nil && !errors.Is(err, nats.ErrMsgAlreadyAckd) {
			return err
		}
	}
	return nil
}

func (s legacyPullBaseline) SendNacks(ctx context.Context, ids []driver.AckID) error {
	for _, id := range ids {
		request, cancel := context.WithTimeout(ctx, ackConfirmationTimeout)
		err := id.(*nats.Msg).Nak(nats.Context(request))
		cancel()
		if err != nil && !errors.Is(err, nats.ErrMsgAlreadyAckd) {
			return err
		}
	}
	return nil
}

func (s legacyPullBaseline) As(v any) bool {
	p, ok := v.(**nats.Subscription)
	if ok {
		*p = s.legacy
	}
	return ok
}

func (s legacyPullBaseline) Close() error { return s.legacy.Unsubscribe() }

func comparisonSubscription(ctx context.Context, nc *nats.Conn, stream, method string, limit int) (*pubsub.Subscription, error) {
	const name = "reader"
	js, err := nc.JetStream()
	if err != nil {
		return nil, err
	}
	_, err = js.AddConsumer(stream, &nats.ConsumerConfig{
		Durable: name, FilterSubject: stream, DeliverPolicy: nats.DeliverAllPolicy,
		AckPolicy: nats.AckExplicitPolicy, MaxRequestBatch: limit,
	})
	if err != nil {
		return nil, err
	}
	var ds driver.Subscription
	if method == "Messages" {
		modern, err := jetstream.New(nc)
		if err != nil {
			return nil, err
		}
		ds, err = openSubscription(modern, stream, &SubscriptionOptions{
			Bind: &BindOption{Stream: stream, Consumer: name}, PullOptions: PullSubscriptionOptions{MaxRequestBatch: limit},
		})
		if err != nil {
			return nil, err
		}
	} else {
		legacy, err := js.PullSubscribe(stream, name, nats.Bind(stream, name))
		if err != nil {
			return nil, err
		}
		ds = legacyPullBaseline{subscription: &subscription{}, legacy: legacy, limit: limit, fetchBatch: method == "FetchBatch"}
	}
	bo := *recvBatcherOpts
	bo.MaxBatchSize = limit
	return pubsub.NewSubscription(ds, &bo, ackJSBatcherOpts), nil
}

type pullWorkload struct {
	name                         string
	count, burst, workers, limit int
}

// TestPullComparison runs fixed workloads, rotating client order each round.
// Run with go test -tags=pullbench -run '^TestPullComparison$' -v -count=1 .
func TestPullComparison(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	methods := []string{"FetchBatch", "Fetch", "Messages"}
	for _, w := range []pullWorkload{
		{"sparse", 16, 1, 1, 8}, {"bursts", 80, 5, 1, 8},
		{"paced", 120, 1, 1, 8},
		{"backlog1", 4000, 0, 1, 1}, {"backlog8", 4000, 0, 1, 8}, {"parallel8", 4000, 0, 4, 8},
		{"long8", 32000, 0, 1, 8},
		{"idle", 0, 0, 1, 8},
	} {
		for round := range 3 {
			for i := range methods {
				method := methods[(round+i)%len(methods)]
				t.Run(fmt.Sprintf("%s/%d/%s", w.name, round, method), func(t *testing.T) {
					runPullTrial(t, h, w, method)
				})
			}
		}
	}
}

func runPullTrial(t *testing.T, h *harness, w pullWorkload, method string) {
	t.Helper()
	stream := streamTopicNameReplacer.Replace(t.Name())
	if _, err := createTestStream(t.Context(), h.modern, stream); err != nil {
		t.Fatal(err)
	}
	defer h.modern.DeleteStream(t.Context(), stream)
	nc, err := nats.Connect(h.s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	payload := make([]byte, 256)
	publish := func(i int) {
		binary.BigEndian.PutUint64(payload, uint64(i))
		if _, err := h.modern.Publish(ctx, stream, payload); err != nil {
			t.Error(err)
			cancel()
			return
		}
	}
	if w.burst == 0 {
		for i := range w.count {
			publish(i)
		}
	}
	sub, err := comparisonSubscription(ctx, nc, stream, method, w.limit)
	if err != nil {
		t.Fatal(err)
	}
	if w.count == 0 {
		before := nc.Stats()
		idle, stop := context.WithTimeout(ctx, time.Second)
		_, err := sub.Receive(idle)
		stop()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("idle receive: %v", err)
		}
		after := nc.Stats()
		if err := sub.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		t.Logf("idle outbound=%d", after.OutMsgs-before.OutMsgs)
		return
	}
	seen := make([]bool, w.count)
	latency := make([]time.Duration, w.count)
	var mu sync.Mutex
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	start := time.Now()
	var wg sync.WaitGroup
	// An independent producer keeps publishing even if Receive is blocked.
	// The channel pairs timestamps with ordered deliveries on one receiver.
	var timestamps chan time.Time
	if w.name == "paced" {
		timestamps = make(chan time.Time, w.count)
		wg.Go(func() {
			tick := time.NewTicker(10 * time.Millisecond)
			defer tick.Stop()
			for i := range w.count {
				<-tick.C
				timestamps <- time.Now()
				publish(i)
			}
		})
	}
	// Sparse and burst trials use one receiver. Publish the next group only
	// after the previous group was delivered, leaving a 10 ms gap.
	for range w.workers {
		wg.Go(func() {
			var sent time.Time
			for i := range w.count / w.workers {
				if timestamps == nil && w.burst > 0 && i%w.burst == 0 {
					time.Sleep(10 * time.Millisecond)
					sent = time.Now()
					for j := range w.burst {
						publish(i + j)
					}
				}
				msg, err := sub.Receive(ctx)
				if err != nil {
					t.Error(err)
					cancel()
					return
				}
				id := binary.BigEndian.Uint64(msg.Body)
				if timestamps != nil {
					if id != uint64(i) {
						t.Errorf("received %d out of order, want %d", id, i)
					}
					sent = <-timestamps
				}
				if w.burst > 0 {
					latency[i] = time.Since(sent)
				}
				mu.Lock()
				if id >= uint64(len(seen)) || seen[id] {
					t.Errorf("unexpected message %d", id)
				} else {
					seen[id] = true
				}
				mu.Unlock()
				msg.Ack()
			}
		})
	}
	wg.Wait()
	delivered := time.Since(start)
	if err := sub.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	runtime.ReadMemStats(&after)
	if slices.Contains(seen, false) {
		t.Fatal("missing message")
	}
	info, err := h.consumerInfo(ctx, stream, "reader")
	if err != nil {
		t.Fatal(err)
	}
	if info.AckFloor.Stream != uint64(w.count) || info.NumAckPending != 0 || info.NumPending != 0 {
		t.Fatalf("incomplete acknowledgments: %+v", info)
	}
	if w.burst > 0 {
		slices.Sort(latency)
		p := func(percent int) float64 {
			return float64(latency[(percent*w.count-1)/100]) / float64(time.Millisecond)
		}
		t.Logf("latency p50=%.3f p95=%.3f p99=%.3f", p(50), p(95), p(99))
	} else {
		n := float64(w.count)
		t.Logf("backlog receive=%.0f confirmed=%.0f allocs=%.1f bytes=%.0f", n/delivered.Seconds(), n/elapsed.Seconds(), float64(after.Mallocs-before.Mallocs)/n, float64(after.TotalAlloc-before.TotalAlloc)/n)
	}
}

func pollError(ctx context.Context, err error) error {
	if errors.Is(err, nats.ErrTimeout) || errors.Is(err, context.DeadlineExceeded) {
		return ctx.Err()
	}
	return err
}
