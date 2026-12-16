// SPDX-License-Identifier: Apache-2.0

//go:build publishbench

package natsjspubsub

import (
	"context"
	"encoding/binary"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub"
)

// TestPublishComparison keeps sender count independent of the handler cap.
// Rotate the caps so each occupies every position once in five rounds.
func TestPublishComparison(t *testing.T) {
	t.Logf("Go %s, GOMAXPROCS=%d", runtime.Version(), runtime.GOMAXPROCS(0))
	caps := []int{1, 4, 10, 32, 64}
	for _, senders := range []int{8, 64} {
		for round := range caps {
			for i := range caps {
				handlers := caps[(round+i)%len(caps)]
				t.Run(fmt.Sprintf("senders%d/round%d/handlers%d", senders, round+1, handlers), func(t *testing.T) {
					runPublishTrial(t, senders, round+1, handlers)
				})
			}
		}
	}
}

func runPublishTrial(t *testing.T, senders, round, handlers int) {
	const warmup = 256
	const count = 50000
	h := startHarness(t, SubscriptionModePull)
	subject := streamTopicNameReplacer.Replace(t.Name())
	topic, err := OpenTopic(h.modern, subject, &TopicOptions{MaxPublishConcurrency: handlers})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	defer topic.Shutdown(ctx)
	for range warmup {
		if err := topic.Send(ctx, &pubsub.Message{Body: make([]byte, 256)}); err != nil {
			t.Fatal(err)
		}
	}
	latencies := make([]time.Duration, count)
	sequences := make([]uint64, count)
	var next atomic.Int64
	start := make(chan struct{})
	var ready, workers sync.WaitGroup
	ready.Add(senders)
	for range senders {
		workers.Go(func() {
			ready.Done()
			<-start
			for {
				id := int(next.Add(1) - 1)
				if id >= count {
					return
				}
				body := make([]byte, 256)
				binary.BigEndian.PutUint64(body, uint64(id))
				m := &pubsub.Message{Body: body, AfterSend: func(as func(any) bool) error {
					var ack *jetstream.PubAck
					if !as(&ack) || ack == nil || ack.Stream != subject || ack.Duplicate {
						return fmt.Errorf("publish %d: unexpected acknowledgment %+v", id, ack)
					}
					sequences[id] = ack.Sequence
					return nil
				}}
				sent := time.Now()
				if err := topic.Send(ctx, m); err != nil {
					t.Error(err)
					return
				}
				latencies[id] = time.Since(sent)
			}
		})
	}
	ready.Wait()
	began := time.Now()
	close(start)
	workers.Wait()
	elapsed := time.Since(began)
	if err := topic.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if t.Failed() {
		return
	}
	slices.Sort(sequences)
	for i, seq := range sequences {
		if seq != uint64(warmup+i+1) {
			t.Fatalf("missing or duplicate sequence at %d: %d", i, seq)
		}
	}
	info, err := h.stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != warmup+count {
		t.Fatalf("stored %d messages", info.State.Msgs)
	}
	slices.Sort(latencies)
	ms := func(p int) float64 { return float64(latencies[count*p/100-1]) / float64(time.Millisecond) }
	t.Logf("publish_csv %d,%d,%d,%d,%.1f,%.3f,%.3f,%.3f", senders, round, handlers, count, count/elapsed.Seconds(), ms(50), ms(95), ms(99))
}
