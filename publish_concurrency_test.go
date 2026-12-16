// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub"
)

// Verify every send result against the broker. Concurrent sends may reach
// JetStream in any order, but a failed send must not poison another result.
func TestPublishConcurrency(t *testing.T) {
	for _, tc := range []struct {
		name    string
		workers int
		mixed   bool
		limit   int
	}{
		{"serialized", 1, false, 0},
		{"concurrent", 32, false, 0},
		{"mixed", 32, true, 0},
		{"mixed single handler", 32, true, 1},
		{"mixed higher limit", 32, true, 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := startHarness(t, SubscriptionModePull)
			subject := streamTopicNameReplacer.Replace(t.Name())
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			topic, err := OpenTopic(h.modern, subject, &TopicOptions{MaxPublishConcurrency: tc.limit})
			if err != nil {
				t.Fatal(err)
			}
			defer topic.Shutdown(ctx)
			const count = 256
			rejected := errors.New("rejected by callback")
			start := make(chan struct{})
			var wg sync.WaitGroup
			for worker := range tc.workers {
				wg.Go(func() {
					<-start
					for id := worker; id < count; id += tc.workers {
						msg := &pubsub.Message{Body: []byte(strconv.Itoa(id))}
						if tc.mixed {
							switch id % 4 {
							case 0:
								msg.BeforeSend = func(func(any) bool) error { return rejected }
							case 1:
								msg.Metadata = map[string]string{jetstream.ExpectedStreamHeader: "wrong-stream"}
							}
						}
						err := topic.Send(ctx, msg)
						switch {
						case tc.mixed && id%4 == 0:
							if !errors.Is(err, rejected) {
								t.Errorf("send %d: want callback rejection, got %v", id, err)
							}
						case tc.mixed && id%4 == 1:
							var api *jetstream.APIError
							if !topic.ErrorAs(err, &api) || api.ErrorCode != jetstream.ErrorCode(server.JSStreamNotMatchErr) {
								t.Errorf("send %d: want stream mismatch, got %v", id, err)
							}
						case err != nil:
							t.Errorf("send %d: %v", id, err)
						}
					}
				})
			}
			close(start)
			wg.Wait()
			if err := topic.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			stream, err := h.modern.Stream(ctx, subject)
			if err != nil {
				t.Fatal(err)
			}
			seen := make(map[int]bool)
			for seq := uint64(1); seq <= stream.CachedInfo().State.Msgs; seq++ {
				stored, err := stream.GetMsg(ctx, seq)
				if err != nil {
					t.Fatal(err)
				}
				id, err := strconv.Atoi(string(stored.Data))
				if err != nil || id < 0 || id >= count || seen[id] {
					t.Fatalf("invalid or duplicate payload at %d: %q", seq, stored.Data)
				}
				if tc.workers == 1 && uint64(id+1) != seq {
					t.Fatalf("serialized send %d stored at sequence %d", id, seq)
				}
				seen[id] = true
			}
			for id := range count {
				if want := !tc.mixed || id%4 >= 2; seen[id] != want {
					t.Errorf("send %d: stored = %t, want %t", id, seen[id], want)
				}
			}
		})
	}
}
