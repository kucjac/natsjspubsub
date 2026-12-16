// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"errors"
	"net/url"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/nats-io/nats.go"
	"gocloud.dev/pubsub"
)

// Block every handler in BeforeSend. Once the other goroutines are all
// parked, the number of callbacks measures the effective Go Cloud limit.
// Returning an error keeps network I/O outside the synctest bubble.
func TestMaxPublishConcurrency(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	defaults := TopicOptions{MaxPublishConcurrency: 4, MetadataEncoding: MetadataEncodingNative}
	opener := URLOpener{JetStream: h.modern, TopicOptions: defaults}
	cases := []struct {
		name   string
		opts   *TopicOptions
		useURL bool
		query  string
		want   int
		wire   string
	}{
		{"nil", nil, false, "", 10, "a%2Bb"},
		{"zero", &TopicOptions{}, false, "", 10, "a%2Bb"},
		{"single", &TopicOptions{MaxPublishConcurrency: 1}, false, "", 1, "a%2Bb"},
		{"higher", &TopicOptions{MaxPublishConcurrency: 32}, false, "", 32, "a%2Bb"},
		{"inherit", nil, true, "", 4, "a+b"},
		{"reset", nil, true, "maxpublishconcurrency=0", 10, "a+b"},
		{"override", nil, true, "MaxPublishConcurrency=2", 2, "a+b"},
		{"combined", nil, true, "metadataencoding=auto&maxpublishconcurrency=64", 64, "a%2Bb"},
		{"reverse", nil, true, "maxpublishconcurrency=3&metadataencoding=legacy", 3, "a%2Bb"},
	}
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		release := make(chan struct{})
		stop := errors.New("stop before publish")
		active := make([]atomic.Int32, len(cases))
		for i, tc := range cases {
			go func() {
				var topic *pubsub.Topic
				var err error
				if tc.useURL {
					topic, err = opener.OpenTopicURL(ctx, &url.URL{Host: "orders", RawQuery: tc.query})
				} else {
					topic, err = OpenTopic(h.modern, "orders", tc.opts)
				}
				if err != nil {
					t.Errorf("%s: %v", tc.name, err)
					return
				}
				defer topic.Shutdown(ctx)
				done := make(chan error, tc.want+2)
				for range tc.want + 2 {
					go func() {
						done <- topic.Send(ctx, &pubsub.Message{
							Metadata: map[string]string{"Label": "a+b"},
							BeforeSend: func(as func(any) bool) error {
								var native *nats.Msg
								if !as(&native) || native.Header.Get("Label") != tc.wire {
									return errors.New("wrong metadata encoding")
								}
								active[i].Add(1)
								<-release
								return stop
							},
						})
					}()
				}
				for range tc.want + 2 {
					if err := <-done; !errors.Is(err, stop) {
						t.Errorf("%s: Send = %v", tc.name, err)
					}
				}
			}()
		}
		synctest.Wait()
		for i, tc := range cases {
			if got := int(active[i].Load()); got != tc.want {
				t.Errorf("%s: %d simultaneous handlers, want %d", tc.name, got, tc.want)
			}
		}
		close(release)
		synctest.Wait()
	})
	if opener.TopicOptions != defaults {
		t.Fatalf("opener defaults mutated: %+v", opener.TopicOptions)
	}
}

func TestInvalidPublishConcurrency(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	opener := URLOpener{JetStream: h.modern}
	ctx := t.Context()
	if topic, err := OpenTopic(h.modern, t.Name(), &TopicOptions{MaxPublishConcurrency: -1}); err == nil {
		topic.Shutdown(ctx)
		t.Error("accepted negative concurrency")
	}
	for _, query := range []string{
		"maxpublishconcurrency=-1", "maxpublishconcurrency=", "maxpublishconcurrency=one",
		"maxpublishconcurrency=1.5", "maxpublishconcurrency=18446744073709551616",
		"maxpublishconcurrency=2&maxpublishconcurrency=3",
		"maxpublishconcurrency=2&MaxPublishConcurrency=3",
		"maxpublishconcurrency=2&unknown=3",
		"maxpublishconcurrency=2&metadataencoding=native&MetadataEncoding=auto",
	} {
		if topic, err := opener.OpenTopicURL(ctx, &url.URL{Host: t.Name(), RawQuery: query}); err == nil {
			topic.Shutdown(ctx)
			t.Errorf("accepted topic query %q", query)
		}
	}
	if sub, err := opener.OpenSubscriptionURL(ctx, &url.URL{Host: t.Name(), RawQuery: "maxpublishconcurrency=2"}); err == nil {
		sub.Shutdown(ctx)
		t.Error("subscription accepted topic-only parameter")
	}
}
