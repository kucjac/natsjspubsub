// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"errors"
	"net/url"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub"
)

func TestSubscriptionOptionsValidate(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name    string
		opts    *SubscriptionOptions
		wantErr bool
	}{
		{"nil", nil, false},
		{"defaults", &SubscriptionOptions{}, false},
		{"pull", &SubscriptionOptions{DurableName: "reader", AckWait: time.Second, PullOptions: PullSubscriptionOptions{MaxRequestBatch: 10, MaxRequestBytes: 1024}}, false},
		{"push", &SubscriptionOptions{Mode: SubscriptionModePush, PushOptions: PushSubscriptionOptions{DeliverySubject: "delivery", DeliveryGroup: "workers", IdleHeartbeat: time.Second, RateLimit: 1024, HeadersOnly: true}}, false},
		{"sequence", &SubscriptionOptions{StartAt: StartPositionSequenceStart, StartSequence: 1}, false},
		{"time", &SubscriptionOptions{StartAt: StartPositionTimeStart, StartTime: now}, false},
		{"bind", &SubscriptionOptions{DurableName: "reader", Bind: &BindOption{Stream: "stream", Consumer: "reader"}}, false},
		{"bind stream", &SubscriptionOptions{BindStream: &BindStreamOption{Stream: "stream"}}, false},
		{"lookup stream", &SubscriptionOptions{BindStream: &BindStreamOption{}}, false},
		{"negative ack wait", &SubscriptionOptions{AckWait: -time.Second}, true},
		{"unknown start", &SubscriptionOptions{StartAt: StartPosition(99)}, true},
		{"missing sequence", &SubscriptionOptions{StartAt: StartPositionSequenceStart}, true},
		{"missing time", &SubscriptionOptions{StartAt: StartPositionTimeStart}, true},
		{"unpaired sequence", &SubscriptionOptions{StartSequence: 1}, true},
		{"unpaired time", &SubscriptionOptions{StartTime: now}, true},
		{"defer durable syntax", &SubscriptionOptions{DurableName: "a.b"}, false},
		{"defer stream syntax", &SubscriptionOptions{BindStream: &BindStreamOption{Stream: "a.*"}}, false},
		{"bind conflict", &SubscriptionOptions{BindStream: &BindStreamOption{}, Bind: &BindOption{Stream: "stream", Consumer: "reader"}}, true},
		{"missing bind stream", &SubscriptionOptions{Bind: &BindOption{Consumer: "reader"}}, true},
		{"missing bind consumer", &SubscriptionOptions{Bind: &BindOption{Stream: "stream"}}, true},
		{"defer bind stream syntax", &SubscriptionOptions{Bind: &BindOption{Stream: "a.>", Consumer: "reader"}}, false},
		{"defer bind consumer syntax", &SubscriptionOptions{Bind: &BindOption{Stream: "stream", Consumer: "a.*"}}, false},
		{"durable mismatch", &SubscriptionOptions{DurableName: "other", Bind: &BindOption{Stream: "stream", Consumer: "reader"}}, true},
		{"unknown mode", &SubscriptionOptions{Mode: SubscriptionMode(99)}, true},
		{"push options on pull", &SubscriptionOptions{PushOptions: PushSubscriptionOptions{HeadersOnly: true}}, true},
		{"pull options on push", &SubscriptionOptions{Mode: SubscriptionModePush, PullOptions: PullSubscriptionOptions{MaxRequestBatch: 1}}, true},
		{"negative batch", &SubscriptionOptions{PullOptions: PullSubscriptionOptions{MaxRequestBatch: -1}}, true},
		{"negative bytes", &SubscriptionOptions{PullOptions: PullSubscriptionOptions{MaxRequestBytes: -1}}, true},
		{"negative heartbeat", &SubscriptionOptions{Mode: SubscriptionModePush, PushOptions: PushSubscriptionOptions{IdleHeartbeat: -time.Second}}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.opts.Validate(); (err != nil) != tt.wantErr {
				t.Fatalf("Validate() = %v, want error %v", err, tt.wantErr)
			}
		})
	}
}

func TestSubscriptionNativeNameErrors(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	subject := t.Name()
	opener := URLOpener{JetStream: h.modern}
	// Modern JetStream validates names consistently on creation and lookup.
	type nameCase struct {
		name  string
		opts  SubscriptionOptions
		query string
		want  error
	}
	tests := []nameCase{
		{"durable lookup", SubscriptionOptions{DurableName: "a.b"}, "durablename=a.b", jetstream.ErrInvalidConsumerName},
		{"durable create", SubscriptionOptions{DurableName: "a b", StartAt: StartPositionFirst}, "durablename=a+b&startat=first", jetstream.ErrInvalidConsumerName},
		{"server rejection", SubscriptionOptions{DurableName: "a*b"}, "durablename=a*b", jetstream.ErrInvalidConsumerName},
		{"stream", SubscriptionOptions{BindStream: &BindStreamOption{Stream: "a.b"}}, "bindstream=a.b", jetstream.ErrInvalidStreamName},
		{"durable stream", SubscriptionOptions{DurableName: "reader", BindStream: &BindStreamOption{Stream: "a.b"}}, "durablename=reader&bindstream=a.b", jetstream.ErrInvalidStreamName},
		{"stream lookup", SubscriptionOptions{BindStream: &BindStreamOption{Stream: "a>b"}}, "bindstream=a%3Eb", jetstream.ErrInvalidStreamName},
		{"bind stream", SubscriptionOptions{Bind: &BindOption{Stream: "a.b", Consumer: "reader"}}, "bind=a.b&bind=reader", jetstream.ErrInvalidStreamName},
		{"bind consumer", SubscriptionOptions{Bind: &BindOption{Stream: subject, Consumer: "a.b"}}, "bind=" + subject + "&bind=a.b", jetstream.ErrInvalidConsumerName},
		{"bind lookup", SubscriptionOptions{Bind: &BindOption{Stream: subject, Consumer: "a*b"}}, "bind=" + subject + "&bind=a*b", jetstream.ErrInvalidConsumerName},
		{"empty stream", SubscriptionOptions{Bind: &BindOption{Consumer: "reader"}}, "bind=&bind=reader", jetstream.ErrStreamNameRequired},
		{"empty consumer", SubscriptionOptions{Bind: &BindOption{Stream: subject}}, "bind=" + subject + "&bind=", jetstream.ErrInvalidConsumerName},
	}
	for _, mode := range []string{"pull", "push", "queue"} {
		cases := tests
		if mode == "queue" {
			cases = append(cases, nameCase{"implicit durable", SubscriptionOptions{PushOptions: PushSubscriptionOptions{DeliveryGroup: "a.b"}}, "deliverygroup=a.b", jetstream.ErrInvalidConsumerName})
		}
		for _, tc := range cases {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				opts, query := tc.opts, tc.query
				if mode == "queue" && opts.PushOptions.DeliveryGroup == "" {
					opts.PushOptions.DeliveryGroup = "workers"
					query += "&deliverygroup=workers"
				}
				var sub *pubsub.Subscription
				var err error
				if mode == "pull" {
					sub, err = OpenPullSubscription(h.modern, subject, opts.DurableName, &opts)
				} else {
					query += "&mode=push"
					sub, err = OpenPushSubscription(h.modern, subject, &opts)
				}
				check := func(path string, sub *pubsub.Subscription, err error) {
					t.Helper()
					if sub != nil {
						sub.Shutdown(t.Context())
						t.Errorf("%s unexpectedly returned a subscription", path)
					}
					if !errors.Is(err, tc.want) {
						t.Errorf("%s got %v, want %v", path, err, tc.want)
					}
				}
				check("constructor", sub, err)
				sub, err = opener.OpenSubscriptionURL(t.Context(), &url.URL{Scheme: Scheme, Host: subject, RawQuery: query})
				check("URL", sub, err)
			})
		}
	}
}

func TestSubscriptionURLInvalidOptions(t *testing.T) {
	ctx := context.Background()
	dh, err := newHarness(ctx, t)
	if err != nil {
		t.Fatal(err)
	}
	defer dh.Close()
	opener := &URLOpener{JetStream: dh.(*harness).modern}
	subject := streamTopicNameReplacer.Replace(t.Name())
	tests := []string{
		"unknown=value",
		"mode=pull&Mode=push",
		"mode=push;ackwait=bad",
		"mode=other",
		"ackwait=bad",
		"ackwait=-1s",
		"startat=other",
		"startat=sequence",
		"startat=time",
		"startsequence=-1",
		"startsequence=18446744073709551616",
		"startsequence=1",
		"starttime=bad",
		"starttime=2026-12-16T12:00:00Z",
		"idleheartbeat=bad",
		"mode=push&idleheartbeat=-1s",
		"ratelimit=-1",
		"ratelimit=18446744073709551616",
		"headersonly=bad",
		"maxrequestbatch=bad",
		"maxrequestbatch=-1",
		"maxrequestbytes=bad",
		"maxrequestbytes=-1",
		"bind=stream",
		"bind=stream&bind=consumer&bind=extra",
		"bind=stream&bind=consumer&bindstream=stream",
		"deliverysubject=delivery",
		"mode=push&maxrequestbatch=1",
	}
	for _, key := range []string{
		"ackwait",
		"durablename",
		"mode",
		"startat",
		"startsequence",
		"starttime",
		"deliverysubject",
		"deliverygroup",
		"idleheartbeat",
		"ratelimit",
		"headersonly",
		"maxrequestbatch",
		"maxrequestbytes",
		"bindstream",
	} {
		tests = append(tests, key+"=1&"+key+"=2")
	}
	for _, query := range tests {
		t.Run(query, func(t *testing.T) {
			u, err := url.Parse("natsjs://" + subject + "?" + query)
			if err != nil {
				t.Fatal(err)
			}
			sub, err := opener.OpenSubscriptionURL(ctx, u)
			if sub != nil {
				sub.Shutdown(context.Background())
			}
			if err == nil {
				t.Fatal("OpenSubscriptionURL succeeded for invalid options")
			}
		})
	}
}

func TestSubscriptionURLConsumerConfig(t *testing.T) {
	tests := []struct {
		name, query string
		check       func(*testing.T, jetstream.ConsumerConfig)
	}{
		{"pull", "mode=pull&durablename=reader&ackwait=3s&startat=first&maxrequestbatch=7&maxrequestbytes=2048", func(t *testing.T, c jetstream.ConsumerConfig) {
			if c.Durable != "reader" || c.AckWait != 3*time.Second || c.DeliverPolicy != jetstream.DeliverAllPolicy || c.MaxRequestBatch != 7 || c.MaxRequestMaxBytes != 2048 || c.DeliverSubject != "" {
				t.Fatalf("unexpected pull config: %+v", c)
			}
		}},
		{"push", "mode=push&durablename=reader&ackwait=4s&deliverysubject=delivery&idleheartbeat=1s&ratelimit=8192&headersonly=true&startat=lastreceived", func(t *testing.T, c jetstream.ConsumerConfig) {
			if c.Durable != "reader" || c.AckWait != 4*time.Second || c.DeliverSubject != "delivery" || c.IdleHeartbeat != time.Second || c.RateLimit != 8192 || !c.HeadersOnly || c.DeliverPolicy != jetstream.DeliverLastPolicy {
				t.Fatalf("unexpected push config: %+v", c)
			}
		}},
		{"sequence", "startat=sequence&startsequence=12", func(t *testing.T, c jetstream.ConsumerConfig) {
			if c.DeliverPolicy != jetstream.DeliverByStartSequencePolicy || c.OptStartSeq != 12 {
				t.Fatalf("unexpected sequence config: %+v", c)
			}
		}},
		{"time", "startat=time&starttime=2026-12-16T12:00:00Z", func(t *testing.T, c jetstream.ConsumerConfig) {
			if c.DeliverPolicy != jetstream.DeliverByStartTimePolicy || c.OptStartTime == nil || c.OptStartTime.Format(time.RFC3339) != "2026-12-16T12:00:00Z" {
				t.Fatalf("unexpected time config: %+v", c)
			}
		}},
		{"queue", "mode=push&deliverygroup=workers", func(t *testing.T, c jetstream.ConsumerConfig) {
			if c.DeliverGroup != "workers" {
				t.Fatalf("unexpected queue config: %+v", c)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			dh, err := newHarness(ctx, t)
			if err != nil {
				t.Fatal(err)
			}
			defer dh.Close()
			h := dh.(*harness)
			subject := streamTopicNameReplacer.Replace(t.Name())
			u, err := url.Parse("natsjs://" + subject + "?" + tt.query)
			if err != nil {
				t.Fatal(err)
			}
			sub, err := (&URLOpener{JetStream: h.modern}).OpenSubscriptionURL(ctx, u)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Shutdown(ctx)
			info, err := subscriptionFixtureInfo(t, sub)
			if err != nil {
				t.Fatal(err)
			}
			tt.check(t, info.Config)
		})
	}
}

func TestSubscriptionURLStartPrecedence(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	subject := streamTopicNameReplacer.Replace(t.Name())
	const stamp = "2026-12-16T12:00:00Z"
	when := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	var sequence, timed SubscriptionOptions
	sequence.StartAtSequence(42)
	timed.StartAtTime(when)
	tests := []struct {
		name     string
		defaults SubscriptionOptions
		query    string
		policy   jetstream.DeliverPolicy
		seq      uint64
		start    time.Time
	}{
		{"no override", sequence, "", jetstream.DeliverByStartSequencePolicy, 42, time.Time{}},
		{"first", sequence, "startat=first", jetstream.DeliverAllPolicy, 0, time.Time{}},
		{"new only", sequence, "startat=newonly", jetstream.DeliverNewPolicy, 0, time.Time{}},
		{"last", timed, "mode=push&StartAt=lastreceived", jetstream.DeliverLastPolicy, 0, time.Time{}},
		{"keep sequence", sequence, "startat=sequence", jetstream.DeliverByStartSequencePolicy, 42, time.Time{}},
		{"replace sequence", sequence, "startat=sequence&startsequence=100", jetstream.DeliverByStartSequencePolicy, 100, time.Time{}},
		{"keep time", timed, "startat=time", jetstream.DeliverByStartTimePolicy, 0, when},
		{"replace time", timed, "starttime=2026-12-16T13:00:00Z", jetstream.DeliverByStartTimePolicy, 0, when.Add(time.Hour)},
		{"switch to sequence", timed, "StartSequence=7&startat=sequence", jetstream.DeliverByStartSequencePolicy, 7, time.Time{}},
		{"switch to time", sequence, "startat=time&starttime=" + stamp, jetstream.DeliverByStartTimePolicy, 0, when},
		{"time first", sequence, "starttime=" + stamp + "&startat=time", jetstream.DeliverByStartTimePolicy, 0, when},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := URLOpener{JetStream: h.modern, SubscriptionOptions: tt.defaults}
			u := &url.URL{Scheme: Scheme, Host: subject, RawQuery: tt.query}
			sub, err := o.OpenSubscriptionURL(t.Context(), u)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Shutdown(t.Context())
			if o.SubscriptionOptions != tt.defaults {
				t.Fatal("opening a subscription changed the opener defaults")
			}
			info, err := subscriptionFixtureInfo(t, sub)
			if err != nil {
				t.Fatal(err)
			}
			cfg := info.Config
			var start time.Time
			if cfg.OptStartTime != nil {
				start = *cfg.OptStartTime
			}
			if cfg.DeliverPolicy != tt.policy || cfg.OptStartSeq != tt.seq || !start.Equal(tt.start) {
				t.Fatalf("got policy %v, sequence %d, time %v, want %v, %d, %v", cfg.DeliverPolicy, cfg.OptStartSeq, start, tt.policy, tt.seq, tt.start)
			}
		})
	}
	for _, query := range []string{
		"startat=first&startsequence=42",
		"startat=first&startsequence=0",
		"startat=first&starttime=0001-01-01T00:00:00Z",
		"StartSequence=42&startat=first",
		"startat=newonly&starttime=" + stamp,
		"starttime=" + stamp + "&startat=sequence",
		"startat=time&startsequence=42&starttime=" + stamp,
		"startat=time",
	} {
		t.Run(query, func(t *testing.T) {
			o := URLOpener{JetStream: h.modern, SubscriptionOptions: sequence}
			u := &url.URL{Scheme: Scheme, Host: subject, RawQuery: query}
			if sub, err := o.OpenSubscriptionURL(t.Context(), u); err == nil {
				sub.Shutdown(t.Context())
				t.Fatal("accepted conflicting or incomplete start options")
			}
			if o.SubscriptionOptions != sequence {
				t.Fatal("failed open changed the opener defaults")
			}
		})
	}
}

func TestChangeStartPosition(t *testing.T) {
	var opts SubscriptionOptions
	opts.StartAtTime(time.Now())
	opts.StartAtSequence(2)
	if err := opts.Validate(); err != nil {
		t.Error(err)
	}
	opts.StartWithLastReceived()
	if err := opts.Validate(); err != nil {
		t.Error(err)
	}
	opts.StartAtSequence(3)
	opts.StartAtTime(time.Now())
	if err := opts.Validate(); err != nil {
		t.Error(err)
	}
	opts.DeliverAllAvailable()
	if err := opts.Validate(); err != nil {
		t.Error(err)
	}
}

// subscriptionFixtureInfo reads broker state from the exposed modern consumer.
func subscriptionFixtureInfo(t *testing.T, sub *pubsub.Subscription) (*jetstream.ConsumerInfo, error) {
	t.Helper()
	var pull jetstream.Consumer
	var push jetstream.PushConsumer
	if sub.As(&pull) {
		return pull.Info(t.Context())
	} else if sub.As(&push) {
		return push.Info(t.Context())
	} else {
		t.Fatal("subscription does not expose a JetStream consumer")
	}
	return nil, errors.New("missing JetStream consumer")
}
