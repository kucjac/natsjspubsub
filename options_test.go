// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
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
		{"invalid durable", &SubscriptionOptions{DurableName: "a.b"}, true},
		{"invalid stream", &SubscriptionOptions{BindStream: &BindStreamOption{Stream: "a.*"}}, true},
		{"bind conflict", &SubscriptionOptions{BindStream: &BindStreamOption{}, Bind: &BindOption{Stream: "stream", Consumer: "reader"}}, true},
		{"missing bind stream", &SubscriptionOptions{Bind: &BindOption{Consumer: "reader"}}, true},
		{"missing bind consumer", &SubscriptionOptions{Bind: &BindOption{Stream: "stream"}}, true},
		{"invalid bind stream", &SubscriptionOptions{Bind: &BindOption{Stream: "a.>", Consumer: "reader"}}, true},
		{"invalid bind consumer", &SubscriptionOptions{Bind: &BindOption{Stream: "stream", Consumer: "a.*"}}, true},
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

func TestSubscriptionURLInvalidOptions(t *testing.T) {
	ctx := context.Background()
	dh, err := newHarness(ctx, t)
	if err != nil {
		t.Fatal(err)
	}
	defer dh.Close()
	opener := &URLOpener{JetStream: dh.(*harness).js}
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
		check       func(*testing.T, nats.ConsumerConfig)
	}{
		{"pull", "mode=pull&durablename=reader&ackwait=3s&startat=first&maxrequestbatch=7&maxrequestbytes=2048", func(t *testing.T, c nats.ConsumerConfig) {
			if c.Durable != "reader" || c.AckWait != 3*time.Second || c.DeliverPolicy != nats.DeliverAllPolicy || c.MaxRequestBatch != 7 || c.MaxRequestMaxBytes != 2048 || c.DeliverSubject != "" {
				t.Fatalf("unexpected pull config: %+v", c)
			}
		}},
		{"push", "mode=push&durablename=reader&ackwait=4s&deliverysubject=delivery&idleheartbeat=1s&ratelimit=8192&headersonly=true&startat=lastreceived", func(t *testing.T, c nats.ConsumerConfig) {
			if c.Durable != "reader" || c.AckWait != 4*time.Second || c.DeliverSubject != "delivery" || c.Heartbeat != time.Second || c.RateLimit != 8192 || !c.HeadersOnly || c.DeliverPolicy != nats.DeliverLastPolicy {
				t.Fatalf("unexpected push config: %+v", c)
			}
		}},
		{"sequence", "startat=sequence&startsequence=12", func(t *testing.T, c nats.ConsumerConfig) {
			if c.DeliverPolicy != nats.DeliverByStartSequencePolicy || c.OptStartSeq != 12 {
				t.Fatalf("unexpected sequence config: %+v", c)
			}
		}},
		{"time", "startat=time&starttime=2026-12-16T12:00:00Z", func(t *testing.T, c nats.ConsumerConfig) {
			if c.DeliverPolicy != nats.DeliverByStartTimePolicy || c.OptStartTime == nil || c.OptStartTime.Format(time.RFC3339) != "2026-12-16T12:00:00Z" {
				t.Fatalf("unexpected time config: %+v", c)
			}
		}},
		{"queue", "mode=push&deliverygroup=workers", func(t *testing.T, c nats.ConsumerConfig) {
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
			sub, err := (&URLOpener{JetStream: h.js}).OpenSubscriptionURL(ctx, u)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Shutdown(ctx)
			var ns *nats.Subscription
			if !sub.As(&ns) {
				t.Fatal("subscription does not expose NATS subscription")
			}
			info, err := ns.ConsumerInfo()
			if err != nil {
				t.Fatal(err)
			}
			tt.check(t, info.Config)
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
