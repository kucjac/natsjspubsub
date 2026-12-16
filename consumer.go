// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub/driver"
)

// openSubscription exposes the driver to the Go Cloud conformance harness.
func openSubscription(js jetstream.JetStream, subject string, opts *SubscriptionOptions) (driver.Subscription, error) {
	return openSubscriptionContext(context.Background(), js, subject, opts)
}

func openSubscriptionContext(ctx context.Context, js jetstream.JetStream, subject string, opts *SubscriptionOptions) (driver.Subscription, error) {
	if js == nil {
		return nil, errors.New("natsjspubsub: jetstream.JetStream is required")
	}
	if opts == nil {
		opts = &SubscriptionOptions{}
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if subject == "" || subject == "." {
		return nil, nats.ErrBadSubject
	}
	cfg := consumerConfig(subject, opts)
	name := cfg.Durable
	var stream string
	if opts.Bind != nil {
		stream, name = opts.Bind.Stream, opts.Bind.Consumer
	} else if opts.BindStream != nil {
		stream = opts.BindStream.Stream
	}
	if stream == "" {
		var err error
		stream, err = js.StreamNameBySubject(ctx, subject)
		if err != nil {
			return nil, err
		}
	}
	s := &subscription{js: js, encoding: opts.MetadataEncoding, done: make(chan struct{})}
	// Only a missing consumer permits creation. Never update a durable as
	// part of opening it: its original delivery policy and cursor must survive.
	var info *jetstream.ConsumerInfo
	if name != "" {
		err := s.lookup(ctx, stream, name, opts.Mode)
		if err == nil {
			info = s.info()
		} else if opts.Bind != nil || !errors.Is(err, jetstream.ErrConsumerNotFound) {
			return nil, err
		}
	}
	if info == nil {
		var err error
		if opts.Mode == SubscriptionModePull {
			s.pull, err = js.CreateConsumer(ctx, stream, cfg)
		} else {
			if cfg.DeliverSubject == "" {
				cfg.DeliverSubject = js.Conn().NewInbox()
			}
			s.push, err = js.CreatePushConsumer(ctx, stream, cfg)
		}
		// Another worker may have created the durable between lookup and create.
		if err != nil && name != "" && errors.Is(err, jetstream.ErrConsumerExists) {
			err = s.lookup(ctx, stream, name, opts.Mode)
		}
		if err != nil {
			return nil, err
		}
		info = s.info()
		s.owned = name == ""
	}
	err := checkConsumer(info, opts, subject)
	if err == nil {
		err = s.start(info, opts)
	}
	if err != nil {
		if s.owned {
			err = errors.Join(err, js.DeleteConsumer(ctx, stream, info.Name))
		}
		return nil, err
	}
	return s, nil
}

func (s *subscription) lookup(ctx context.Context, stream, name string, mode SubscriptionMode) error {
	var err error
	if mode == SubscriptionModePull {
		s.pull, err = s.js.Consumer(ctx, stream, name)
	} else {
		s.push, err = s.js.PushConsumer(ctx, stream, name)
	}
	return err
}

func (s *subscription) info() *jetstream.ConsumerInfo {
	if s.pull != nil {
		return s.pull.CachedInfo()
	}
	return s.push.CachedInfo()
}

func consumerConfig(subject string, o *SubscriptionOptions) jetstream.ConsumerConfig {
	cfg := jetstream.ConsumerConfig{
		Durable: o.DurableName, FilterSubject: subject, AckPolicy: jetstream.AckExplicitPolicy, AckWait: o.AckWait,
		MaxRequestBatch: o.PullOptions.MaxRequestBatch, MaxRequestMaxBytes: o.PullOptions.MaxRequestBytes,
		DeliverSubject: o.PushOptions.DeliverySubject, DeliverGroup: o.PushOptions.DeliveryGroup,
		IdleHeartbeat: o.PushOptions.IdleHeartbeat, RateLimit: o.PushOptions.RateLimit, HeadersOnly: o.PushOptions.HeadersOnly,
	}
	if cfg.Durable == "" && o.Bind == nil {
		cfg.Durable = cfg.DeliverGroup
	}
	switch o.StartAt {
	case StartPositionNewOnly:
		cfg.DeliverPolicy = jetstream.DeliverNewPolicy
	case StartPositionFirst:
		cfg.DeliverPolicy = jetstream.DeliverAllPolicy
	case StartPositionLastReceived:
		cfg.DeliverPolicy = jetstream.DeliverLastPolicy
	case StartPositionSequenceStart:
		cfg.DeliverPolicy = jetstream.DeliverByStartSequencePolicy
		cfg.OptStartSeq = o.StartSequence
	case StartPositionTimeStart:
		cfg.DeliverPolicy = jetstream.DeliverByStartTimePolicy
		ts := o.StartTime
		cfg.OptStartTime = &ts
	}
	return cfg
}

// The modern client looks up consumers by name alone. Check the requested
// subject and explicit settings before attaching to a shared consumer.
func checkConsumer(info *jetstream.ConsumerInfo, o *SubscriptionOptions, subject string) error {
	got := info.Config
	want := consumerConfig(subject, o)
	// An unfiltered consumer would also receive subjects added to the stream later.
	single := got.FilterSubject == subject && len(got.FilterSubjects) == 0
	list := got.FilterSubject == "" && len(got.FilterSubjects) == 1 && got.FilterSubjects[0] == subject
	if !single && !list {
		return fmt.Errorf("natsjspubsub: consumer %q does not filter exclusively on %q", info.Name, subject)
	}
	if got.AckPolicy != jetstream.AckExplicitPolicy {
		return errors.New("natsjspubsub: consumer requires explicit acknowledgments")
	}
	if o.StartAt != StartPositionNewOnly && (want.DeliverPolicy != got.DeliverPolicy || want.OptStartSeq != got.OptStartSeq || want.OptStartTime != nil && (got.OptStartTime == nil || !want.OptStartTime.Equal(*got.OptStartTime))) {
		return fmt.Errorf("natsjspubsub: delivery policy conflicts with consumer %q", info.Name)
	}
	if want.AckWait != 0 && want.AckWait != got.AckWait ||
		want.DeliverGroup != got.DeliverGroup ||
		want.DeliverSubject != "" && want.DeliverSubject != got.DeliverSubject ||
		want.RateLimit != 0 && want.RateLimit != got.RateLimit ||
		want.IdleHeartbeat != 0 && want.IdleHeartbeat != got.IdleHeartbeat ||
		want.HeadersOnly && !got.HeadersOnly ||
		want.MaxRequestBatch > 0 && got.MaxRequestBatch > 0 && want.MaxRequestBatch > got.MaxRequestBatch ||
		want.MaxRequestMaxBytes > 0 && got.MaxRequestMaxBytes > 0 && want.MaxRequestMaxBytes > got.MaxRequestMaxBytes {
		return fmt.Errorf("natsjspubsub: options conflict with consumer %q", info.Name)
	}
	if info.PushBound && got.DeliverGroup == "" {
		return jetstream.ErrConsumerAlreadyConsuming
	}
	return nil
}
