// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// SubscriptionMode selects how a JetStream subscription receives messages.
type SubscriptionMode int

const (
	// SubscriptionModePull requests messages from the server. It is the zero value.
	SubscriptionModePull SubscriptionMode = iota
	// SubscriptionModePush receives messages pushed by the server.
	SubscriptionModePush
)

// String returns "pull", "push", or "unknown" for an unrecognized mode.
func (m SubscriptionMode) String() string {
	switch m {
	case SubscriptionModePull:
		return "pull"
	case SubscriptionModePush:
		return "push"
	}
	return "unknown"
}

// FromString sets m from "pull" or "push", ignoring case.
// An unrecognized value returns an error and leaves m unchanged.
func (m *SubscriptionMode) FromString(s string) error {
	switch strings.ToLower(s) {
	case "pull":
		*m = SubscriptionModePull
	case "push":
		*m = SubscriptionModePush
	default:
		return fmt.Errorf("unknown subscription mode %q", s)
	}
	return nil
}

// MetadataEncoding selects how Go Cloud metadata maps to NATS headers.
// Publishers and subscribers choose their encodings independently.
type MetadataEncoding string

const (
	// MetadataEncodingAuto marks query-escaped metadata on send and decodes
	// only marked messages on receipt. Unmarked headers are read literally.
	MetadataEncodingAuto MetadataEncoding = ""
	// MetadataEncodingNative sends and receives literal NATS headers.
	MetadataEncodingNative MetadataEncoding = "native"
	// MetadataEncodingLegacy writes unmarked query-escaped metadata and
	// decodes even unmarked headers, for compatibility with v0.1.0.
	MetadataEncodingLegacy MetadataEncoding = "legacy"
)

// TopicOptions configures a JetStream topic. A nil pointer selects defaults.
type TopicOptions struct {
	// MaxPublishConcurrency limits concurrent sends per topic. Zero uses
	// the default of 10. Negative values are invalid.
	MaxPublishConcurrency int
	// MetadataEncoding defaults to [MetadataEncodingAuto].
	MetadataEncoding MetadataEncoding
}

type (
	// SubscriptionOptions configures a JetStream subscription.
	// The zero value selects an ephemeral pull consumer receiving new messages.
	// Existing bound consumers retain their delivery policy and cursor.
	// Set only the options for the selected Mode. The other options must be zero.
	SubscriptionOptions struct {
		// MetadataEncoding defaults to [MetadataEncodingAuto].
		MetadataEncoding MetadataEncoding
		// DurableName names a durable consumer. When creating a consumer, an empty
		// name creates an ephemeral consumer unless a push DeliveryGroup supplies
		// the default durable name.
		// OpenPullSubscription uses its durableName argument instead of this field.
		// When Bind is set, a nonempty name must match Bind.Consumer.
		// An existing consumer must have exactly one filter matching the requested subject.
		DurableName string
		// AckWait is the server acknowledgment timeout before redelivery.
		// Zero leaves the NATS default unchanged. Negative durations are invalid.
		AckWait time.Duration
		// StartAt selects the initial delivery position. The zero value delivers
		// new messages for a new consumer and resumes an existing durable consumer.
		StartAt StartPosition
		// StartSequence is the first stream sequence to deliver when StartAt is
		// StartPositionSequenceStart. It must be positive in that mode and zero otherwise.
		StartSequence uint64
		// StartTime is the earliest message timestamp to deliver when StartAt is
		// StartPositionTimeStart. It must be nonzero in that mode and zero otherwise.
		StartTime time.Time
		// Mode selects pull (the zero value) or push delivery for URL opening.
		// OpenPullSubscription and OpenPushSubscription select their own mode.
		Mode SubscriptionMode
		// BindStream selects the stream for consumer creation or lookup. Nil or
		// an empty Stream allows lookup by subject. It cannot be combined with Bind.
		// A nonempty stream skips subject lookup.
		BindStream *BindStreamOption
		// Bind attaches to an existing consumer without creating one. Nil allows
		// consumer creation. It cannot be combined with BindStream.
		Bind *BindOption
		// PullOptions configures pull delivery and must be zero in push mode.
		PullOptions PullSubscriptionOptions
		// PushOptions configures push delivery and must be zero in pull mode.
		PushOptions PushSubscriptionOptions
	}
	// BindStreamOption selects a stream without requiring an existing consumer.
	BindStreamOption struct {
		// Stream names the stream. An empty name requests lookup by subscription subject.
		Stream string
	}
	// BindOption identifies an existing stream and consumer. Both fields are required.
	// The consumer's only filter must equal the subscription subject.
	BindOption struct {
		// Stream names the existing stream.
		Stream string
		// Consumer names the existing consumer.
		Consumer string
	}
)

// Validate checks option values and combinations. A nil receiver is valid.
// NATS checks stream and consumer name syntax, server constraints and
// compatibility with an existing consumer when the subscription opens.
func (s *SubscriptionOptions) Validate() error {
	if s == nil {
		return nil
	}
	if err := s.MetadataEncoding.validate(); err != nil {
		return err
	}
	if s.AckWait < 0 {
		return errors.New("natsjspubsub: AckWait cannot be negative")
	}
	switch s.StartAt {
	case StartPositionNewOnly, StartPositionFirst, StartPositionLastReceived:
	case StartPositionSequenceStart:
		if s.StartSequence == 0 {
			return errors.New("natsjspubsub: sequence start requires a positive StartSequence")
		}
	case StartPositionTimeStart:
		if s.StartTime.IsZero() {
			return errors.New("natsjspubsub: time start requires StartTime")
		}
	default:
		return errors.New("natsjspubsub: invalid start position")
	}
	if s.StartSequence != 0 && s.StartAt != StartPositionSequenceStart {
		return errors.New("natsjspubsub: subscription option StartSequence should be paired with the StartAt = StartPositionSequenceStart")
	}
	if !s.StartTime.IsZero() && s.StartAt != StartPositionTimeStart {
		return errors.New("natsjspubsub: subscription option StartTime should be paired with the StartAt = StartPositionTimeStart")
	}

	if s.Bind != nil {
		if s.BindStream != nil {
			return errors.New("natsjspubsub: subscription options BindStream and Bind cannot be used together")
		}
		if s.Bind.Stream == "" {
			return jetstream.ErrStreamNameRequired
		}
		if s.Bind.Consumer == "" {
			return jetstream.ErrInvalidConsumerName
		}
		if s.DurableName != "" && s.Bind.Consumer != s.DurableName {
			return errors.New("natsjspubsub: subscription option Bind Consumer should be the same as DurableName if it is provided")
		}
	}

	switch s.Mode {
	case SubscriptionModePull:
		if s.PushOptions != (PushSubscriptionOptions{}) {
			return errors.New("natsjspubsub: subscription option PushOptions is not allowed for pull subscription")
		}
		if err := s.PullOptions.validate(); err != nil {
			return err
		}
	case SubscriptionModePush:
		if s.PullOptions != (PullSubscriptionOptions{}) {
			return errors.New("natsjspubsub: subscription option PullOptions is not allowed for push subscription")
		}
		if err := s.PushOptions.validate(); err != nil {
			return err
		}
	default:
		return errors.New("natsjspubsub: subscription option Mode should be either SubscriptionModePull or SubscriptionModePush")
	}
	return nil
}

// PullSubscriptionOptions configures pull consumer limits and fetch requests.
type PullSubscriptionOptions struct {
	// MaxRequestBatch limits messages per fetch and sets the consumer's maximum
	// request batch. Zero fetches one message at a time without setting a consumer
	// limit. A positive value must be compatible with an existing consumer.
	// Negative values are invalid.
	MaxRequestBatch int
	// MaxRequestBytes limits bytes per fetch and sets the consumer maximum request
	// bytes. Zero inherits an existing consumer's byte limit, if any.
	// Byte-limited pulls request one message at a time. Negative values are invalid.
	MaxRequestBytes int
}

// validate checks that pull limits are nonnegative.
func (s *PullSubscriptionOptions) validate() error {
	if s.MaxRequestBatch < 0 {
		return errors.New("natsjspubsub: subscription option MaxRequestBatch cannot be negative")
	}
	if s.MaxRequestBytes < 0 {
		return errors.New("natsjspubsub: subscription option MaxRequestBytes cannot be negative")
	}
	return nil
}

// PushSubscriptionOptions configures a consumer that pushes messages to subscribers.
type PushSubscriptionOptions struct {
	// DeliverySubject is the subject to which the server sends messages.
	// An empty value lets the NATS client choose an inbox for a new consumer.
	DeliverySubject string
	// DeliveryGroup distributes messages among subscribers in the same queue group.
	// If DurableName is empty, the driver uses this group as the durable name.
	// An empty value creates an ordinary push subscription.
	DeliveryGroup string
	// IdleHeartbeat requests server heartbeats when no messages are available.
	// Zero leaves heartbeats unconfigured. Negative durations are invalid.
	// The server validates positive intervals and their compatibility with queue delivery.
	IdleHeartbeat time.Duration
	// RateLimit throttles delivery in bits per second. Zero leaves the limit unset.
	RateLimit uint64
	// HeadersOnly requests message headers without bodies. False delivers full messages.
	HeadersOnly bool
}

func (o *PushSubscriptionOptions) validate() error {
	if o.IdleHeartbeat < 0 {
		return errors.New("natsjspubsub: subscription option IdleHeartbeat cannot be negative")
	}
	return nil
}

// StartWithLastReceived selects the last available message, followed by new messages,
// and clears StartSequence and StartTime.
func (s *SubscriptionOptions) StartWithLastReceived() {
	s.StartAt = StartPositionLastReceived
	s.StartSequence = 0
	s.StartTime = time.Time{}
}

// DeliverAllAvailable selects all available messages, followed by new messages,
// and clears StartSequence and StartTime.
func (s *SubscriptionOptions) DeliverAllAvailable() {
	s.StartAt = StartPositionFirst
	s.StartSequence = 0
	s.StartTime = time.Time{}
}

// StartAtTime selects messages at or after ts and clears StartSequence.
// A zero ts fails validation.
func (s *SubscriptionOptions) StartAtTime(ts time.Time) {
	s.StartAt = StartPositionTimeStart
	s.StartSequence = 0
	s.StartTime = ts
}

// StartAtSequence selects messages starting at sequence and clears StartTime.
// A zero sequence fails validation.
func (s *SubscriptionOptions) StartAtSequence(sequence uint64) {
	s.StartAt = StartPositionSequenceStart
	s.StartTime = time.Time{}
	s.StartSequence = sequence
}

// StartPosition selects the initial delivery policy for a consumer.
type StartPosition int

const (
	// StartPositionNewOnly delivers new messages for a new consumer (the zero value).
	// Existing durable or explicitly bound consumers resume their stored cursor.
	StartPositionNewOnly StartPosition = 0
	// StartPositionLastReceived delivers the last available message, then new messages.
	StartPositionLastReceived StartPosition = 1
	// StartPositionTimeStart delivers messages at or after SubscriptionOptions.StartTime.
	StartPositionTimeStart StartPosition = 2
	// StartPositionSequenceStart starts at SubscriptionOptions.StartSequence.
	StartPositionSequenceStart StartPosition = 3
	// StartPositionFirst delivers all available messages, then new messages.
	StartPositionFirst StartPosition = 4
)
