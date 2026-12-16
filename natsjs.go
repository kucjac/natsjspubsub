// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/gcerrors"
	"gocloud.dev/pubsub"
	"gocloud.dev/pubsub/batcher"
	"gocloud.dev/pubsub/driver"
)

const (
	noMessagesPollDuration = 250 * time.Millisecond
	// Passing a context to nats.go replaces its default five-second request
	// timeout. Go Cloud's background acknowledgment context has no deadline.
	ackConfirmationTimeout = 5 * time.Second
)

func init() {
	o := new(defaultURLOpener)
	pubsub.DefaultURLMux().RegisterTopic(Scheme, o)
	pubsub.DefaultURLMux().RegisterSubscription(Scheme, o)
}

// The default mux shares one lazily initialized connection across topics
// and subscriptions. Callers that need a separate lifecycle use URLOpener.
type defaultURLOpener struct {
	mu     sync.Mutex
	conn   *nats.Conn
	opener *URLOpener
}

func (o *defaultURLOpener) defaultOpener(ctx context.Context) (*URLOpener, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Serialize initialization and cache only a fully validated connection.
	// A failed attempt leaves the next caller free to retry.
	o.mu.Lock()
	defer o.mu.Unlock()
	// A caller may have timed out waiting for a previous attempt.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if o.opener != nil {
		return o.opener, nil
	}

	serverURL := os.Getenv("NATS_SERVER_URL")
	if serverURL == "" {
		return nil, errors.New("NATS_SERVER_URL environment variable not set")
	}
	conn, err := nats.Connect(serverURL)
	if err != nil {
		return nil, fmt.Errorf("failed to dial NATS_SERVER_URL: %w", err)
	}
	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("failed to establish JetStream connection: %w", err)
	}
	// Keep the default JetStream request bound even with a longer caller deadline.
	checkCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := js.AccountInfo(checkCtx); err != nil {
		conn.Close()
		switch {
		case errors.Is(err, jetstream.ErrJetStreamNotEnabled):
			return nil, errors.New("natsjspubsub: jet stream not enabled on server")
		case errors.Is(err, jetstream.ErrJetStreamNotEnabledForAccount):
			return nil, errors.New("natsjspubsub: jet stream not enabled for account")
		default:
			return nil, fmt.Errorf("natsjspubsub: checking JetStream account: %w", err)
		}
	}
	o.conn = conn
	o.opener = &URLOpener{JetStream: js}
	return o.opener, nil
}

// OpenTopicURL implements pubsub.TopicURLOpener.OpenTopicURL for the natsjs scheme.
func (o *defaultURLOpener) OpenTopicURL(ctx context.Context, u *url.URL) (*pubsub.Topic, error) {
	opener, err := o.defaultOpener(ctx)
	if err != nil {
		return nil, fmt.Errorf("open topic %v: failed to open default connection: %w", u, err)
	}
	return opener.OpenTopicURL(ctx, u)
}

// OpenSubscriptionURL implements pubsub.SubscriptionURLOpener.OpenSubscriptionURL for the natsjs scheme.
func (o *defaultURLOpener) OpenSubscriptionURL(ctx context.Context, u *url.URL) (*pubsub.Subscription, error) {
	opener, err := o.defaultOpener(ctx)
	if err != nil {
		return nil, fmt.Errorf("open subscription %v: failed to open default connection: %w", u, err)
	}
	return opener.OpenSubscriptionURL(ctx, u)
}

// Scheme is the URL scheme registered with [pubsub.DefaultURLMux].
const Scheme = "natsjs"

// URLOpener opens topics and subscriptions on a caller-owned JetStream
// connection. The URL host and path form the subject, as in
// "natsjs://orders.created". Both URL types accept metadataencoding=auto,
// native or legacy. The default is auto. Topic URLs also accept
// maxpublishconcurrency. Zero resets the opener's limit to 10.
//
// Subscription parameters override the corresponding defaults. Use mode=pull
// (the default) or mode=push. Both modes accept durablename, ackwait (a Go
// duration), startat, bindstream and bind. To bind an existing consumer,
// repeat bind in stream-then-consumer order, as in "?bind=ORDERS&bind=audit".
//
// startat accepts newonly, first, lastreceived, sequence (with a positive
// startsequence) or time (with an RFC 3339 starttime). An explicit startat
// keeps compatible defaults and discards incompatible inherited start values.
// Explicit startsequence and starttime must match the effective startat.
//
// Pull subscriptions accept maxrequestbatch and maxrequestbytes.
// Push subscriptions accept
// deliverysubject, deliverygroup, idleheartbeat, ratelimit and headersonly.
type URLOpener struct {
	// JetStream is the connection context used for all opens.
	JetStream jetstream.JetStream
	// TopicOptions supplies defaults for [OpenTopic].
	TopicOptions TopicOptions
	// SubscriptionOptions supplies defaults for both subscription modes.
	SubscriptionOptions SubscriptionOptions
}

// OpenTopicURL opens a topic for the subject in u.
func (o *URLOpener) OpenTopicURL(ctx context.Context, u *url.URL) (*pubsub.Topic, error) {
	opts := o.TopicOptions
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, fmt.Errorf("open topic: invalid query: %w", err)
	}
	seen := make(map[string]bool, len(query))
	for param, values := range query {
		key := strings.ToLower(param)
		if seen[key] || len(values) != 1 {
			return nil, fmt.Errorf("open topic: duplicate parameter %q", param)
		}
		seen[key] = true
		switch key {
		case "metadataencoding":
			opts.MetadataEncoding, err = parseMetadataEncoding(values[0])
		case "maxpublishconcurrency":
			opts.MaxPublishConcurrency, err = strconv.Atoi(values[0])
		default:
			return nil, fmt.Errorf("open topic: unknown parameter %q", param)
		}
		if err != nil {
			return nil, fmt.Errorf("open topic: invalid %s: %w", param, err)
		}
	}
	return OpenTopic(o.JetStream, path.Join(u.Host, u.Path), &opts)
}

// OpenSubscriptionURL opens a subscription without modifying the opener defaults.
func (o *URLOpener) OpenSubscriptionURL(ctx context.Context, u *url.URL) (*pubsub.Subscription, error) {
	opts := o.SubscriptionOptions
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, fmt.Errorf("open subscription: invalid query: %w", err)
	}
	seen := make(map[string]bool, len(query))
	for param, values := range query {
		key := strings.ToLower(param)
		if seen[key] {
			return nil, fmt.Errorf("open subscription: duplicate parameter %s", param)
		}
		seen[key] = true
		// Only bind takes two values. ParseQuery always supplies at least one.
		if key != "bind" && len(values) != 1 {
			return nil, fmt.Errorf("open subscription %v: invalid %s", u, param)
		}
		switch key {
		case "metadataencoding":
			opts.MetadataEncoding, err = parseMetadataEncoding(values[0])
			if err != nil {
				return nil, err
			}
		case "ackwait":
			d, err := time.ParseDuration(values[0])
			if err != nil {
				return nil, fmt.Errorf("open subscription %v: invalid ackwait %q: %v", u, values[0], err)
			}
			opts.AckWait = d
		case "durablename":
			opts.DurableName = values[0]
		case "mode":
			if err := opts.Mode.FromString(values[0]); err != nil {
				return nil, fmt.Errorf("open subscription %v: invalid mode %q: %v", u, values[0], err)
			}
		case "startat":
			switch strings.ToLower(values[0]) {
			case "newonly":
				opts.StartAt = StartPositionNewOnly
			case "lastreceived":
				opts.StartAt = StartPositionLastReceived
			case "first":
				opts.StartAt = StartPositionFirst
			case "time":
				opts.StartAt = StartPositionTimeStart
			case "sequence":
				opts.StartAt = StartPositionSequenceStart
			default:
				return nil, fmt.Errorf("open subscription %v: invalid startat %q", u, values[0])
			}
		case "startsequence":
			seq, err := strconv.ParseUint(values[0], 10, 64)
			if err != nil {
				return nil, fmt.Errorf("open subscription %v: invalid startsequence %q: %v", u, values[0], err)
			}
			opts.StartSequence = seq
		case "starttime":
			ts, err := time.Parse(time.RFC3339, values[0])
			if err != nil {
				return nil, fmt.Errorf("open subscription %v: invalid starttime %q: %v", u, values[0], err)
			}
			opts.StartTime = ts
		case "deliverysubject":
			opts.PushOptions.DeliverySubject = values[0]
		case "deliverygroup":
			opts.PushOptions.DeliveryGroup = values[0]
		case "idleheartbeat":
			d, err := time.ParseDuration(values[0])
			if err != nil {
				return nil, fmt.Errorf("open subscription %v: invalid idleheartbeat %q: %v", u, values[0], err)
			}
			opts.PushOptions.IdleHeartbeat = d
		case "ratelimit":
			rate, err := strconv.ParseUint(values[0], 10, 64)
			if err != nil {
				return nil, fmt.Errorf("open subscription %v: invalid ratelimit %q: %v", u, values[0], err)
			}
			opts.PushOptions.RateLimit = rate
		case "headersonly":
			b, err := strconv.ParseBool(values[0])
			if err != nil {
				return nil, fmt.Errorf("open subscription %v: invalid headersonly %q: %v", u, values[0], err)
			}
			opts.PushOptions.HeadersOnly = b
		case "maxrequestbatch", "maxrequestbytes":
			limit, err := strconv.Atoi(values[0])
			if err != nil {
				return nil, fmt.Errorf("open subscription %v: invalid %s: %w", u, param, err)
			}
			if key == "maxrequestbatch" {
				opts.PullOptions.MaxRequestBatch = limit
			} else {
				opts.PullOptions.MaxRequestBytes = limit
			}
		case "bindstream":
			opts.BindStream = &BindStreamOption{Stream: values[0]}
		case "bind":
			if len(values) != 2 {
				return nil, fmt.Errorf("open subscription %v: invalid bind", u)
			}
			opts.Bind = &BindOption{
				Stream:   values[0],
				Consumer: values[1],
			}
		default:
			return nil, fmt.Errorf("open subscription %v: invalid query parameter %s", u, param)
		}
	}

	// Resolve overrides after parsing so query order cannot mask a conflict.
	// Only the URL distinguishes an omitted parameter from an explicit zero.
	if seen["startsequence"] && opts.StartAt != StartPositionSequenceStart {
		return nil, errors.New("open subscription: startsequence requires startat=sequence")
	}
	if seen["starttime"] && opts.StartAt != StartPositionTimeStart {
		return nil, errors.New("open subscription: starttime requires startat=time")
	}
	if seen["startat"] {
		if opts.StartAt != StartPositionSequenceStart {
			opts.StartSequence = 0
		}
		if opts.StartAt != StartPositionTimeStart {
			opts.StartTime = time.Time{}
		}
	}

	subject := path.Join(u.Host, u.Path)
	return newSubscription(ctx, o.JetStream, subject, &opts)
}

type topic struct {
	encoding MetadataEncoding
	isClosed atomic.Bool
	js       jetstream.JetStream
	subj     string
}

// OpenTopic publishes to subject using js. It does not create a stream.
// JetStream checks for a matching stream when the topic sends a message.
// A nil opts selects automatic metadata encoding and up to 10 concurrent publishes.
func OpenTopic(js jetstream.JetStream, subject string, opts *TopicOptions) (*pubsub.Topic, error) {
	dt, err := openTopic(js, subject)
	if err != nil {
		return nil, err
	}
	var cfg TopicOptions
	if opts != nil {
		cfg = *opts
	}
	if err := cfg.MetadataEncoding.validate(); err != nil {
		return nil, err
	}
	if cfg.MaxPublishConcurrency < 0 {
		return nil, errors.New("natsjspubsub: MaxPublishConcurrency cannot be negative")
	}
	if cfg.MaxPublishConcurrency == 0 {
		cfg.MaxPublishConcurrency = 10
	}
	dt.encoding = cfg.MetadataEncoding
	// Go Cloud reports one result for the entire batch. Keep each publish
	// independent, even when many handlers run concurrently.
	return pubsub.NewTopic(dt, &batcher.Options{MaxHandlers: cfg.MaxPublishConcurrency, MaxBatchSize: 1}), nil
}

// openTopic returns the driver for OpenTopic. This function exists so the test
// harness can get the driver interface implementation if it needs to.
func openTopic(nc jetstream.JetStream, subject string) (*topic, error) {
	if nc == nil {
		return nil, errors.New("natsjspubsub: jetstream.JetStream is required")
	}
	return &topic{js: nc, subj: subject}, nil
}

var errNotInitialized = errors.New("natsjspubsub: topic not initialized")

// SendBatch implements driver.Topic.SendBatch.
func (t *topic) SendBatch(ctx context.Context, msgs []*driver.Message) error {
	if t == nil || t.js == nil {
		return errNotInitialized
	}

	if t.isClosed.Load() {
		return errors.New("natsjspubsub: topic is closed")
	}

	for _, m := range msgs {
		if err := ctx.Err(); err != nil {
			return err
		}

		header, err := encodeMetadata(m.Metadata, t.encoding)
		if err != nil {
			return err
		}
		nm := &nats.Msg{Subject: t.subj, Data: m.Body, Header: header}
		if m.BeforeSend != nil {
			if err := m.BeforeSend(func(target any) bool { return assignNative(target, nm) }); err != nil {
				return err
			}
		}

		ack, err := t.js.PublishMsg(ctx, nm)
		if err != nil {
			if errors.Is(err, nats.ErrNoResponders) {
				return fmt.Errorf("natsjspubsub: jet stream not enabled on server or account: %w", err)
			}
			return err
		}

		if m.AfterSend != nil {
			if err := m.AfterSend(func(target any) bool { return assignNative(target, ack) }); err != nil {
				return err
			}
		}
	}
	return nil
}

// IsRetryable implements driver.Topic.IsRetryable.
func (*topic) IsRetryable(error) bool { return false }

// assignNative accepts only a writable pointer to the exact native type.
// A typed nil pointer passes the type assertion but cannot receive a value.
func assignNative[T any](target any, value T) bool {
	dst, ok := target.(*T)
	if !ok || dst == nil {
		return false
	}
	*dst = value
	return true
}

// As implements driver.Topic.As.
func (t *topic) As(target any) bool {
	return assignNative(target, t.js)
}

// ErrorAs implements driver.Topic.ErrorAs.
func (*topic) ErrorAs(err error, target any) bool {
	return asAPIError(err, target)
}

// ErrorCode implements driver.Topic.ErrorCode.
func (*topic) ErrorCode(err error) gcerrors.ErrorCode {
	switch {
	case errors.Is(err, nats.ErrInvalidMsg), errors.Is(err, nats.ErrBadHeaderMsg):
		return gcerrors.InvalidArgument
	case errors.Is(err, jetstream.ErrNoStreamResponse):
		return gcerrors.NotFound
	case errors.Is(err, nats.ErrMaxPayload), errors.Is(err, nats.ErrReconnectBufExceeded):
		return gcerrors.ResourceExhausted
	default:
		return commonErrorCode(err)
	}
}

// Close implements driver.Topic.Close.
func (t *topic) Close() error {
	if t == nil || t.js == nil {
		return nil
	}

	t.isClosed.Store(true)
	return nil
}

var recvBatcherOpts = &batcher.Options{
	MaxHandlers:  1,
	MaxBatchSize: 1,
}

var ackJSBatcherOpts = &batcher.Options{
	MaxHandlers:  1,
	MaxBatchSize: 1,
}

// OpenPullSubscription opens a pull consumer for subject. The durableName
// argument overrides opts.DurableName. Pass an empty name for an ephemeral
// consumer or use [SubscriptionOptions.Bind] to attach to an existing one.
// A nil opts selects the defaults. Shutdown leaves durable consumers intact.
func OpenPullSubscription(nc jetstream.JetStream, subject, durableName string, opts *SubscriptionOptions) (*pubsub.Subscription, error) {
	var cfg SubscriptionOptions
	if opts != nil {
		cfg = *opts
	}
	cfg.Mode = SubscriptionModePull
	cfg.DurableName = durableName
	return newSubscription(context.Background(), nc, subject, &cfg)
}

// OpenPushSubscription opens a push consumer for subject. A nil opts
// creates an ephemeral consumer. Set [PushSubscriptionOptions.DeliveryGroup]
// to distribute messages among workers. Shutdown preserves durable consumers.
func OpenPushSubscription(nc jetstream.JetStream, subject string, opts *SubscriptionOptions) (*pubsub.Subscription, error) {
	var cfg SubscriptionOptions
	if opts != nil {
		cfg = *opts
	}
	cfg.Mode = SubscriptionModePush
	return newSubscription(context.Background(), nc, subject, &cfg)
}

func newSubscription(ctx context.Context, js jetstream.JetStream, subject string, opts *SubscriptionOptions) (*pubsub.Subscription, error) {
	ds, err := openSubscriptionContext(ctx, js, subject, opts)
	if err != nil {
		return nil, err
	}
	return pubsub.NewSubscription(ds, recvBatcherOpts, ackJSBatcherOpts), nil
}

// ErrorAs implements driver.Subscription.ErrorAs.
func (*subscription) ErrorAs(err error, target any) bool {
	return asAPIError(err, target)
}

// Go Cloud accepts arbitrary pointer targets. Only pass the supported
// JetStream error type to errors.As, which panics on non-error targets.
func asAPIError(err error, target any) bool {
	api, ok := target.(**jetstream.APIError)
	return ok && api != nil && errors.As(err, api)
}

// ErrorCode implements driver.Subscription.ErrorCode.
func (*subscription) ErrorCode(err error) gcerrors.ErrorCode {
	switch {
	case errors.Is(err, jetstream.ErrStreamNotFound), errors.Is(err, nats.ErrBadSubscription),
		errors.Is(err, jetstream.ErrConsumerNotFound), errors.Is(err, jetstream.ErrConsumerDeleted):
		return gcerrors.NotFound
	case errors.Is(err, nats.ErrTypeSubscription), errors.Is(err, nats.ErrHeadersNotSupported), errors.Is(err, nats.ErrBadHeaderMsg):
		return gcerrors.FailedPrecondition
	case errors.Is(err, nats.ErrMaxMessages), errors.Is(err, nats.ErrSlowConsumer), errors.Is(err, jetstream.ErrMaxBytesExceeded):
		return gcerrors.ResourceExhausted
	default:
		return commonErrorCode(err)
	}
}

func commonErrorCode(err error) gcerrors.ErrorCode {
	switch {
	case err == nil:
		return gcerrors.OK
	case errors.Is(err, context.Canceled):
		return gcerrors.Canceled
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, nats.ErrTimeout):
		return gcerrors.DeadlineExceeded
	case errors.Is(err, errNotInitialized):
		return gcerrors.NotFound
	case errors.Is(err, nats.ErrBadSubject), errors.Is(err, nats.ErrNoResponders):
		return gcerrors.FailedPrecondition
	case errors.Is(err, nats.ErrAuthorization):
		return gcerrors.PermissionDenied
	default:
		return gcerrors.Unknown
	}
}

// Keep the native message as the acknowledgment handle and expose it via As.
func decodeMessage(msg jetstream.Msg, encoding MetadataEncoding) (*driver.Message, error) {
	if msg == nil {
		return nil, nats.ErrInvalidMsg
	}

	dm := driver.Message{
		AckID:  &receipt{msg: msg},
		AsFunc: func(target any) bool { return assignNative(target, msg) },
		Body:   msg.Data(),
	}
	meta, err := msg.Metadata()
	if err != nil {
		return nil, err
	}
	dm.LoggableID = fmt.Sprintf("%d:%d", meta.Sequence.Stream, meta.Sequence.Consumer)

	dm.Metadata = decodeMetadata(msg.Headers(), encoding)
	return &dm, nil
}
