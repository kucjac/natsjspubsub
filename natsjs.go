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
	init   sync.Once
	conn   *nats.Conn
	opener *URLOpener
	err    error
}

func (o *defaultURLOpener) defaultOpener() (*URLOpener, error) {
	o.init.Do(func() {
		serverURL := os.Getenv("NATS_SERVER_URL")
		if serverURL == "" {
			o.err = errors.New("NATS_SERVER_URL environment variable not set")
			return
		}
		o.conn, o.err = nats.Connect(serverURL)
		if o.err != nil {
			o.err = fmt.Errorf("failed to dial NATS_SERVER_URL: %w", o.err)
			return
		}
		js, err := o.conn.JetStream()
		if err != nil {
			o.err = fmt.Errorf("failed to establish JetStream connection: %w", err)
			o.conn.Close()
			return
		}

		// Fail at open time if the account cannot use JetStream.
		_, err = js.AccountInfo()
		if err != nil {
			switch {
			case errors.Is(err, nats.ErrJetStreamNotEnabled):
				o.err = errors.New("natsjspubsub: jet stream not enabled on server")
			case errors.Is(err, nats.ErrJetStreamNotEnabledForAccount):
				o.err = errors.New("natsjspubsub: jet stream not enabled for account")
			default:
				o.err = fmt.Errorf("natsjspubsub: checking JetStream account: %w", err)
			}
			o.conn.Close()
			return
		}
		o.opener = &URLOpener{JetStream: js}
	})
	return o.opener, o.err
}

// OpenTopicURL implements pubsub.TopicURLOpener.OpenTopicURL for the natsjs scheme.
func (o *defaultURLOpener) OpenTopicURL(ctx context.Context, u *url.URL) (*pubsub.Topic, error) {
	opener, err := o.defaultOpener()
	if err != nil {
		return nil, fmt.Errorf("open topic %v: failed to open default connection: %w", u, err)
	}
	return opener.OpenTopicURL(ctx, u)
}

// OpenSubscriptionURL implements pubsub.SubscriptionURLOpener.OpenSubscriptionURL for the natsjs scheme.
func (o *defaultURLOpener) OpenSubscriptionURL(ctx context.Context, u *url.URL) (*pubsub.Subscription, error) {
	opener, err := o.defaultOpener()
	if err != nil {
		return nil, fmt.Errorf("open subscription %v: failed to open default connection: %w", u, err)
	}
	return opener.OpenSubscriptionURL(ctx, u)
}

// Scheme is the URL scheme registered with [pubsub.DefaultURLMux].
const Scheme = "natsjs"

// URLOpener opens topics and subscriptions on a caller-owned JetStream
// connection. The URL host and path form the subject, as in
// "natsjs://orders.created". Topic URLs accept no query parameters.
//
// Subscription parameters override the corresponding defaults. Use mode=pull
// (the default) or mode=push. Both modes accept durablename, ackwait (a Go
// duration), startat, bindstream and bind. To bind an existing consumer,
// repeat bind in stream-then-consumer order, as in "?bind=ORDERS&bind=audit".
//
// startat accepts newonly, first, lastreceived, sequence (with a positive
// startsequence) or time (with an RFC 3339 starttime). Pull subscriptions
// accept maxrequestbatch and maxrequestbytes. Push subscriptions accept
// deliverysubject, deliverygroup, idleheartbeat, ratelimit and headersonly.
type URLOpener struct {
	// JetStream is the connection context used for all opens.
	JetStream nats.JetStreamContext
	// TopicOptions supplies defaults for [OpenTopic].
	TopicOptions TopicOptions
	// SubscriptionOptions supplies defaults for both subscription modes.
	SubscriptionOptions SubscriptionOptions
}

// OpenTopicURL opens a topic for the subject in u.
func (o *URLOpener) OpenTopicURL(ctx context.Context, u *url.URL) (*pubsub.Topic, error) {
	if u.RawQuery != "" {
		return nil, errors.New("natsjspubsub: topic URLs do not support query parameters")
	}
	subject := path.Join(u.Host, u.Path)

	return OpenTopic(o.JetStream, subject, &o.TopicOptions)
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

	subject := path.Join(u.Host, u.Path)
	switch opts.Mode {
	case SubscriptionModePull:
		return OpenPullSubscription(o.JetStream, subject, opts.DurableName, &opts)
	case SubscriptionModePush:
		return OpenPushSubscription(o.JetStream, subject, &opts)
	default:
		return nil, fmt.Errorf("open subscription %v: invalid mode %q", u, opts.Mode)
	}
}

type topic struct {
	isClosed atomic.Bool
	js       nats.JetStream
	subj     string
}

// OpenTopic publishes to subject using js. It does not create a stream.
// JetStream checks for a matching stream when the topic sends a message.
// The options argument is reserved and may be nil.
func OpenTopic(js nats.JetStream, subject string, _ *TopicOptions) (*pubsub.Topic, error) {
	dt, err := openTopic(js, subject)
	if err != nil {
		return nil, err
	}
	return pubsub.NewTopic(dt, sendJSBatcherOpts), nil
}

// openTopic returns the driver for OpenTopic. This function exists so the test
// harness can get the driver interface implementation if it needs to.
func openTopic(nc nats.JetStream, subject string) (driver.Topic, error) {
	if nc == nil {
		return nil, errors.New("natsjspubsub: nats.JetStreamContext is required")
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

		nm := encodeMessage(t.subj, m)
		if m.BeforeSend != nil {
			if err := m.BeforeSend(messageAsFunc(nm)); err != nil {
				return err
			}
		}

		ack, err := t.js.PublishMsg(nm, nats.Context(ctx))
		if err != nil {
			if errors.Is(err, nats.ErrNoResponders) {
				return fmt.Errorf("natsjspubsub: jet stream not enabled on server or account: %w", err)
			}
			return err
		}

		if m.AfterSend != nil {
			asFunc := func(i any) bool {
				pubAck, ok := i.(**nats.PubAck)
				if !ok {
					return false
				}
				*pubAck = ack
				return true
			}
			if err = m.AfterSend(asFunc); err != nil {
				return err
			}
		}
	}
	return nil
}

// IsRetryable implements driver.Topic.IsRetryable.
func (*topic) IsRetryable(error) bool { return false }

// As implements driver.Topic.As.
func (t *topic) As(i any) bool {
	c, ok := i.(*nats.JetStream)
	if !ok {
		return false
	}
	*c = t.js
	return true
}

// ErrorAs implements driver.Topic.ErrorAs.
func (*topic) ErrorAs(error, any) bool {
	return false
}

// ErrorCode implements driver.Topic.ErrorCode.
func (*topic) ErrorCode(err error) gcerrors.ErrorCode {
	switch err {
	case nil:
		return gcerrors.OK
	case context.Canceled:
		return gcerrors.Canceled
	case context.DeadlineExceeded, nats.ErrTimeout:
		return gcerrors.DeadlineExceeded
	case nats.ErrInvalidMsg:
		return gcerrors.InvalidArgument
	case errNotInitialized, nats.ErrNoStreamResponse:
		return gcerrors.NotFound
	case nats.ErrBadSubject:
		return gcerrors.FailedPrecondition
	case nats.ErrAuthorization:
		return gcerrors.PermissionDenied
	case nats.ErrMaxPayload, nats.ErrReconnectBufExceeded:
		return gcerrors.ResourceExhausted
	}

	if errors.Is(err, nats.ErrNoResponders) {
		return gcerrors.FailedPrecondition
	}

	return gcerrors.Unknown
}

// Close implements driver.Topic.Close.
func (t *topic) Close() error {
	if t == nil || t.js == nil {
		return nil
	}

	if !t.isClosed.CompareAndSwap(false, true) {
		return errors.New("natsjspubsub: topic already closed")
	}

	return nil
}

type subscription struct {
	mode         SubscriptionMode
	sub          *nats.Subscription
	maxBatchPull int
	maxBytesPull int
	durable      bool
	lookup       atomic.Pointer[consumerLookup]
}

type consumerLookup struct {
	done chan struct{}
	err  error
}

var sendJSBatcherOpts = &batcher.Options{
	MaxHandlers:  10,
	MaxBatchSize: 1,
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
func OpenPullSubscription(nc nats.JetStream, subject, durableName string, opts *SubscriptionOptions) (*pubsub.Subscription, error) {
	var cfg SubscriptionOptions
	if opts != nil {
		cfg = *opts
	}
	cfg.Mode = SubscriptionModePull
	cfg.DurableName = durableName
	ds, err := openSubscription(nc, subject, &cfg)
	if err != nil {
		return nil, err
	}
	bo := *recvBatcherOpts
	bo.MaxBatchSize = max(1, cfg.PullOptions.MaxRequestBatch)
	return pubsub.NewSubscription(ds, &bo, ackJSBatcherOpts), nil
}

// OpenPushSubscription opens a push consumer for subject. A nil opts
// creates an ephemeral consumer. Set [PushSubscriptionOptions.DeliveryGroup]
// to distribute messages among workers. Shutdown preserves durable consumers.
func OpenPushSubscription(nc nats.JetStream, subject string, opts *SubscriptionOptions) (*pubsub.Subscription, error) {
	var cfg SubscriptionOptions
	if opts != nil {
		cfg = *opts
	}
	cfg.Mode = SubscriptionModePush
	ds, err := openSubscription(nc, subject, &cfg)
	if err != nil {
		return nil, err
	}
	return pubsub.NewSubscription(ds, recvBatcherOpts, ackJSBatcherOpts), nil
}

func openSubscription(nc nats.JetStream, subject string, opts *SubscriptionOptions) (driver.Subscription, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}

	if nc == nil {
		return nil, errors.New("natsjspubsub: nats.JetStream is required")
	}
	s := &subscription{
		mode:         opts.Mode,
		maxBatchPull: max(1, opts.PullOptions.MaxRequestBatch),
		maxBytesPull: opts.PullOptions.MaxRequestBytes,
		durable:      opts.DurableName != "" || opts.PushOptions.DeliveryGroup != "",
	}
	var err error
	s.sub, err = subscribe(nc, subject, opts)
	if err != nil {
		if errors.Is(err, nats.ErrNoResponders) {
			return nil, fmt.Errorf("natsjspubsub: jet stream not enabled on server or account: %w", err)
		}
		return nil, err
	}
	return s, nil
}

// A start position applies when creating a consumer. Bind existing durables
// first so that their original delivery policy (including legacy DeliverAll)
// and cursor survive a restart.
func subscribe(js nats.JetStream, subject string, opts *SubscriptionOptions) (*nats.Subscription, error) {
	open := func(cfg *SubscriptionOptions) (*nats.Subscription, error) {
		options := extractSubscriptionOptions(cfg)
		if cfg.Mode == SubscriptionModePull {
			return js.PullSubscribe(subject, cfg.DurableName, options...)
		}
		if group := cfg.PushOptions.DeliveryGroup; group != "" {
			return js.QueueSubscribeSync(subject, group, options...)
		}
		return js.SubscribeSync(subject, options...)
	}
	name := opts.DurableName
	if name == "" {
		name = opts.PushOptions.DeliveryGroup
	}
	if name == "" || opts.Bind != nil || opts.StartAt != StartPositionNewOnly {
		return open(opts)
	}
	var stream string
	if opts.BindStream != nil {
		stream = opts.BindStream.Stream
	}
	if stream == "" {
		manager, ok := js.(nats.JetStreamManager)
		if !ok {
			return open(opts)
		}
		var err error
		stream, err = manager.StreamNameBySubject(subject)
		if err != nil {
			return nil, err
		}
	}
	bound := *opts
	bound.BindStream = nil
	bound.Bind = &BindOption{Stream: stream, Consumer: name}
	sub, err := open(&bound)
	if !errors.Is(err, nats.ErrConsumerNotFound) {
		return sub, err
	}
	return open(opts)
}

// ReceiveBatch implements driver.Subscription.ReceiveBatch.
func (s *subscription) ReceiveBatch(ctx context.Context, maxMessages int) ([]*driver.Message, error) {
	if s == nil || s.sub == nil {
		return nil, nats.ErrBadSubscription
	}

	switch s.mode {
	case SubscriptionModePull:
		return s.receiveBatchPull(ctx, maxMessages)
	case SubscriptionModePush:
		return s.receiveBatchPush(ctx, maxMessages)
	default:
		return nil, fmt.Errorf("unknown subscription mode %q", s.mode)
	}
}

// SendAcks implements driver.Subscription.SendAcks.
func (s *subscription) SendAcks(ctx context.Context, ackIDs []driver.AckID) error {
	return sendAcknowledgments(ctx, ackIDs, (*nats.Msg).AckSync)
}

// CanNack implements driver.Subscription.CanNack.
func (s *subscription) CanNack() bool { return s != nil }

// SendNacks implements driver.Subscription.SendNacks.
func (s *subscription) SendNacks(ctx context.Context, nackIDs []driver.AckID) error {
	return sendAcknowledgments(ctx, nackIDs, (*nats.Msg).Nak)
}

func sendAcknowledgments(ctx context.Context, ids []driver.AckID, send func(*nats.Msg, ...nats.AckOpt) error) error {
	for _, id := range ids {
		msg, ok := id.(*nats.Msg)
		if !ok || msg == nil {
			return fmt.Errorf("invalid acknowledgment ID: %T", id)
		}
		// A disconnect can lose either the request or the confirmation. Bound
		// each request and surface uncertainty instead of assuming it succeeded.
		request, cancel := context.WithTimeout(ctx, ackConfirmationTimeout)
		err := send(msg, nats.Context(request))
		cancel()
		if err != nil && !errors.Is(err, nats.ErrMsgAlreadyAckd) {
			return err
		}
	}
	return nil
}

// IsRetryable implements driver.Subscription.IsRetryable.
func (*subscription) IsRetryable(err error) bool {
	// Go Cloud permanently stops receiving after a non-retryable fetch error.
	// The legacy JetStream API returns an untyped error for the 409
	// "Server Shutdown" status sent to outstanding pulls during failover.
	return errors.Is(err, errPullUnavailable) || errors.Is(err, nats.ErrFetchDisconnected) || errors.Is(err, nats.ErrConsumerLeadershipChanged) ||
		(err != nil && err.Error() == "nats: Server Shutdown")
}

// As implements driver.Subscription.As.
func (s *subscription) As(i any) bool {
	c, ok := i.(**nats.Subscription)
	if !ok {
		return false
	}
	*c = s.sub
	return true
}

// ErrorAs implements driver.Subscription.ErrorAs.
func (*subscription) ErrorAs(error, any) bool { return false }

// ErrorCode implements driver.Subscription.ErrorCode.
func (*subscription) ErrorCode(err error) gcerrors.ErrorCode {
	if errors.Is(err, nats.ErrStreamNotFound) || errors.Is(err, nats.ErrBadSubscription) || errors.Is(err, nats.ErrConsumerNotFound) || errors.Is(err, nats.ErrConsumerDeleted) {
		return gcerrors.NotFound
	}
	switch err {
	case nil:
		return gcerrors.OK
	case context.Canceled:
		return gcerrors.Canceled
	case context.DeadlineExceeded, nats.ErrTimeout:
		return gcerrors.DeadlineExceeded
	case errNotInitialized:
		return gcerrors.NotFound
	case nats.ErrBadSubject, nats.ErrTypeSubscription, nats.ErrHeadersNotSupported, nats.ErrBadHeaderMsg:
		return gcerrors.FailedPrecondition
	case nats.ErrAuthorization:
		return gcerrors.PermissionDenied
	case nats.ErrMaxMessages, nats.ErrSlowConsumer:
		return gcerrors.ResourceExhausted
	}
	if errors.Is(err, nats.ErrNoResponders) {
		return gcerrors.FailedPrecondition
	}

	return gcerrors.Unknown
}

// Close detaches the subscription without closing the shared connection.
func (s *subscription) Close() error {
	if s == nil || s.sub == nil || !s.sub.IsValid() {
		return nil
	}
	if s.durable {
		// Unsubscribe deletes durables created by nats.go. With a zero limit,
		// AutoUnsubscribe detaches immediately without deleting the consumer.
		return s.sub.AutoUnsubscribe(0)
	}
	return s.sub.Unsubscribe()
}

func (s *subscription) receiveBatchPull(ctx context.Context, maxMessages int) ([]*driver.Message, error) {
	poll, cancel := context.WithTimeout(ctx, noMessagesPollDuration)
	defer cancel()
	opts := []nats.PullOpt{nats.Context(poll)}
	if s.maxBytesPull > 0 {
		opts = append(opts, nats.PullMaxBytes(s.maxBytesPull))
	}
	batch, err := s.sub.FetchBatch(min(maxMessages, s.maxBatchPull), opts...)
	if err != nil {
		return nil, s.pullError(ctx, err)
	}
	// Done may be ready while Messages still holds buffered deliveries.
	var ms []*driver.Message
	for msg := range batch.Messages() {
		dm, err := decodeMessage(msg)
		if err != nil {
			return nil, err
		}
		ms = append(ms, dm)
	}
	if len(ms) == 0 {
		return nil, s.pullError(ctx, batch.Error())
	}
	return ms, nil
}

var errPullUnavailable = fmt.Errorf("natsjspubsub: pull temporarily unavailable: %w", nats.ErrNoResponders)

// A fetch can have no responder during a quorum outage or after deletion.
// Retry only the fetch, never an ambiguous acknowledgment. A confirmed
// missing consumer or stream requires the caller to reopen the subscription.
func (s *subscription) pullError(ctx context.Context, err error) error {
	if !errors.Is(err, nats.ErrNoResponders) {
		return pollError(ctx, err)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// Subscription.ConsumerInfo uses the connection's request timeout and
	// has no context parameter. Share one outstanding lookup across polls
	// so neither cancellation nor the receive loop waits for that timeout.
	check := s.lookup.Load()
	if check == nil {
		check = &consumerLookup{done: make(chan struct{})}
		if !s.lookup.CompareAndSwap(nil, check) {
			return errPullUnavailable
		}
		go func() {
			_, check.err = s.sub.ConsumerInfo()
			close(check.done)
		}()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(noMessagesPollDuration):
		return errPullUnavailable
	case <-check.done:
		s.lookup.CompareAndSwap(check, nil)
		if errors.Is(check.err, nats.ErrConsumerNotFound) || errors.Is(check.err, nats.ErrStreamNotFound) {
			return check.err
		}
		return errPullUnavailable
	}
}

// Only the driver's idle poll timeout is an empty receive.
func pollError(ctx context.Context, err error) error {
	if errors.Is(err, nats.ErrTimeout) || errors.Is(err, context.DeadlineExceeded) {
		return ctx.Err()
	}
	return err
}

func (s *subscription) receiveBatchPush(ctx context.Context, _ int) ([]*driver.Message, error) {
	poll, cancel := context.WithTimeout(ctx, noMessagesPollDuration)
	defer cancel()
	msg, err := s.sub.NextMsgWithContext(poll)
	if err != nil {
		return nil, pollError(ctx, err)
	}
	dm, err := decodeMessage(msg)
	if err != nil {
		return nil, err
	}
	return []*driver.Message{dm}, nil
}

func encodeMessage(sub string, m *driver.Message) *nats.Msg {
	var header nats.Header
	if m.Metadata != nil {
		header = nats.Header{}
		for k, v := range m.Metadata {
			header[url.QueryEscape(k)] = []string{url.QueryEscape(v)}
		}
	}
	nm := &nats.Msg{
		Subject: sub,
		Data:    m.Body,
		Header:  header,
	}
	return nm
}

// Keep the native message as the acknowledgment handle and expose it via As.
func decodeMessage(msg *nats.Msg) (*driver.Message, error) {
	if msg == nil {
		return nil, nats.ErrInvalidMsg
	}

	dm := driver.Message{
		AckID:  msg,
		AsFunc: messageAsFunc(msg),
		Body:   msg.Data,
	}
	meta, err := msg.Metadata()
	if err != nil {
		return nil, err
	}
	dm.LoggableID = fmt.Sprintf("%d:%d", meta.Sequence.Stream, meta.Sequence.Consumer)

	if msg.Header != nil {
		dm.Metadata = map[string]string{}
		for k, v := range msg.Header {
			var sv string
			if len(v) > 0 {
				sv = v[0]
			}
			dm.Metadata[decodeHeader(k)] = decodeHeader(sv)
		}
	}
	return &dm, nil
}

// Native NATS publishers may include literal percent signs in their headers.
// A header outside the driver's escaping convention must not stop delivery.
func decodeHeader(value string) string {
	decoded, err := url.QueryUnescape(value)
	if err != nil {
		return value
	}
	return decoded
}

func extractSubscriptionOptions(o *SubscriptionOptions) (options []nats.SubOpt) {
	// ManualAck gives the pubsub.Subscription ack control of messages.
	options = append(options, nats.ManualAck())
	if o.AckWait != 0 {
		options = append(options, nats.AckWait(o.AckWait))
	}
	switch o.StartAt {
	case StartPositionNewOnly:
		// A bound consumer already has its own delivery policy and cursor.
		if o.Bind == nil {
			options = append(options, nats.DeliverNew())
		}
	case StartPositionSequenceStart:
		options = append(options, nats.StartSequence(o.StartSequence))
	case StartPositionFirst:
		options = append(options, nats.DeliverAll())
	case StartPositionLastReceived:
		options = append(options, nats.DeliverLast())
	case StartPositionTimeStart:
		options = append(options, nats.StartTime(o.StartTime))
	}

	if o.BindStream != nil {
		options = append(options, nats.BindStream(o.BindStream.Stream))
	}
	if o.Bind != nil {
		options = append(options, nats.Bind(o.Bind.Stream, o.Bind.Consumer))
	}

	if o.Mode == SubscriptionModePull {
		if o.PullOptions.MaxRequestBytes > 0 {
			options = append(options, nats.MaxRequestMaxBytes(o.PullOptions.MaxRequestBytes))
		}
		if o.PullOptions.MaxRequestBatch != 0 {
			options = append(options, nats.MaxRequestBatch(o.PullOptions.MaxRequestBatch))
		}
	}

	if o.Mode == SubscriptionModePush {
		if o.DurableName != "" {
			options = append(options, nats.Durable(o.DurableName))
		}
		if o.PushOptions.DeliverySubject != "" {
			options = append(options, nats.DeliverSubject(o.PushOptions.DeliverySubject))
		}
		if o.PushOptions.IdleHeartbeat != 0 {
			options = append(options, nats.IdleHeartbeat(o.PushOptions.IdleHeartbeat))
		}
		if o.PushOptions.RateLimit != 0 {
			options = append(options, nats.RateLimit(o.PushOptions.RateLimit))
		}
		if o.PushOptions.HeadersOnly {
			options = append(options, nats.HeadersOnly())
		}
	}
	return options
}

func messageAsFunc(msg *nats.Msg) func(any) bool {
	return func(i any) bool {
		p, ok := i.(**nats.Msg)
		if !ok {
			return false
		}
		*p = msg
		return true
	}
}
