// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub/driver"
)

type subscription struct {
	encoding  MetadataEncoding
	js        jetstream.JetStream
	owned     bool // Only delete ephemerals created by this subscription.
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error

	pull         jetstream.Consumer
	iter         jetstream.MessagesContext
	pollMu       sync.Mutex
	opts         []jetstream.PullMessagesOpt
	maxBytes     int
	fetchTimeout time.Duration
	draining     bool
	nextCheck    time.Time

	push        jetstream.PushConsumer
	run         jetstream.ConsumeContext
	deliveries  chan jetstream.Msg
	pushStopped chan struct{}
	failures    chan error
}

func (s *subscription) start(info *jetstream.ConsumerInfo, o *SubscriptionOptions) error {
	if s.pull != nil {
		limit := max(1, o.PullOptions.MaxRequestBatch)
		s.maxBytes = o.PullOptions.MaxRequestBytes
		if s.maxBytes == 0 {
			s.maxBytes = info.Config.MaxRequestMaxBytes
		}
		// Messages retries a size rejection indefinitely and requires a
		// pull expiry of at least one second. Use bounded modern Fetch
		// requests when a consumer has either constraint.
		expires := info.Config.MaxRequestExpires
		if s.maxBytes > 0 || expires > 0 && expires < time.Second {
			s.fetchTimeout = noMessagesPollDuration
			if expires > 0 {
				s.fetchTimeout = min(expires, s.fetchTimeout)
			}
			return nil
		}
		s.opts = []jetstream.PullMessagesOpt{jetstream.PullMaxMessages(limit)}
		if expires > 0 {
			s.opts = append(s.opts, jetstream.PullExpiry(expires))
		}
		var err error
		s.iter, err = s.pull.Messages(s.opts...)
		return err
	}
	// Backpressure stays with the native subscription until Go Cloud receives.
	s.deliveries = make(chan jetstream.Msg)
	s.pushStopped = make(chan struct{})
	s.failures = make(chan error, 1)
	var err error
	s.run, err = s.push.Consume(func(m jetstream.Msg) {
		select {
		case s.deliveries <- m:
		case <-s.pushStopped:
		}
	}, jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
		select {
		case s.failures <- err:
		default:
		}
	}))
	return err
}

// ReceiveBatch leaves batching and prefetch to JetStream. One delivery is
// immediately available to Go Cloud even if a larger pull is still pending.
func (s *subscription) ReceiveBatch(ctx context.Context, maxMessages int) ([]*driver.Message, error) {
	if s == nil || s.done == nil {
		return nil, nats.ErrBadSubscription
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if maxMessages < 1 {
		return nil, nats.ErrInvalidArg
	}
	select {
	case <-s.done:
		return nil, nats.ErrBadSubscription
	default:
	}
	var msg jetstream.Msg
	var err error
	if s.pull != nil {
		msg, err = s.next(ctx)
	} else {
		select {
		case msg = <-s.deliveries:
		case err = <-s.failures:
		case <-s.done:
			return nil, nats.ErrBadSubscription
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(noMessagesPollDuration):
			return nil, s.checkIdlePush(ctx)
		}
	}
	if err != nil || msg == nil {
		return nil, err
	}
	dm, err := decodeMessage(msg, s.encoding)
	if err != nil {
		return nil, err
	}
	return []*driver.Message{dm}, nil
}

// A push consumer can disappear without a delivery or a status message.
// Probe only idle subscriptions. An unavailable management API alone does
// not mean delivery has stopped, so only a confirmed deletion is terminal.
func (s *subscription) checkIdlePush(ctx context.Context) error {
	if s.js.Conn().IsClosed() {
		return nats.ErrConnectionClosed
	}
	s.pollMu.Lock()
	defer s.pollMu.Unlock()
	if ctx.Err() != nil || time.Now().Before(s.nextCheck) {
		return ctx.Err()
	}
	check, cancel := context.WithTimeout(ctx, noMessagesPollDuration)
	defer cancel()
	_, err := s.push.Info(check)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrStreamNotFound) || errors.Is(err, jetstream.ErrConsumerDeleted) {
		return err
	}
	s.nextCheck = time.Now().Add(2 * time.Second)
	return nil
}

var errPullUnavailable = fmt.Errorf("natsjspubsub: pull temporarily unavailable: %w", nats.ErrNoResponders)

func (s *subscription) next(ctx context.Context) (jetstream.Msg, error) {
	s.pollMu.Lock()
	defer s.pollMu.Unlock()
	select {
	case <-s.done:
		return nil, nats.ErrBadSubscription
	default:
	}
	if s.fetchTimeout > 0 {
		return s.nextLimited(ctx)
	}
	poll, cancel := context.WithTimeout(ctx, noMessagesPollDuration)
	defer cancel()
	msg, err := s.iter.Next(jetstream.NextContext(poll))
	if s.draining && errors.Is(err, jetstream.ErrMsgIteratorClosed) {
		it, openErr := s.pull.Messages(s.opts...)
		if openErr != nil {
			return nil, openErr
		}
		s.iter, s.draining = it, false
		msg, err = s.iter.Next(jetstream.NextContext(poll))
	}
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, nats.ErrNoResponders) {
		return msg, err
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if s.draining || time.Now().Before(s.nextCheck) {
		return nil, nil
	}
	info, err := s.checkPull(ctx)
	if err != nil {
		return nil, err
	}
	if info.NumWaiting == 0 {
		// A leader change can lose a parked pull. A delivery can also arrive
		// during Info. Drain that iterator before replacing it on the next poll.
		s.iter.Drain()
		s.draining = true
	} else {
		// Avoid a management request on every poll of a healthy idle consumer.
		s.nextCheck = time.Now().Add(2 * time.Second)
	}
	return nil, nil
}

// checkPull distinguishes a confirmed deletion from a temporary loss of
// quorum. Its deadline also bounds shutdown when management is unavailable.
func (s *subscription) checkPull(ctx context.Context) (*jetstream.ConsumerInfo, error) {
	check, stop := context.WithTimeout(ctx, noMessagesPollDuration)
	defer stop()
	info, err := s.pull.Info(check)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) && apiErr.Code == 503 ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, nats.ErrTimeout) ||
		errors.Is(err, nats.ErrNoResponders) || errors.Is(err, nats.ErrDisconnected) ||
		errors.Is(err, jetstream.ErrJetStreamNotEnabled) {
		return nil, fmt.Errorf("%w: %w", errPullUnavailable, err)
	}
	return info, err
}

// nextLimited requests one message so the byte limit cannot be exhausted by
// earlier deliveries in the same fetch. nats.go folds a size rejection into
// an empty batch, just like expiry. Confirm that a message remains pending
// across a second empty fetch before reporting an oversized delivery.
func (s *subscription) nextLimited(ctx context.Context) (jetstream.Msg, error) {
	var pending *jetstream.ConsumerInfo
	for {
		poll, cancel := context.WithTimeout(ctx, s.fetchTimeout)
		opts := []jetstream.FetchOpt{jetstream.FetchContext(poll)}
		if s.maxBytes > 0 {
			opts = append(opts, jetstream.FetchMaxBytes(s.maxBytes))
		}
		batch, err := s.pull.Fetch(1, opts...)
		if err == nil {
			m := <-batch.Messages()
			if m != nil {
				cancel()
				return m, nil
			}
			err = batch.Error()
		}
		cancel()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, nil
		}
		if err != nil && !errors.Is(err, nats.ErrNoResponders) {
			return nil, err
		}
		info, checkErr := s.checkPull(ctx)
		if checkErr != nil {
			return nil, checkErr
		}
		if err != nil {
			return nil, errPullUnavailable
		}
		if s.maxBytes == 0 || info.Paused || info.NumPending == 0 || info.Config.MaxAckPending > 0 && info.NumAckPending >= info.Config.MaxAckPending {
			return nil, nil
		}
		if pending != nil {
			if pending.Delivered.Consumer == info.Delivered.Consumer {
				return nil, jetstream.ErrMaxBytesExceeded
			}
			return nil, nil
		}
		pending = info
	}
}

// As exposes the consumer without transferring ownership of the iterator.
func (s *subscription) As(target any) bool {
	if s.pull != nil {
		return assignNative(target, s.pull)
	}
	return s.push != nil && assignNative(target, s.push)
}

func (*subscription) IsRetryable(err error) bool {
	return errors.Is(err, errPullUnavailable) || errors.Is(err, jetstream.ErrConsumerLeadershipChanged) || errors.Is(err, jetstream.ErrServerShutdown) || errors.Is(err, jetstream.ErrNoHeartbeat)
}

// A receipt serializes duplicate Go Cloud acknowledgments for one delivery.
type receipt struct {
	mu        sync.Mutex
	msg       jetstream.Msg
	confirmed bool
}

func (s *subscription) SendAcks(ctx context.Context, ids []driver.AckID) error {
	return s.confirm(ctx, ids, true)
}
func (s *subscription) CanNack() bool { return s != nil }
func (s *subscription) SendNacks(ctx context.Context, ids []driver.AckID) error {
	return s.confirm(ctx, ids, false)
}

func (s *subscription) confirm(ctx context.Context, ids []driver.AckID, ack bool) error {
	for _, id := range ids {
		r, ok := id.(*receipt)
		if !ok || r == nil || r.msg == nil {
			return fmt.Errorf("invalid acknowledgment ID: %T", id)
		}
		if err := s.confirmOne(ctx, r, ack); err != nil {
			return err
		}
	}
	return nil
}

func (s *subscription) confirmOne(ctx context.Context, r *receipt, ack bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.confirmed {
		return nil
	}
	request, cancel := context.WithTimeout(ctx, ackConfirmationTimeout)
	defer cancel()
	var err error
	if ack {
		err = r.msg.DoubleAck(request)
	} else {
		// Msg.Nak is fire-and-forget. Use JetStream's NAK request on the
		// delivery's reply subject so a lost confirmation reaches Shutdown.
		_, err = s.js.Conn().RequestWithContext(request, r.msg.Reply(), []byte("-NAK"))
	}
	if err != nil && !errors.Is(err, jetstream.ErrMsgAlreadyAckd) {
		return err
	}
	r.confirmed = true
	return nil
}

// drainPush receives from the same unbuffered channel as ReceiveBatch.
// Each callback hands off its delivery exactly once. Once Go Cloud takes
// it, this loop cannot NACK it, even when shutdown races with a receive.
func (s *subscription) drainPush(ctx context.Context) error {
	closed := s.run.Closed()
	s.run.Drain()
	for {
		select {
		case <-closed:
			// Closed also fires when the connection discards pending callbacks.
			if s.js.Conn().IsClosed() {
				return nats.ErrConnectionClosed
			}
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case msg := <-s.deliveries:
			if err := s.confirmOne(ctx, &receipt{msg: msg}, false); err != nil {
				return err
			}
		}
	}
}

// Close detaches the local consumer. Return prefetched deliveries that Go
// Cloud has never seen so a durable can resume without waiting for AckWait.
func (s *subscription) Close() error {
	if s == nil || s.done == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		close(s.done)
		ctx, cancel := context.WithTimeout(context.Background(), ackConfirmationTimeout)
		defer cancel()
		if s.run != nil {
			// Release blocked callbacks even if the drain times out.
			defer close(s.pushStopped)
			if !s.owned {
				s.closeErr = s.drainPush(ctx)
				return
			}
			s.run.Stop()
		}
		if s.pull != nil {
			s.pollMu.Lock()
			defer s.pollMu.Unlock()
		}
		if s.iter != nil {
			if s.owned {
				s.iter.Stop()
			} else {
				s.iter.Drain()
				for {
					m, err := s.iter.Next(jetstream.NextContext(ctx))
					if errors.Is(err, jetstream.ErrMsgIteratorClosed) {
						if s.js.Conn().IsClosed() {
							s.closeErr = nats.ErrConnectionClosed
						}
						break
					}
					if err != nil {
						s.closeErr = err
						break
					}
					if err := s.confirmOne(ctx, &receipt{msg: m}, false); err != nil {
						s.closeErr = err
						break
					}
				}
			}
		}
		if s.owned {
			info := s.info()
			err := s.js.DeleteConsumer(ctx, info.Stream, info.Name)
			if !errors.Is(err, jetstream.ErrConsumerNotFound) && !errors.Is(err, jetstream.ErrStreamNotFound) {
				s.closeErr = err
			}
		}
	})
	return s.closeErr
}
