// Copyright 2019 The Go Cloud Development Kit Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Modified for the standalone natsjspubsub JetStream driver.

package natsjspubsub

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/gcerrors"
	"gocloud.dev/pubsub"
	"gocloud.dev/pubsub/driver"
	"gocloud.dev/pubsub/drivertest"

	"github.com/nats-io/nats-server/v2/server"
	gnatsd "github.com/nats-io/nats-server/v2/test"
)

type harness struct {
	s      *server.Server
	nc     *nats.Conn
	stream jetstream.Stream
	modern jetstream.JetStream
	mode   SubscriptionMode
}

var streamTopicNameReplacer = strings.NewReplacer("/", "")

func newHarness(_ context.Context, t *testing.T) (drivertest.Harness, error) {
	return startHarness(t, SubscriptionModePull), nil
}

func newHarnessPush(_ context.Context, t *testing.T) (drivertest.Harness, error) {
	return startHarness(t, SubscriptionModePush), nil
}

func startHarness(t testing.TB, mode SubscriptionMode) *harness {
	t.Helper()
	opts := gnatsd.DefaultTestOptions
	opts.Host = "127.0.0.1"
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	s := gnatsd.RunServer(&opts)
	t.Cleanup(s.Shutdown)
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	modern, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	name := streamTopicNameReplacer.Replace(t.Name())
	stream, err := createTestStream(t.Context(), modern, name)
	if err != nil {
		t.Fatal(err)
	}
	return &harness{s: s, nc: nc, stream: stream, modern: modern, mode: mode}
}

func (h *harness) CreateTopic(ctx context.Context, testName string) (driver.Topic, func(), error) {
	cleanup := func() {}
	dt, err := openTopic(h.modern, streamTopicNameReplacer.Replace(testName))
	if err != nil {
		return nil, nil, err
	}
	return dt, cleanup, nil
}

func (h *harness) MakeNonexistentTopic(ctx context.Context) (driver.Topic, error) {
	return openTopic(h.modern, "missing")
}

func (h *harness) CreateSubscription(ctx context.Context, dt driver.Topic, testName string) (driver.Subscription, func(), error) {
	streamName := streamTopicNameReplacer.Replace(testName)
	ds, err := openSubscription(h.modern, streamName, &SubscriptionOptions{
		Mode: h.mode,
	})
	if err != nil {
		return nil, nil, err
	}

	return ds, func() {}, nil
}

func (h *harness) MakeNonexistentSubscription(ctx context.Context) (driver.Subscription, func(), error) {
	// Opening a missing stream fails eagerly. Remove a real consumer before Receive.
	const subject = "removed"
	if _, err := createTestStream(ctx, h.modern, subject); err != nil {
		return nil, nil, err
	}
	ds, err := openSubscription(h.modern, subject, &SubscriptionOptions{Mode: h.mode, DurableName: "reader"})
	if err != nil {
		return nil, nil, err
	}
	// Keep the local handle live: closing it would only test a local guard.
	if err := h.modern.DeleteConsumer(ctx, subject, "reader"); err != nil {
		ds.Close()
		return nil, nil, err
	}
	return ds, func() { _ = ds.Close() }, nil
}

func (h *harness) Close() {
	h.nc.Close()
	h.s.Shutdown()
}

func (h *harness) MaxBatchSizes() (int, int) { return 0, 0 }

func (*harness) SupportsMultipleSubscriptions() bool { return true }

type natsAsTest struct{}

func (natsAsTest) Name() string {
	return "JetStream"
}

func (natsAsTest) TopicCheck(topic *pubsub.Topic) error {
	var c2 jetstream.JetStream
	if !topic.As(&c2) {
		return fmt.Errorf("cast failed for %T", &c2)
	}
	var c3 *jetstream.JetStream
	if topic.As(&c3) {
		return fmt.Errorf("cast succeeded for %T, want failure", &c3)
	}
	return nil
}

func (natsAsTest) SubscriptionCheck(sub *pubsub.Subscription) error {
	var legacy *nats.Subscription
	if sub.As(&legacy) {
		return fmt.Errorf("cast succeeded for legacy %T, want failure", &legacy)
	}
	var pull jetstream.Consumer
	var push jetstream.PushConsumer
	if !sub.As(&pull) && !sub.As(&push) {
		return fmt.Errorf("subscription exposes neither pull nor push consumer")
	}

	return nil
}

func (natsAsTest) TopicErrorCheck(t *pubsub.Topic, err error) error {
	var dummy string
	if t.ErrorAs(err, &dummy) {
		return fmt.Errorf("cast succeeded for %T, want failure", &dummy)
	}
	return nil
}

func (natsAsTest) SubscriptionErrorCheck(s *pubsub.Subscription, err error) error {
	var dummy string
	if s.ErrorAs(err, &dummy) {
		return fmt.Errorf("cast succeeded for %T, want failure", &dummy)
	}
	return nil
}

func (natsAsTest) MessageCheck(m *pubsub.Message) error {
	var legacy *nats.Msg
	if m.As(&legacy) {
		return fmt.Errorf("cast succeeded for legacy %T, want failure", &legacy)
	}
	var msg jetstream.Msg
	if !m.As(&msg) {
		return fmt.Errorf("cast failed for %T", &msg)
	}

	return nil
}

func (natsAsTest) BeforeSend(as func(interface{}) bool) error {
	var pm *nats.Msg
	if !as(&pm) {
		return fmt.Errorf("cast failed for %T", &pm)
	}
	return nil
}

func (natsAsTest) AfterSend(as func(interface{}) bool) error {
	var ack *jetstream.PubAck
	if !as(&ack) {
		return fmt.Errorf("cast failed for %T", &ack)
	}
	return nil
}

func TestConformancePull(t *testing.T) {
	asTests := []drivertest.AsTest{natsAsTest{}}
	drivertest.RunConformanceTests(t, newHarness, asTests)
}

func TestConformancePush(t *testing.T) {
	asTests := []drivertest.AsTest{natsAsTest{}}
	drivertest.RunConformanceTests(t, newHarnessPush, asTests)
}

// Keep an explicit legacy client on the other side of the modern driver.
// Distinct payloads prevent the second receive from replaying the first publish.
func TestInteropWithDirectNATS(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	h := startHarness(t, SubscriptionModePull)
	conn := h.modern
	topic := t.Name()
	body := []byte("hello")
	const consumer = "consumer"

	// Send a message using Go CDK and receive it using NATS directly.
	pt, err := OpenTopic(conn, topic, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pt.Shutdown(ctx)
	legacy, err := h.nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	nsub, err := legacy.SubscribeSync(topic)
	if err != nil {
		t.Fatal(err)
	}
	defer nsub.Unsubscribe()
	if err = pt.Send(ctx, &pubsub.Message{Body: body}); err != nil {
		t.Fatal(err)
	}
	m, err := nsub.NextMsgWithContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(m.Data, body) {
		t.Fatalf("Data did not match. %q vs %q\n", m.Data, body)
	}

	// Send a message using NATS JetStream directly and receive it using Go CDK.
	ps, err := OpenPullSubscription(conn, topic, consumer, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ps.Shutdown(ctx)
	body = []byte("reply")
	_, err = legacy.Publish(topic, body, nats.Context(ctx))
	if err != nil {
		t.Fatal(err)
	}
	msg, err := ps.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer msg.Ack()
	if !bytes.Equal(msg.Body, body) {
		t.Fatalf("Data did not match. %q vs %q\n", msg.Body, body)
	}
}

func TestErrorCode(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	dt, err := openTopic(h.modern, t.Name())
	if err != nil {
		t.Fatal(err)
	}
	defer dt.Close()
	pull, err := openSubscription(h.modern, t.Name(), &SubscriptionOptions{Mode: SubscriptionModePull})
	if err != nil {
		t.Fatal(err)
	}
	defer pull.Close()
	push, err := openSubscription(h.modern, t.Name(), &SubscriptionOptions{Mode: SubscriptionModePush, PushOptions: PushSubscriptionOptions{DeliveryGroup: "workers"}})
	if err != nil {
		t.Fatal(err)
	}
	defer push.Close()

	for _, tc := range []struct {
		err        error
		topic, sub gcerrors.ErrorCode
	}{
		{nil, gcerrors.OK, gcerrors.OK},
		{context.Canceled, gcerrors.Canceled, gcerrors.Canceled},
		{context.DeadlineExceeded, gcerrors.DeadlineExceeded, gcerrors.DeadlineExceeded},
		{nats.ErrTimeout, gcerrors.DeadlineExceeded, gcerrors.DeadlineExceeded},
		{nats.ErrAuthorization, gcerrors.PermissionDenied, gcerrors.PermissionDenied},
		{nats.ErrBadSubject, gcerrors.FailedPrecondition, gcerrors.FailedPrecondition},
		{nats.ErrNoResponders, gcerrors.FailedPrecondition, gcerrors.FailedPrecondition},
		{errNotInitialized, gcerrors.NotFound, gcerrors.NotFound},
		{nats.ErrInvalidMsg, gcerrors.InvalidArgument, gcerrors.Unknown},
		{jetstream.ErrNoStreamResponse, gcerrors.NotFound, gcerrors.Unknown},
		{nats.ErrMaxPayload, gcerrors.ResourceExhausted, gcerrors.Unknown},
		{nats.ErrReconnectBufExceeded, gcerrors.ResourceExhausted, gcerrors.Unknown},
		{jetstream.ErrStreamNotFound, gcerrors.Unknown, gcerrors.NotFound},
		{jetstream.ErrConsumerDeleted, gcerrors.Unknown, gcerrors.NotFound},
		{jetstream.ErrConsumerNotFound, gcerrors.Unknown, gcerrors.NotFound},
		{&jetstream.APIError{Code: 404, ErrorCode: jetstream.JSErrCodeConsumerNotFound}, gcerrors.Unknown, gcerrors.NotFound},
		{nats.ErrBadSubscription, gcerrors.Unknown, gcerrors.NotFound},
		{nats.ErrTypeSubscription, gcerrors.Unknown, gcerrors.FailedPrecondition},
		{nats.ErrHeadersNotSupported, gcerrors.Unknown, gcerrors.FailedPrecondition},
		{nats.ErrBadHeaderMsg, gcerrors.InvalidArgument, gcerrors.FailedPrecondition},
		{nats.ErrMaxMessages, gcerrors.Unknown, gcerrors.ResourceExhausted},
		{nats.ErrSlowConsumer, gcerrors.Unknown, gcerrors.ResourceExhausted},
		{jetstream.ErrMaxBytesExceeded, gcerrors.Unknown, gcerrors.ResourceExhausted},
		{errors.New("unknown"), gcerrors.Unknown, gcerrors.Unknown},
	} {
		t.Run(fmt.Sprint(tc.err), func(t *testing.T) {
			for _, d := range []struct {
				name string
				code func(error) gcerrors.ErrorCode
				want gcerrors.ErrorCode
			}{
				{"topic", dt.ErrorCode, tc.topic}, {"pull", pull.ErrorCode, tc.sub}, {"push", push.ErrorCode, tc.sub},
			} {
				for _, err := range errorVariants(tc.err) {
					if got := d.code(err); got != d.want {
						t.Errorf("%s ErrorCode(%v) = %v, want %v", d.name, err, got, d.want)
					}
				}
			}
		})
	}
}

func errorVariants(err error) []error {
	if err == nil {
		return []error{nil}
	}
	return []error{err, fmt.Errorf("operation: %w", err)}
}

func TestErrorAs(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	topic, err := OpenTopic(h.modern, t.Name(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer topic.Shutdown(t.Context())
	sub, err := OpenPullSubscription(h.modern, t.Name(), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Shutdown(t.Context())
	api := &jetstream.APIError{Code: 409, Description: "conflict"}
	for name, extract := range map[string]func(error, any) bool{"topic": topic.ErrorAs, "subscription": sub.ErrorAs} {
		t.Run(name, func(t *testing.T) {
			for _, tc := range []struct {
				err  error
				want *jetstream.APIError
			}{
				{api, api}, {jetstream.ErrConsumerNotFound, jetstream.ErrConsumerNotFound.APIError()},
				{nats.ErrTimeout, nil}, {jetstream.ErrConsumerDeleted, nil}, {nil, nil},
			} {
				for _, err := range errorVariants(tc.err) {
					var got *jetstream.APIError
					if ok := extract(err, &got); ok != (tc.want != nil) || got != tc.want {
						t.Errorf("ErrorAs(%v) = (%v, %v), want %v", err, got, ok, tc.want)
					}
				}
			}
			for _, target := range []any{new(string), new(error), new(jetstream.APIError)} {
				if extract(api, target) {
					t.Errorf("accepted unsupported target %T", target)
				}
			}
		})
	}
}

func BenchmarkNatsPubSub(b *testing.B) {
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		b.Run(mode.String(), func(b *testing.B) {
			h := startHarness(b, mode)
			subject := streamTopicNameReplacer.Replace(b.Name())
			topic, err := OpenTopic(h.modern, subject, nil)
			if err != nil {
				b.Fatal(err)
			}
			defer func() {
				if err := topic.Shutdown(b.Context()); err != nil {
					b.Error(err)
				}
			}()
			var sub *pubsub.Subscription
			if mode == SubscriptionModePull {
				sub, err = OpenPullSubscription(h.modern, subject, "", nil)
			} else {
				sub, err = OpenPushSubscription(h.modern, subject, nil)
			}
			if err != nil {
				b.Fatal(err)
			}
			defer func() {
				if err := sub.Shutdown(b.Context()); err != nil {
					b.Error(err)
				}
			}()
			drivertest.RunBenchmarks(b, topic, sub)
		})
	}
}

func testURLMux(t *testing.T, h *harness) *pubsub.URLMux {
	t.Helper()
	t.Setenv("NATS_SERVER_URL", h.s.ClientURL())
	// Each embedded server needs its own lazy connection.
	o := new(defaultURLOpener)
	t.Cleanup(func() {
		if o.conn != nil {
			o.conn.Close()
		}
	})
	mux := new(pubsub.URLMux)
	mux.RegisterTopic(Scheme, o)
	mux.RegisterSubscription(Scheme, o)
	return mux
}

func TestDefaultRegistration(t *testing.T) {
	mux := pubsub.DefaultURLMux()
	if !mux.ValidTopicScheme(Scheme) || !mux.ValidSubscriptionScheme(Scheme) {
		t.Fatal("missing natsjs registration")
	}
}

func TestOpenTopicFromURL(t *testing.T) {
	ctx := context.Background()
	dh, err := newHarness(ctx, t)
	if err != nil {
		t.Fatal(err)
	}
	defer dh.Close()

	mux := testURLMux(t, dh.(*harness))

	tests := []struct {
		URL     string
		WantErr bool
	}{
		// OK.
		{"natsjs://mytopic", false},
		// Invalid parameter.
		{"natsjs://mytopic?param=value", true},
	}

	for _, test := range tests {
		topic, err := mux.OpenTopic(ctx, test.URL)
		if (err != nil) != test.WantErr {
			t.Errorf("%s: got error %v, want error %v", test.URL, err, test.WantErr)
		}
		if topic != nil {
			topic.Shutdown(ctx)
		}
	}
}

func TestOpenSubscriptionFromURL(t *testing.T) {
	ctx := context.Background()
	dh, err := newHarness(ctx, t)
	if err != nil {
		t.Fatal(err)
	}
	defer dh.Close()

	mux := testURLMux(t, dh.(*harness))

	tests := []struct {
		URL     string
		WantErr bool
	}{
		// OK.
		{URL: "natsjs://mytopic"},
		// Invalid parameter.
		{URL: "natsjs://mytopic?param=value", WantErr: true},
		// DurableName URL Parameter.
		{URL: "natsjs://mytopic?durablename=durable1"},
	}

	if _, err = createTestStream(ctx, dh.(*harness).modern, "mytopic"); err != nil {
		t.Fatalf("creating stream failed: %v", err)
	}
	for _, test := range tests {
		sub, err := mux.OpenSubscription(ctx, test.URL)
		if (err != nil) != test.WantErr {
			t.Errorf("%s: got error %v, want error %v", test.URL, err, test.WantErr)
		}
		if sub != nil {
			sub.Shutdown(ctx)
		}
	}
}

func createTestStream(ctx context.Context, js jetstream.JetStream, name string) (jetstream.Stream, error) {
	return js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{name}, Storage: jetstream.MemoryStorage})
}

// Look up the consumer afresh so the assertions observe broker state
// independently of the driver's local consumer handle.
func (h *harness) consumerInfo(ctx context.Context, stream, name string) (*jetstream.ConsumerInfo, error) {
	if h.mode == SubscriptionModePush {
		consumer, err := h.modern.PushConsumer(ctx, stream, name)
		if err != nil {
			return nil, err
		}
		return consumer.CachedInfo(), nil
	}
	consumer, err := h.modern.Consumer(ctx, stream, name)
	if err != nil {
		return nil, err
	}
	return consumer.CachedInfo(), nil
}

func TestDefaultOpenerRetry(t *testing.T) {
	opts := gnatsd.DefaultTestOptions
	opts.Host = "127.0.0.1"
	opts.Port = -1
	opts.JetStream = false
	s := gnatsd.RunServer(&opts)
	defer s.Shutdown()
	h := startHarness(t, SubscriptionModePull)
	for _, tc := range []struct{ name, url string }{
		{"missing_url", ""},
		{"dial_failure", "nats://127.0.0.1:65536"},
		{"jetstream_disabled", s.ClientURL()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := new(defaultURLOpener)
			t.Cleanup(func() {
				if o.conn != nil {
					o.conn.Close()
				}
			})
			t.Setenv("NATS_SERVER_URL", tc.url)
			if opener, err := o.defaultOpener(t.Context()); err == nil || opener != nil {
				t.Fatalf("first open returned %v, %v", opener, err)
			}
			if tc.name == "jetstream_disabled" {
				deadline := time.Now().Add(2 * time.Second)
				for s.NumClients() != 0 {
					if time.Now().After(deadline) {
						t.Fatal("failed account check left connection open")
					}
					time.Sleep(time.Millisecond)
				}
			}

			t.Setenv("NATS_SERVER_URL", h.s.ClientURL())
			first, err := o.defaultOpener(t.Context())
			if err != nil {
				t.Fatalf("retry failed: %v", err)
			}
			if _, err := first.JetStream.AccountInfo(t.Context()); err != nil {
				t.Fatal(err)
			}
			// Once initialized, a later environment change must not replace the connection.
			t.Setenv("NATS_SERVER_URL", "")
			if again, err := o.defaultOpener(t.Context()); err != nil || again != first {
				t.Fatalf("successful opener was not reused: %v", err)
			}
		})
	}
}

func TestDefaultOpenerConcurrent(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	mux := testURLMux(t, h)
	address := "natsjs://" + t.Name()
	connections := func() uint64 {
		t.Helper()
		v, err := h.s.Varz(nil)
		if err != nil {
			t.Fatal(err)
		}
		return v.TotalConnections
	}
	before := connections()
	const callers = 16
	start := make(chan struct{})
	var wg sync.WaitGroup
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for i := range callers {
		wg.Go(func() {
			<-start
			if i%2 == 0 {
				topic, err := mux.OpenTopic(ctx, address)
				if err != nil {
					t.Error(err)
					return
				}
				if err := topic.Shutdown(ctx); err != nil {
					t.Error(err)
				}
			} else {
				sub, err := mux.OpenSubscription(ctx, address)
				if err != nil {
					t.Error(err)
					return
				}
				if err := sub.Shutdown(ctx); err != nil {
					t.Error(err)
				}
			}
		})
	}
	close(start)
	wg.Wait()
	if got := connections() - before; got != 1 {
		t.Fatalf("concurrent opens established %d connections, want 1", got)
	}
}

func TestDefaultOpenerCanceled(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	mux := testURLMux(t, h)
	address := "natsjs://" + t.Name()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	before, err := h.s.Varz(nil)
	if err != nil {
		t.Fatal(err)
	}
	topic, err := mux.OpenTopic(ctx, address)
	if topic != nil {
		topic.Shutdown(t.Context())
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled open returned %v", err)
	}
	after, err := h.s.Varz(nil)
	if err != nil {
		t.Fatal(err)
	}
	if after.TotalConnections != before.TotalConnections {
		t.Fatal("canceled open dialed the server")
	}
	topic, err = mux.OpenTopic(t.Context(), address)
	if err != nil {
		t.Fatal(err)
	}
	if err := topic.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
}
