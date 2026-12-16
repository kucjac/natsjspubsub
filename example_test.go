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

package natsjspubsub_test

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub"

	"github.com/kucjac/natsjspubsub"
)

func ExampleOpenTopic() {
	ctx := context.Background()

	// nats:// identifies the NATS server. Pass the subject separately below.
	natsConn, err := nats.Connect("nats://nats.example.com")
	if err != nil {
		log.Fatal(err)
	}
	defer natsConn.Close()

	js, err := jetstream.New(natsConn)
	if err != nil {
		log.Fatal(err)
	}

	topic, err := natsjspubsub.OpenTopic(js, "example.mysubject", nil)
	if err != nil {
		log.Fatal(err)
	}
	defer topic.Shutdown(ctx)
}

func ExampleOpenPullSubscription() {
	ctx := context.Background()

	// nats:// identifies the NATS server. Pass the subject separately below.
	natsConn, err := nats.Connect("nats://nats.example.com")
	if err != nil {
		log.Fatal(err)
	}
	defer natsConn.Close()

	js, err := jetstream.New(natsConn)
	if err != nil {
		log.Fatal(err)
	}

	subscription, err := natsjspubsub.OpenPullSubscription(
		js,
		"example.mysubject",
		"durableName",
		nil)
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Shutdown(ctx)
}

func ExampleOpenPushSubscription() {
	ctx := context.Background()

	// nats:// identifies the NATS server. Pass the subject separately below.
	natsConn, err := nats.Connect("nats://nats.example.com")
	if err != nil {
		log.Fatal(err)
	}
	defer natsConn.Close()

	js, err := jetstream.New(natsConn)
	if err != nil {
		log.Fatal(err)
	}

	subscription, err := natsjspubsub.OpenPushSubscription(
		js,
		"example.mysubject",
		nil)
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Shutdown(ctx)
}

func Example_openTopicFromURL() {
	ctx := context.Background()

	// natsjs:// selects the Go Cloud JetStream driver for subject example.mysubject.
	// The driver connects to NATS_SERVER_URL (e.g. nats://localhost:4222).
	topic, err := pubsub.OpenTopic(ctx, "natsjs://example.mysubject")
	if err != nil {
		log.Fatal(err)
	}
	defer topic.Shutdown(ctx)
}

func Example_openPullSubscriptionFromURL() {
	ctx := context.Background()

	// natsjs:// selects the Go Cloud driver. NATS_SERVER_URL supplies the server address.
	// Here foo names the durable pull consumer.
	subscription, err := pubsub.OpenSubscription(ctx, "natsjs://example.mysubject?mode=pull&durablename=foo")
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Shutdown(ctx)
}

func Example_openBindPullSubscriptionFromURL() {
	ctx := context.Background()

	// natsjs:// selects the Go Cloud driver. NATS_SERVER_URL supplies the server address.
	// The two bind values identify the existing stream and consumer, in that order.
	subscription, err := pubsub.OpenSubscription(ctx, "natsjs://example.mysubject?mode=pull&durablename=foo&bind=stream&bind=foo")
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Shutdown(ctx)
}

func Example_openMaxRequestBatchPullSubscriptionFromURL() {
	ctx := context.Background()

	// natsjs:// selects the Go Cloud driver. NATS_SERVER_URL supplies the server address.
	// Each pull request can fetch up to ten messages.
	subscription, err := pubsub.OpenSubscription(ctx, "natsjs://example.mysubject?mode=pull&durablename=foo&maxrequestbatch=10")
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Shutdown(ctx)
}

func Example_openBindStreamPullSubscriptionFromURL() {
	ctx := context.Background()

	// natsjs:// selects the Go Cloud driver. NATS_SERVER_URL supplies the server address.
	// bindstream selects the stream that covers example.mysubject.
	subscription, err := pubsub.OpenSubscription(ctx, "natsjs://example.mysubject?mode=pull&durablename=foo&bindstream=stream")
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Shutdown(ctx)
}

func Example_openDeliveryGroupPushSubscriptionFromURL() {
	ctx := context.Background()

	// natsjs:// selects the Go Cloud driver. NATS_SERVER_URL supplies the server address.
	// The workers in delivery group foo share the messages.
	subscription, err := pubsub.OpenSubscription(ctx, "natsjs://example.mysubject?mode=push&deliverygroup=foo")
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Shutdown(ctx)
}

func Example_openPushSubscriptionFromURL() {
	ctx := context.Background()

	// natsjs:// selects the Go Cloud driver. NATS_SERVER_URL supplies the server address.
	// mode=push asks JetStream to deliver messages to this subscriber.
	subscription, err := pubsub.OpenSubscription(ctx, "natsjs://example.mysubject?mode=push")
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Shutdown(ctx)
}

// Use a stable ID for one logical event across retries. JetStream compares
// IDs within the stream's duplicate window.
func ExampleOpenTopic_callbacks() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// natsjs:// selects the Go Cloud driver. NATS_SERVER_URL supplies the server address.
	topic, err := pubsub.OpenTopic(ctx, "natsjs://orders.created")
	if err != nil {
		log.Fatal(err)
	}
	defer topic.Shutdown(ctx)

	err = topic.Send(ctx, &pubsub.Message{
		Body: []byte("order-42"),
		BeforeSend: func(as func(any) bool) error {
			var native *nats.Msg
			if !as(&native) {
				return errors.New("expected a NATS message")
			}
			if native.Header == nil {
				native.Header = make(nats.Header)
			}
			native.Header.Set(jetstream.MsgIDHeader, "order-42-created")
			return nil
		},
		AfterSend: func(as func(any) bool) error {
			var ack *jetstream.PubAck
			if !as(&ack) {
				return errors.New("expected a JetStream acknowledgment")
			}
			log.Printf("stream=%s sequence=%d duplicate=%t", ack.Stream, ack.Sequence, ack.Duplicate)
			return nil
		},
	})
	if err != nil {
		// AfterSend can return an error after JetStream has accepted the message.
		log.Printf("sending order event: %v", err)
	}
}
