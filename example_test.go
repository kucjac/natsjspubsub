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
	"log"

	"github.com/nats-io/nats.go"
	"gocloud.dev/pubsub"

	"github.com/kucjac/natsjspubsub"
)

func ExampleOpenTopic() {
	ctx := context.Background()

	natsConn, err := nats.Connect("nats://nats.example.com")
	if err != nil {
		log.Fatal(err)
	}
	defer natsConn.Close()

	js, err := natsConn.JetStream()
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

	natsConn, err := nats.Connect("nats://nats.example.com")
	if err != nil {
		log.Fatal(err)
	}
	defer natsConn.Close()

	js, err := natsConn.JetStream()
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

	natsConn, err := nats.Connect("nats://nats.example.com")
	if err != nil {
		log.Fatal(err)
	}
	defer natsConn.Close()

	js, err := natsConn.JetStream()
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

	topic, err := pubsub.OpenTopic(ctx, "natsjs://example.mysubject")
	if err != nil {
		log.Fatal(err)
	}
	defer topic.Shutdown(ctx)
}

func Example_openPullSubscriptionFromURL() {
	ctx := context.Background()

	subscription, err := pubsub.OpenSubscription(ctx, "natsjs://example.mysubject?mode=pull&durablename=foo")
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Shutdown(ctx)
}

func Example_openBindPullSubscriptionFromURL() {
	ctx := context.Background()

	subscription, err := pubsub.OpenSubscription(ctx, "natsjs://example.mysubject?mode=pull&durablename=foo&bind=stream&bind=foo")
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Shutdown(ctx)
}

func Example_openMaxRequestBatchPullSubscriptionFromURL() {
	ctx := context.Background()

	subscription, err := pubsub.OpenSubscription(ctx, "natsjs://example.mysubject?mode=pull&durablename=foo&maxrequestbatch=10")
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Shutdown(ctx)
}

func Example_openBindStreamPullSubscriptionFromURL() {
	ctx := context.Background()

	subscription, err := pubsub.OpenSubscription(ctx, "natsjs://example.mysubject?mode=pull&durablename=foo&bindstream=stream")
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Shutdown(ctx)
}

func Example_openDeliveryGroupPushSubscriptionFromURL() {
	ctx := context.Background()

	subscription, err := pubsub.OpenSubscription(ctx, "natsjs://example.mysubject?mode=push&deliverygroup=foo")
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Shutdown(ctx)
}

func Example_openPushSubscriptionFromURL() {
	ctx := context.Background()

	subscription, err := pubsub.OpenSubscription(ctx, "natsjs://example.mysubject?mode=push")
	if err != nil {
		log.Fatal(err)
	}
	defer subscription.Shutdown(ctx)
}
