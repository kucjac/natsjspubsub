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

// Package natsjspubsub implements Go Cloud Pub/Sub using NATS JetStream.
//
// Create a stream covering the subject before sending or receiving messages.
// Use [OpenTopic], [OpenPullSubscription] or [OpenPushSubscription] with a
// JetStream context from an existing NATS connection. Shut down the topic
// and subscription before closing the connection.
//
// # URLs
//
// A blank import registers the natsjs scheme with [pubsub.DefaultURLMux].
// Set NATS_SERVER_URL before opening the first URL. The default opener
// initializes a shared connection once and caches any initialization error.
// Use [URLOpener] to supply your own connection and subscription defaults.
//
// # Delivery
//
// New consumers receive new messages by default. To replay retained messages,
// use [StartPositionFirst]. Reopening a durable with default options resumes
// its saved position. Plan for at-least-once delivery and make handlers
// idempotent.
//
// Call [pubsub.Message.Ack] after processing or [pubsub.Message.Nack] to
// request redelivery. Both enqueue work in the background. Check errors from
// [pubsub.Subscription.Receive] and [pubsub.Subscription.Shutdown]. A lost
// acknowledgment reply can leave the outcome uncertain.
//
// # Native types
//
// Pass a pointer to a variable of the following type to the corresponding
// As method or callback:
//
//   - Topic.As: nats.JetStream
//   - Subscription.As: *nats.Subscription
//   - Message.As and Message.BeforeSend: *nats.Msg
//   - Message.AfterSend: *nats.PubAck
package natsjspubsub
