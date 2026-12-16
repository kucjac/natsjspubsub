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
// client from [jetstream.New] on an existing NATS connection. Shut down the topic
// and subscription before closing the connection.
//
// # URLs
//
// A blank import registers the natsjs scheme with [pubsub.DefaultURLMux].
// Set NATS_SERVER_URL before opening the first URL. The default opener
// shares the first successful connection. After an initialization failure,
// the next open reads NATS_SERVER_URL again and retries.
// Use [URLOpener] to supply your own connection and subscription defaults.
//
// # Publishing
//
// Each topic defaults to 10 concurrent publishes. Set MaxPublishConcurrency
// in [TopicOptions] or use maxpublishconcurrency on a topic URL. A zero
// value selects the default. Concurrent sends can arrive out of order.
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
// # Metadata
//
// [MetadataEncodingAuto] marks escaped metadata on publish and reads
// unmarked native NATS headers literally. Use [MetadataEncodingNative]
// to send literal headers or [MetadataEncodingLegacy] to read escaped
// v0.1.0 messages. Set metadataencoding on either URL or configure
// [TopicOptions] and [SubscriptionOptions] independently.
//
// # Native types
//
// Pass a pointer to a variable of the following type to the corresponding
// As method or callback:
//
//   - Topic.As: jetstream.JetStream
//   - Topic.ErrorAs and Subscription.ErrorAs: *jetstream.APIError
//   - Subscription.As: jetstream.Consumer (pull) or jetstream.PushConsumer (push)
//   - Message.As: jetstream.Msg
//   - Message.BeforeSend: *nats.Msg
//   - Message.AfterSend: *jetstream.PubAck
//
// As and the send callbacks return false for unsupported or nil targets.
// ErrorAs follows Go Cloud's separate requirement for a non-nil pointer.
// BeforeSend sees the encoded message. An error from BeforeSend prevents
// publication. AfterSend runs after JetStream acknowledges the publish.
// Its error is returned by Send even though the broker accepted the message.
package natsjspubsub
