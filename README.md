# NATS JetStream for Go Cloud Pub/Sub

[![CI](https://github.com/kucjac/natsjspubsub/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/kucjac/natsjspubsub/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/kucjac/natsjspubsub.svg)](https://pkg.go.dev/github.com/kucjac/natsjspubsub)
[![Latest release](https://img.shields.io/github/v/release/kucjac/natsjspubsub)](https://github.com/kucjac/natsjspubsub/releases/latest)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)

Use [Go Cloud Pub/Sub](https://pkg.go.dev/gocloud.dev/pubsub) to publish and
receive messages through NATS JetStream. The driver supports pull and push
consumers, durable subscriptions, queue groups, and explicit acknowledgments.

Upgrading from v0.1.0? See the [v0.2.0 release notes](docs/releases/v0.2.0.md) for breaking changes and migration steps.

## Quick start

You'll need Go 1.27 or later and a JetStream server with a stream that covers
your subject. For a local demo, start `nats-server -js` and use the NATS CLI
to create a stream in a second terminal.

```sh
export NATS_SERVER_URL=nats://127.0.0.1:4222
nats --server "$NATS_SERVER_URL" stream add ORDERS --subjects orders.created --storage memory --defaults
go get github.com/kucjac/natsjspubsub
```

The connection URL identifies the server. The `natsjs://` URL identifies
the subject. A blank import registers the driver with Go Cloud.

Save this as `main.go` in your Go module and run `go run .`. The example
opens the subscription before publishing because new consumers only receive
new messages by default.

```go
package main

import (
    "context"
    "errors"
    "fmt"
    "log"
    "time"

    _ "github.com/kucjac/natsjspubsub"
    "gocloud.dev/pubsub"
)

func main() {
    if err := run(); err != nil {
        log.Fatal(err)
    }
}

func run() (err error) {
    ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()

    const subject = "natsjs://orders.created"
    sub, err := pubsub.OpenSubscription(ctx, subject)
    if err != nil {
        return err
    }
    defer func() {
        shutdown, stop := context.WithTimeout(context.Background(), 10*time.Second)
        defer stop()
        err = errors.Join(err, sub.Shutdown(shutdown))
    }()

    topic, err := pubsub.OpenTopic(ctx, subject)
    if err != nil {
        return err
    }
    defer topic.Shutdown(context.Background())

    if err := topic.Send(ctx, &pubsub.Message{Body: []byte("order-42")}); err != nil {
        return err
    }
    msg, err := sub.Receive(ctx)
    if err != nil {
        return err
    }
    fmt.Println(string(msg.Body))
    msg.Ack()
    return nil
}
```

## Choosing a subscription

| Goal | Subscription URL |
| --- | --- |
| Pull new messages with an ephemeral consumer | `natsjs://orders.created` |
| Resume a durable pull consumer | `natsjs://orders.created?durablename=billing` |
| Replay retained messages on first creation | `natsjs://orders.created?durablename=audit&startat=first` |
| Share pushed messages among workers | `natsjs://orders.created?mode=push&deliverygroup=workers` |
| Attach to an existing consumer without creating it | `natsjs://orders.created?bind=ORDERS&bind=billing` |

Use separate durable names when each application needs its own copy. Workers
sharing a consumer divide the work. For a push group, the group name becomes
the durable name unless you specify one.

### Binding to a stream or consumer

The modern JetStream client looks up the stream by subject. Set
`BindStream` to skip this lookup when you already know the stream name.
The driver can create a missing consumer on that stream. Use `Bind` to
require an existing consumer and preserve its configuration.

For both pull and push, an existing consumer must have exactly one filter
equal to the requested subject. For example, `orders.created` accepts
`FilterSubject: "orders.created"` or `FilterSubjects: []string{"orders.created"}`.
A broader wildcard such as `orders.*`, a different subject, multiple filters,
or no filter will fail to open. Even a single-subject stream can gain other
subjects later.

This check applies to durable lookup, `BindStream`, `Bind`, and URL opens.
The driver leaves an incompatible consumer and its cursor unchanged. To
migrate, create a separate filtered durable and choose where replay should
start. The new durable does not inherit the old cursor.

```go
opts := &natsjspubsub.SubscriptionOptions{
    BindStream: &natsjspubsub.BindStreamOption{Stream: "ORDERS"},
}
sub, err := natsjspubsub.OpenPullSubscription(js, "orders.created", "billing", opts)
```

### Delivery options

- **Delivery** is at least once. Make handlers safe to retry. Call `Ack()`
  after successful processing or `Nack()` to request redelivery. Set
  `ackwait=30s` to allow 30 seconds for an acknowledgment.
- **Starting position** applies when creating a consumer. Choose `newonly`,
  `first`, `lastreceived`, `sequence` with `startsequence`, or `time` with
  an RFC 3339 `starttime`. Reopen a durable with default options to resume
  its saved position. If a custom `URLOpener` defaults to sequence 42,
  `?startat=sequence` keeps 42 and `?startat=first` clears it for that open.
  Combining `startat=first` with an explicit `startsequence` returns an error.
- **Pull delivery** uses `Consumer.Messages()`. Set `maxrequestbatch` to
  control iterator prefetch. The default is one. Go Cloud returns one
  message per `Receive` call, even when JetStream has buffered more.
- **Byte limits** apply when you set `maxrequestbytes` or the consumer
  already has a byte ceiling. The driver uses bounded, one-message
  `Consumer.Fetch()` requests from the modern package in this case.
  The iterator can repeatedly request a message that cannot fit. Allow
  room for the subject, headers and reply address as well as the payload.
  A size error requires correcting the limit before reopening. Existing
  consumers with a request expiry below one second also use bounded fetches
  because the iterator requires at least one second.

### If the connection drops

Go Cloud queues `Ack()` and `Nack()` in the background. Check errors from
`Receive` and `Shutdown`. The driver waits up to five seconds per request for
JetStream to confirm it. This is separate from the consumer's `ackwait`,
which controls when JetStream may redeliver an unacknowledged message.

When a replicated consumer loses its leader, keep the subscription open.
Go Cloud retries interrupted pull requests with backoff. A pending receive
can resume when quorum returns. A caller's deadline still bounds its own
`Receive` call. A confirmed deletion of the stream or consumer requires
reopening the subscription. While waiting for push messages, the driver
checks an idle consumer through the JetStream management API at most once
every two seconds. If that lookup is unavailable, delivery can continue
but the driver may not detect deletion until the lookup succeeds.

A missing confirmation leaves the outcome uncertain. JetStream may have
processed the ACK before the connection dropped. If the subscription reports
an acknowledgment error, shut it down and reopen the same durable. Handle
redeliveries idempotently.

## Using an existing NATS connection

If you manage the connection yourself, pass the result of `jetstream.New(nc)`
to `OpenTopic`, `OpenPullSubscription`, or `OpenPushSubscription`. See the
[Go examples](example_test.go) and [subscription options](natsjs_options.go).
Shut down topics and subscriptions before closing the connection. Shutting
down a subscription preserves its durable consumer.

### Shutting down a worker

Finish processing messages returned by `Receive` and call `Ack` or `Nack`
before `Shutdown`. Shutdown never NACKs those deliveries on your behalf.
For durable pull and push consumers, including queue workers, the driver
requests immediate redelivery of buffered messages that have yet to reach
the application. It deletes only ephemeral consumers it created.

Check the error from `Shutdown`. The driver has a separate five-second
cleanup budget because Go Cloud calls its `Close` method without a context.
This can extend shutdown beyond the caller's deadline. If cleanup fails,
remaining deliveries may wait for JetStream's `AckWait` before redelivery.

## Metadata and native NATS headers

Choose the encoding independently on a topic and a subscription. Omit
`metadataencoding` for the default, or set it on either URL, for example
`natsjs://orders.created?metadataencoding=native`.

| Mode | Topic sends | Subscription reads |
| --- | --- | --- |
| `auto` (default) | Query-escaped keys and values with a marker when metadata is present | Decodes marked messages and reads unmarked headers literally |
| `native` | Literal NATS headers | Literal headers, including any marker |
| `legacy` | Query-escaped keys and values without a marker | Decodes marked and unmarked messages |

Use **auto** to consume a mix of new Go Cloud messages and native NATS
messages. An unmarked native value like `C++` or `a%2Fb` stays intact.
Use **native** to publish to another service that expects ordinary headers.
Use **legacy** to read retained v0.1.0 messages or publish to v0.1.0 readers.

The same options are available on the Go constructors.

```go
topic, err := natsjspubsub.OpenTopic(js, "orders.created", &natsjspubsub.TopicOptions{
    MetadataEncoding: natsjspubsub.MetadataEncodingNative,
})
if err != nil {
    return err
}
defer topic.Shutdown(ctx)

sub, err := natsjspubsub.OpenPullSubscription(js, "orders.created", "billing",
    &natsjspubsub.SubscriptionOptions{MetadataEncoding: natsjspubsub.MetadataEncodingAuto})
```

The driver reserves `Gocloud-Metadata-Encoding` and recognizes a single
`query-v1` value. Auto and legacy readers omit that marker after decoding.
`Nats-` headers keep their literal values for JetStream. Invalid header
names and literal values containing line breaks or surrounding spaces or
tabs fail with `gcerrors.InvalidArgument`.

Go Cloud exposes the first value of each header. When decoded keys collide,
the literal key wins, followed by the lexicographically first escaped name.
Malformed escapes stay literal. For all original values, call
`msg.As(&native)` with `var native jetstream.Msg` and read `native.Headers()`.

## Concurrent publishing

Each topic allows **10 concurrent publishes by default**. Each handler
sends one message and waits for JetStream to acknowledge it. Set
`MaxPublishConcurrency` when you open a topic to change its limit.

```go
topic, err := natsjspubsub.OpenTopic(js, "orders.created", &natsjspubsub.TopicOptions{
    MaxPublishConcurrency: 32,
})
```

The equivalent URL is `natsjs://orders.created?maxpublishconcurrency=32`.
You can combine it with `metadataencoding`. Omitting the limit inherits
`URLOpener.TopicOptions`. An explicit zero resets it to 10 for this topic.
Negative values are invalid. Subscription URLs reject this option.

Extra sends queue until a handler becomes available. Limit the number of
calling goroutines to bound queued work. For ordered publication, wait for
each successful `Send` before starting the next. See the [publish comparison](docs/publish-comparison.md)
for measurements with 8 and 64 senders.

Stop producers before calling `topic.Shutdown(ctx)` and check its error.
Shutdown rejects new sends and waits for pending ones until its context
expires. A connection failure can leave a publish outcome uncertain.

## Native access and publish callbacks

Pass a pointer to a variable of the [supported type](#upgrading-from-v010).
For example, to inspect a received delivery in either subscription mode, use
`var native jetstream.Msg` and check `msg.As(&native)` before calling
`native.Metadata()`. The result includes the stream, consumer, sequence
numbers and delivery count. Keep using Go Cloud for acknowledgments.

`As` and the conversion functions passed to callbacks return `false` for
unsupported targets and nil pointers. Go Cloud's `ErrorAs` requires a
non-nil pointer. For a JetStream API error, declare
`var apiErr *jetstream.APIError` and call `topic.ErrorAs(err, &apiErr)`.

- `BeforeSend` receives the encoded `*nats.Msg`. You can replace its payload
  or set native headers. Initialize `Header` if it is nil. Returning an
  error prevents publication and skips `AfterSend`.
- `AfterSend` receives the broker's `*jetstream.PubAck` after a successful
  publish. A rejected publish skips this callback. **An error from
  `AfterSend` reaches `Send` even though JetStream accepted the message.**

If the caller cancels an in-flight `Send`, Go Cloud can return before the
publish and its callbacks finish. Treat the outcome as uncertain. Keep
callback state safe for concurrent access and avoid reusing the message
buffer while publication may still be in progress.

For retries, set `jetstream.MsgIDHeader` to a stable ID for each logical
event. Within the stream's duplicate window, reusing that ID can return
the original sequence with `Duplicate` set, even if the payload changed.
See the [callback example](example_test.go#L191).

## Upgrading from v0.1.0

**Check retained messages before changing readers.** v0.1.0 and native
publishers both send unmarked headers. Auto cannot distinguish them. Use
`metadataencoding=legacy` for old escaped data, then switch to auto after
those messages have drained. A legacy reader can misinterpret literal
`+` and percent escapes from native publishers. Keep these sources on
separate subjects if both conventions must coexist.

This revision requires Go 1.27. Applications using only `natsjs://` URLs
keep the same URL scheme. Applications using constructors or native types
must import `github.com/nats-io/nats.go/jetstream` and update their calls.

```go
js, err := jetstream.New(nc)
if err != nil {
    return err
}
sub, err := natsjspubsub.OpenPullSubscription(js, "orders.created", "billing", nil)
```

| API | v0.1.0 | v0.2.0 |
| --- | --- | --- |
| Constructors and `Topic.As` | `nats.JetStream` | `jetstream.JetStream` |
| `Topic.ErrorAs` and `Subscription.ErrorAs` | Unsupported | `*jetstream.APIError` |
| `URLOpener.JetStream` | `nats.JetStreamContext` | `jetstream.JetStream` |
| Pull `Subscription.As` | `*nats.Subscription` | `jetstream.Consumer` |
| Push `Subscription.As` | `*nats.Subscription` | `jetstream.PushConsumer` |
| Received `Message.As` | `*nats.Msg` | `jetstream.Msg` |
| `BeforeSend` | `*nats.Msg` | `*nats.Msg` |
| `AfterSend` | `*nats.PubAck` | `*jetstream.PubAck` |

Use Go Cloud's `Ack` and `Nack` for message disposition. Avoid acknowledging
the same delivery through its native handle as well.

Earlier versions could replay retained
messages by default. To keep that behavior for new consumers, use
`startat=first` or `StartPositionFirst`. Existing durables keep their cursor.

`SubscriptionOptions.Validate()` checks option combinations and required
fields. NATS checks stream and consumer name syntax when you open the
subscription. Use `errors.Is` for native errors such as
`jetstream.ErrInvalidConsumerName` and `errors.As` for `*jetstream.APIError`.

## Testing

The tests run isolated JetStream servers on loopback with temporary storage.
They need no external server or NATS CLI.

```sh
go test -race -cover ./...
go test -v -run '^TestConformance(Pull|Push)$' ./...
go test -run '^$' -bench '^BenchmarkNatsPubSub$' -benchmem -benchtime=1x -count=3 ./...
```

Both pull and push run the full Go Cloud conformance suite. The upstream
send and receive benchmarks open topics and subscriptions through the public
constructors with default settings. Each iteration sends and receives 10,000
messages with 100 senders and 100 receivers. Go Cloud times one phase at a
time and uses the Go benchmark column labeled `MB/s` for messages per second.
Receive timing includes queueing acknowledgments. Shutdown flushes pending
acknowledgments outside the timed phase.

The ordinary fixtures use the modern JetStream client. Tests also cover
interoperation with legacy publishers, subscribers and existing durables.
The historical pull benchmarks retain the old fetch implementations for
comparison.

### Failure and load tests

```sh
go test -race -v -count=1 -run '^(TestJetStreamCluster|TestAckInterruption|TestPublishInterruption)$' ./...
go test -race -v -count=1 -run '^TestJetStreamCluster$/quorum_loss' ./...
NATSJS_LOAD_MESSAGES=100000 NATSJS_LOAD_TIMEOUT=3m go test -race -v -count=1 -run '^TestSustained$' ./...
```

- **Failover** uses three local servers and a file-backed stream with three
  replicas. The single-node tests stop the stream or consumer leader.
  The two remaining nodes must retain acknowledged progress, redeliver pending
  work and accept a new message through the same topic and subscription.
- **Quorum loss** stops two of three nodes while a receive is pending.
  The client stays connected to the isolated node. Restarting one peer from
  its original store restores a majority. The tests verify redelivery and
  new traffic on the original pull and push subscriptions, then restart the
  last node and wait for all three replicas to catch up.
- **Acknowledgment interruptions** cut a loopback TCP connection before an
  ACK or NACK reaches the server, or after the server sends either confirmation.
  A separate connection checks the durable consumer's actual progress.
- **Publish interruptions** drop the outgoing publish or the reply from
  JetStream. Retrying the same message ID must leave one stored message
  in both cases. A separate cancellation test holds the reply after commit.
- **Sustained traffic** uses eight senders and eight receivers per mode. It
  checks message IDs, metadata and the final broker acknowledgment state.
  The default is 4,000 messages per mode with a two-minute timeout per mode.

See the [publish concurrency comparison](docs/publish-comparison.md) and
[pull comparison](docs/pull-comparison.md) for the opt-in workload suites.
Use `go test -short ./...` to skip the cluster and sustained traffic tests.

## Continuous integration

[CI](.github/workflows/ci.yml) checks formatting, modules, Go vet,
Staticcheck and workflow syntax on pushes and pull requests. It runs the
full suite with the race detector and reports statement coverage.
[Extended load testing](.github/workflows/load.yml) runs every Sunday at
03:17 UTC with 100,000 messages per mode. Both workflows can also be started
manually in GitHub Actions.

## Contributing

See the [contribution guide](CONTRIBUTING.md) for local checks and how to
disclose AI assistance in commits.

## License

This project is distributed under the [Apache License 2.0](LICENSE).
It includes work adapted from the [Go Cloud Development Kit](https://github.com/google/go-cloud).
