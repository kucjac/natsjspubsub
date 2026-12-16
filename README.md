# NATS JetStream for Go Cloud Pub/Sub

Use [Go Cloud Pub/Sub](https://pkg.go.dev/gocloud.dev/pubsub) to publish and
receive messages through NATS JetStream. The driver supports pull and push
consumers, durable subscriptions, queue groups, and explicit acknowledgments.

[API reference](https://pkg.go.dev/github.com/kucjac/natsjspubsub) · [v0.2.0 release notes](docs/releases/v0.2.0.md) · [Apache 2.0](LICENSE)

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

- **Delivery** is at least once. Make handlers safe to retry. Call `Ack()`
  after successful processing or `Nack()` to request redelivery. Set
  `ackwait=30s` to allow 30 seconds for an acknowledgment.
- **Starting position** applies when creating a consumer. Choose `newonly`,
  `first`, `lastreceived`, `sequence` with `startsequence`, or `time` with
  an RFC 3339 `starttime`. Reopen a durable with default options to resume
  its saved position.
- **Pull limits** use `maxrequestbatch` for messages and `maxrequestbytes`
  for bytes per fetch. Go Cloud still returns one message per `Receive` call.

### If the connection drops

Go Cloud queues `Ack()` and `Nack()` in the background. Check errors from
`Receive` and `Shutdown`. The driver waits up to five seconds per request for
JetStream to confirm it. This is separate from the consumer's `ackwait`,
which controls when JetStream may redeliver an unacknowledged message.

When a replicated consumer loses its leader, keep the subscription open.
Go Cloud retries interrupted pull requests with backoff. A pending receive
can resume when quorum returns. A caller's deadline still bounds its own
`Receive` call. A confirmed deletion of the stream or consumer requires
reopening the subscription.

A missing confirmation leaves the outcome uncertain. JetStream may have
processed the ACK before the connection dropped. If the subscription reports
an acknowledgment error, shut it down and reopen the same durable. Handle
redeliveries idempotently.

## Using an existing NATS connection

If you manage the connection yourself, pass the result of `nc.JetStream()`
to `OpenTopic`, `OpenPullSubscription`, or `OpenPushSubscription`. See the
[Go examples](example_test.go) and [subscription options](natsjs_options.go).
Shut down topics and subscriptions before closing the connection. Shutting
down a subscription preserves its durable consumer.

### Native message headers

The driver URL-escapes Go Cloud metadata keys and values in NATS headers.
When publishing directly with NATS, use `url.QueryEscape` for header keys
and values that contain literal `+` or `%` characters. To inspect the raw
headers on receipt, use `msg.As(&native)` with `var native *nats.Msg`.

## Upgrading from v0.1.0

This revision requires Go 1.27. Earlier versions could replay retained
messages by default. To keep that behavior for new consumers, use
`startat=first` or `StartPositionFirst`. Existing durables keep their cursor.

## Testing

The tests run isolated JetStream servers on loopback with temporary storage.
They need no external server or NATS CLI.

```sh
go test -race -cover ./...
go test -v -run '^TestConformance(Pull|Push)$' ./...
go test -run '^$' -bench . -benchtime=1x ./...
```

Both modes run the complete Go Cloud driver conformance suite. The upstream
send and receive benchmarks run in pull mode with 10,000 messages per iteration.

### Failure and load tests

```sh
go test -race -v -count=1 -run '^(TestJetStreamCluster|TestAckInterruption)$' ./...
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
  ACK or NACK reaches the server, or after the server sends its ACK reply.
  A separate connection checks the durable consumer's actual progress.
- **Sustained traffic** uses eight senders and eight receivers per mode. It
  checks message IDs, metadata and the final broker acknowledgment state.
  The default is 4,000 messages per mode with a two-minute timeout per mode.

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
