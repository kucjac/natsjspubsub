# Publish concurrency comparison for v0.2.0

## What the setting controls

By default the driver passes a limit of 10 handlers and a batch size of one to Go
Cloud. Each handler waits for one JetStream publish acknowledgment.
One failure therefore affects one send. Concurrent callers may publish
out of order. Serial callers can wait for each success before proceeding.

In Go Cloud v0.50.0, [batcher.Options](https://pkg.go.dev/gocloud.dev/pubsub/batcher#Options)
provides `MaxHandlers`. The driver supplies those options to
[pubsub.NewTopic](https://pkg.go.dev/gocloud.dev/pubsub#NewTopic).
The public [Topic API](https://pkg.go.dev/gocloud.dev/pubsub#Topic) has
no setter for this limit. Set `TopicOptions.MaxPublishConcurrency` or
`maxpublishconcurrency` when opening the topic. Applications can restrict the number of callers
with a worker pool. Additional callers above the cap queue work on the topic.

## Results

All 50 trials passed. The table shows medians across five trials per
combination. Each latency column is the median of the five per-trial
percentiles for a complete `Topic.Send`, including queueing and acknowledgment.
See the [individual trials](publish-comparison.csv).

| Senders | Max handlers | Messages/s | p50 ms | p95 ms | p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 1 | 21,213 | 0.331 | 0.652 | 1.197 |
| 8 | 4 | 35,813 | 0.183 | 0.364 | 0.696 |
| 8 | 10 | 42,235 | 0.154 | 0.340 | 0.811 |
| 8 | 32 | 44,023 | 0.154 | 0.314 | 0.601 |
| 8 | 64 | 46,292 | 0.150 | 0.309 | 0.745 |
| 64 | 1 | 22,987 | 2.479 | 5.380 | 8.459 |
| 64 | 4 | 35,075 | 1.592 | 3.348 | 5.790 |
| 64 | 10 | 45,516 | 1.108 | 3.160 | 5.851 |
| 64 | 32 | 57,372 | 0.863 | 2.774 | 5.288 |
| 64 | 64 | 72,587 | 0.691 | 2.251 | 4.243 |

With eight synchronous senders, at most eight sends can be in flight.
Differences among limits of 10, 32 and 64 illustrate measurement noise.
With 64 senders, 32 handlers improved median throughput by 26% over 10.
A limit of 64 improved it by 59% and beat 10 in all five rounds. However,
the 64-handler trials ranged from 47,543 to 85,590 messages/s, and 32
handlers beat 64 in two rounds.

These results support keeping the default of 10 and offering an
opt-in per-topic limit for high fan-out publishers. Test against the
intended deployment before choosing a limit. The embedded memory stream
omits disk persistence, replication and remote network latency. Higher
concurrency also permits more simultaneous requests on the server.

## Reproduce

Run the [comparison](../publish_comparison_test.go) on a quiet machine,
separately from race and coverage instrumentation.

```sh
go test -tags=publishbench -run '^TestPublishComparison$' -v -count=1 -timeout=5m .
```

Local trials used Go 1.27.4, GOMAXPROCS 6, an Intel Core Ultra 7 265T,
Go Cloud v0.50.0, nats.go v1.56.0 and nats-server v2.15.4. Each trial
started a fresh embedded JetStream server and memory stream on loopback.
All senders shared one topic and connection. The comparison copied the
driver's batcher options and varied only the handler limit within each
sender group. The current benchmark sets the same limits through
`OpenTopic` and `TopicOptions.MaxPublishConcurrency`. The order rotated by one position per round.

After 256 sequential warmup publishes, each trial timed 50,000 synchronous
publishes of 256-byte payloads without metadata. Senders started together
and issued their next message after the previous call completed. The
throughput interval includes payload construction, callbacks and waiting
for the last send. It excludes setup, warmup, shutdown and subsequent
verification. Each trial checked the acknowledgment stream, duplicate
flag, contiguous unique sequences and final stored count. The regular
concurrency regression separately reads back every payload to verify
identity, serialized ordering and isolation of failed sends.
