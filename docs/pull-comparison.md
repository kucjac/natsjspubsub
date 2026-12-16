# Pull receive comparison for v0.2.0

The driver now uses modern `Messages` for ordinary pull subscriptions.
The legacy `FetchBatch` and `Fetch` baselines live in [pull_comparison_test.go](../pull_comparison_test.go)
behind the `pullbench` build tag.
[Trial results](pull-comparison.csv) contain the individual runs.

## Reproduce

```sh
go test -tags=pullbench -run '^TestPullComparison$' -v -count=1 -timeout=5m .
```

Use a quiet machine. Run the race detector separately for correctness.
Local measurements used Go 1.27.4, nats.go v1.56.0, nats-server v2.15.4
and Go Cloud v0.50.0 on an Intel Core Ultra 7 265T, over loopback.
Each invocation starts an embedded JetStream server. Trials use separate
memory streams, durable consumers, 256-byte messages without headers, and
a dedicated subscriber connection. Client order rotates over three rounds.
All 72 trials ran in one invocation. Other local activity can affect timings.

All clients use Go Cloud `Receive`, the same batch limit and a single receive
handler. The baseline drains `FetchBatch`. The second path uses synchronous
`Fetch`. The iterator lets `Messages` prefetch up to the configured limit and
returns one message per iterator call. Each uses the same 250 ms poll bound.
The driver confirms each ACK with `AckSync` or `DoubleAck`. Every traffic trial
checks for missing or duplicate IDs and verifies the final JetStream ACK floor,
zero pending messages and zero unconfirmed deliveries after shutdown.

## Delivery latency

Median of three per-run percentiles in milliseconds, with a limit of eight.
Each cell shows p50 / p95 / p99. For the sparse case, p95 and p99 both
represent the slowest message in each 16-message run.

| Workload | FetchBatch | Fetch | Messages |
| --- | ---: | ---: | ---: |
| Sparse | 215.598 / 226.456 / 226.456 | 0.214 / 0.422 / 0.422 | 0.203 / 0.541 / 0.541 |
| Bursts | 215.353 / 217.849 / 227.146 | 0.615 / 0.887 / 1.025 | 0.508 / 0.719 / 0.756 |
| Paced | 30.335 / 70.309 / 71.031 | 0.210 / 0.322 / 0.364 | 0.205 / 0.324 / 0.351 |

Sparse and burst trials send 16 groups of one or five messages, waiting
10 ms after receiving each group before publishing the next. Latency starts
before publishing the group and includes synchronous publishing. The paced
producer publishes 120 messages at 10 ms intervals independently of the
receiver. Each timestamp starts just before that message's publish.

## Backlog throughput

Median confirmed messages per second. Timing starts after preloading and
opening the subscription and includes receiving, queuing ACKs, flushing
confirmations and closing the subscription. Four workers share one subscription.

| Messages / workers / limit | FetchBatch | Fetch | Messages |
| --- | ---: | ---: | ---: |
| 4,000 / 1 / 1 | 15,566 | 15,237 | 14,427 |
| 4,000 / 1 / 8 | 9,742 | 16,643 | 15,446 |
| 4,000 / 4 / 8 | 8,568 | 17,626 | 15,962 |
| 32,000 / 1 / 8 | 15,680 | 19,239 | 16,093 |

The CSV also gives the rate before shutdown in `receive`, the rate including
shutdown in `confirmed`, and process-wide allocations and allocated bytes per
message in `allocs` and `bytes`. These include the embedded broker and Go Cloud.
At 4,000 messages with one worker and limit eight, the median allocations per
message were 115.5, 114.5 and 151.7 respectively. With limit one the counts were
183.3, 176.3 and 161.2.

In the first second of a fresh idle receive, the subscriber sent 5, 4 and 2
outbound messages respectively (CSV `outbound`). This includes initial demand
and the driver's first idle consumer health check. It does not establish a
steady-state network rate.

## Interpretation

Both alternatives address the observed partial-batch delay. A final partial
fetch can disproportionately affect short backlog runs. Go Cloud adapts the
requested count, so the configured limit is an upper bound. Three local runs
are insufficient to rank small throughput differences across deployments.

The v0.2.0 production driver uses the modern JetStream client for both delivery
modes. This comparison exercises its normal iterator path. It excludes the
bounded fetch fallback for byte ceilings and subsecond expiry limits, as well
as push delivery, metadata handling, failures, failover and WAN performance.
