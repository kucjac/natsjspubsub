// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub"
)

// TestJetStreamCluster exercises real replicated state, including a live Go Cloud
// subscription, rather than approximating a leader loss with a client reconnect.
func TestJetStreamCluster(t *testing.T) {
	if testing.Short() {
		t.Skip("three-node JetStream cluster")
	}
	for _, scenario := range []struct {
		name                         string
		push, stopStream, loseQuorum bool
	}{
		{name: "pull_stream_leader", stopStream: true},
		{name: "pull_consumer_leader"},
		{name: "push_consumer_leader", push: true},
		{name: "push_stream_leader", push: true, stopStream: true},
		{name: "pull_quorum_loss", loseQuorum: true},
		{name: "push_quorum_loss", push: true, loseQuorum: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			timeout := 45 * time.Second
			if scenario.loseQuorum {
				t.Parallel()
				// Allow Raft to step down and the Go Cloud retry backoff to elapse.
				timeout = 90 * time.Second
			}
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			var nodes []*server.Server
			var configs []*server.Options
			var addresses []string
			// Reserve a random bootstrap route port, then hand it to the first
			// server. JetStream requires a configured route at startup.
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			bootstrapPort := listener.Addr().(*net.TCPAddr).Port
			bootstrap, err := url.Parse("nats-route://" + listener.Addr().String())
			if err != nil {
				listener.Close()
				t.Fatal(err)
			}
			if err := listener.Close(); err != nil {
				t.Fatal(err)
			}
			routes := []*url.URL{bootstrap}
			for i := range 3 {
				opts := &server.Options{ServerName: fmt.Sprintf("node-%d", i), Host: "127.0.0.1", Port: -1,
					JetStream: true, StoreDir: t.TempDir(), NoLog: true, NoSigs: true,
					Cluster: server.ClusterOpts{Name: "test-cluster", Host: "127.0.0.1", Port: -1}, Routes: routes}
				if i == 0 {
					opts.Cluster.Port = bootstrapPort
				}
				configs = append(configs, opts.Clone())
				node := startClusterNode(t, opts)
				nodes = append(nodes, node)
				addresses = append(addresses, node.ClientURL())
				route, err := url.Parse("nats-route://" + node.ClusterAddr().String())
				if err != nil {
					t.Fatal(err)
				}
				if i != 0 {
					routes = append(routes, route)
				}
			}
			connOpts := []nats.Option{nats.Timeout(time.Second), nats.ReconnectWait(20 * time.Millisecond), nats.MaxReconnects(-1)}
			if scenario.loseQuorum {
				// Keep the client connected to node 0 to isolate quorum loss from reconnects.
				connOpts = append(connOpts, nats.DontRandomize())
			}
			nc, err := nats.Connect(strings.Join(addresses, ","), connOpts...)
			if err != nil {
				t.Fatal(err)
			}
			defer nc.Close()
			modern, err := jetstream.New(nc)
			if err != nil {
				t.Fatal(err)
			}
			clusterEventually(t, ctx, "three routed nodes", func() bool {
				for _, node := range nodes {
					if node.NumRoutes() < 2 {
						return false
					}
				}
				return true
			})
			const stream, durable = "events", "reader"
			clusterEventually(t, ctx, "R3 file stream creation", func() bool {
				requestCtx, requestCancel := context.WithTimeout(ctx, 500*time.Millisecond)
				defer requestCancel()
				_, err := modern.CreateStream(requestCtx, jetstream.StreamConfig{Name: stream, Subjects: []string{stream}, Storage: jetstream.FileStorage, Replicas: 3})
				return err == nil
			})
			// Each management observation retains the original bounded request
			// timeout, including during quorum loss. Lookup returns fresh info.
			streamInfo := func() (*jetstream.StreamInfo, error) {
				requestCtx, requestCancel := context.WithTimeout(ctx, 500*time.Millisecond)
				defer requestCancel()
				observed, err := modern.Stream(requestCtx, stream)
				if err != nil {
					return nil, err
				}
				return observed.CachedInfo(), nil
			}
			consumerInfo := func() (*jetstream.ConsumerInfo, error) {
				requestCtx, requestCancel := context.WithTimeout(ctx, 500*time.Millisecond)
				defer requestCancel()
				if scenario.push {
					observed, err := modern.PushConsumer(requestCtx, stream, durable)
					if err != nil {
						return nil, err
					}
					return observed.CachedInfo(), nil
				}
				observed, err := modern.Consumer(requestCtx, stream, durable)
				if err != nil {
					return nil, err
				}
				return observed.CachedInfo(), nil
			}
			var sub *pubsub.Subscription
			opts := &SubscriptionOptions{DurableName: durable, AckWait: 2 * time.Second}
			if scenario.loseQuorum {
				// Keep the first delivery pending beyond the Raft step-down interval,
				// so a copy queued before isolation cannot masquerade as recovery.
				opts.AckWait = 30 * time.Second
			}
			if scenario.push {
				sub, err = OpenPushSubscription(modern, stream, opts)
			} else {
				sub, err = OpenPullSubscription(modern, stream, durable, opts)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer shutdownCancel()
				if err := sub.Shutdown(shutdownCtx); err != nil {
					t.Error(err)
				}
			}()
			var si *jetstream.StreamInfo
			var ci *jetstream.ConsumerInfo
			clusterEventually(t, ctx, "stream and consumer R3 quorum", func() bool {
				si, err = streamInfo()
				if err != nil {
					return false
				}
				ci, err = consumerInfo()
				if err != nil {
					return false
				}
				return si.Config.Storage == jetstream.FileStorage && si.Config.Replicas == 3 && clusterCurrent(si.Cluster, "", 3) && clusterCurrent(ci.Cluster, "", 3)
			})
			topic, err := OpenTopic(modern, stream, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer topic.Shutdown(ctx)
			publish := func(body string) {
				t.Helper()
				if err := topic.Send(ctx, &pubsub.Message{Body: []byte(body)}); err != nil {
					t.Fatal(err)
				}
			}
			receive := func(want string) *pubsub.Message {
				t.Helper()
				msg, err := sub.Receive(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if string(msg.Body) != want {
					t.Fatalf("received %q, want %q", msg.Body, want)
				}
				return msg
			}
			publish("acked")
			receive("acked").Ack()
			clusterEventually(t, ctx, "first ack replicated", func() bool {
				ci, err = consumerInfo()
				return err == nil && ci.AckFloor.Stream == 1 && ci.NumAckPending == 0
			})
			publish("unacked")
			pending := receive("unacked")
			var native jetstream.Msg
			if !pending.As(&native) {
				t.Fatal("native message unavailable")
			}
			original, err := native.Metadata()
			if err != nil {
				t.Fatal(err)
			}
			clusterEventually(t, ctx, "unacked delivery replicated", func() bool {
				ci, err = consumerInfo()
				return err == nil && ci.Delivered.Stream == 2 && ci.NumAckPending == 1 && clusterCurrent(ci.Cluster, "", 3)
			})
			si, err = streamInfo()
			if err != nil {
				t.Fatal(err)
			}
			// Keep a Receive in flight while the leader steps down.
			type delivery struct {
				msg *pubsub.Message
				err error
			}
			next := make(chan delivery, 1)
			go func() {
				m, err := sub.Receive(ctx)
				next <- delivery{m, err}
			}()
			if !scenario.push {
				clusterEventually(t, ctx, "pull request registered before failover", func() bool {
					info, err := consumerInfo()
					return err == nil && info.NumWaiting > 0
				})
			}
			var victim string
			if scenario.loseQuorum {
				victim = nodes[2].Name()
				if nc.ConnectedServerName() != nodes[0].Name() {
					t.Fatal("client not connected to survivor")
				}
				for _, node := range nodes[1:] {
					node.Shutdown()
					node.WaitForShutdown()
				}
				survivor := nodes[0]
				clusterEventually(t, ctx, "isolated node relinquishing leadership", func() bool {
					return survivor.NumRoutes() == 0 && !survivor.JetStreamIsLeader() &&
						!survivor.JetStreamIsStreamLeader(server.DEFAULT_GLOBAL_ACCOUNT, stream) &&
						!survivor.JetStreamIsConsumerLeader(server.DEFAULT_GLOBAL_ACCOUNT, stream, durable)
				})
				// Core NATS should remain responsive, but JetStream cannot provide a
				// quorum-backed consumer with a leader on this isolated node.
				if err := nc.FlushTimeout(time.Second); err != nil {
					t.Fatal(err)
				}
				if isolated, err := consumerInfo(); err == nil && isolated.Cluster != nil && isolated.Cluster.Leader != "" {
					t.Fatalf("isolated consumer still reports leader %s", isolated.Cluster.Leader)
				}
				select {
				case result := <-next:
					t.Fatalf("receive ended without quorum: msg=%v err=%v", result.msg, result.err)
				case <-time.After(4 * noMessagesPollDuration):
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				t.Logf("restoring %s from its original file store; %s remains offline", configs[1].ServerName, victim)
				nodes[1] = startClusterNode(t, configs[1])
			} else {
				victim = ci.Cluster.Leader
				if scenario.stopStream {
					victim = si.Cluster.Leader
				}
				t.Logf("stopping %s (stream leader %s, consumer leader %s)", victim, si.Cluster.Leader, ci.Cluster.Leader)
				stopped := false
				for _, node := range nodes {
					if node.Name() == victim {
						node.Shutdown()
						node.WaitForShutdown()
						stopped = true
						break
					}
				}
				if !stopped {
					t.Fatalf("unknown leader %q", victim)
				}
			}
			clusterEventually(t, ctx, "surviving stream and consumer quorum", func() bool {
				si, err = streamInfo()
				if err != nil {
					return false
				}
				ci, err = consumerInfo()
				if err != nil {
					return false
				}
				return clusterCurrent(si.Cluster, victim, 2) && clusterCurrent(ci.Cluster, victim, 2) && ci.AckFloor.Stream == 1 && ci.NumAckPending == 1
			})
			delivered := <-next
			if delivered.err != nil {
				t.Fatalf("receive across failover: %v", delivered.err)
			}
			redelivered := delivered.msg
			if string(redelivered.Body) != "unacked" {
				t.Fatalf("unexpected redelivery: %q", redelivered.Body)
			}
			if !redelivered.As(&native) {
				t.Fatal("redelivery native message unavailable")
			}
			metadata, err := native.Metadata()
			if err != nil {
				t.Fatal(err)
			}
			if metadata.Sequence.Stream != original.Sequence.Stream || metadata.NumDelivered < 2 {
				t.Fatalf("not the same redelivered message: %+v", metadata)
			}
			redelivered.Ack()
			clusterEventually(t, ctx, "redelivery ack committed after failover", func() bool {
				ci, err = consumerInfo()
				return err == nil && ci.AckFloor.Stream == 2 && ci.NumAckPending == 0
			})
			// Release the original Go Cloud message only after the redelivery ack
			// is confirmed; this duplicate ack cannot establish the assertion above.
			pending.Ack()
			publish("after failover")
			// A slow election can queue extra copies of the pending message.
			for {
				msg, err := sub.Receive(ctx)
				if err != nil {
					t.Fatal(err)
				}
				msg.Ack()
				if string(msg.Body) == "after failover" {
					break
				}
				if string(msg.Body) != "unacked" || !msg.As(&native) {
					t.Fatalf("unexpected message after failover: %q", msg.Body)
				}
				copyMeta, err := native.Metadata()
				if err != nil || copyMeta.Sequence.Stream != original.Sequence.Stream || copyMeta.NumDelivered <= metadata.NumDelivered {
					t.Fatalf("unexpected duplicate after failover: %+v, %v", copyMeta, err)
				}
			}
			clusterEventually(t, ctx, "final ack and replicated stream state", func() bool {
				ci, err = consumerInfo()
				if err != nil {
					return false
				}
				si, err = streamInfo()
				return err == nil && si.State.Msgs == 3 && ci.AckFloor.Stream == 3 && ci.NumAckPending == 0 && ci.NumPending == 0
			})
			if scenario.loseQuorum {
				if nc.Stats().Reconnects != 0 {
					t.Fatal("client reconnected during isolated quorum test")
				}
				// Rejoin the last replica only after verifying progress with two nodes.
				configs[2].Routes = configs[1].Routes // Bootstrap through the surviving node.
				nodes[2] = startClusterNode(t, configs[2])
				clusterEventually(t, ctx, "all three stream and consumer replicas current", func() bool {
					si, err := streamInfo()
					if err != nil || !clusterCurrent(si.Cluster, "", 3) {
						return false
					}
					ci, err := consumerInfo()
					return err == nil && clusterCurrent(ci.Cluster, "", 3) && ci.AckFloor.Stream == 3 && ci.NumAckPending == 0
				})
			}
		})
	}
}

func startClusterNode(t *testing.T, opts *server.Options) *server.Server {
	t.Helper()
	node, err := server.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { node.Shutdown(); node.WaitForShutdown() })
	go node.Start()
	if !node.ReadyForConnections(5 * time.Second) {
		t.Fatalf("node %s did not start", opts.ServerName)
	}
	return node
}

// A current leader plus current replicas must form the requested quorum. A
// stopped peer can remain in the configured R3 group, but cannot count as live.
func clusterCurrent(info *jetstream.ClusterInfo, stopped string, want int) bool {
	if info == nil || info.Leader == "" || info.Leader == stopped || len(info.Replicas) != 2 {
		return false
	}
	live := 1
	for _, peer := range info.Replicas {
		if peer.Name != stopped && peer.Current && !peer.Offline {
			live++
		}
	}
	return live >= want
}

func clusterEventually(t *testing.T, ctx context.Context, description string, condition func() bool) {
	t.Helper()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if condition() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", description, ctx.Err())
		case <-ticker.C:
		}
	}
}
