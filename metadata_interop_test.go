// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gocloud.dev/pubsub"
)

func TestMetadataEncodingInterop(t *testing.T) {
	encodings := []struct {
		name     string
		encoding MetadataEncoding
	}{
		{"auto", MetadataEncodingAuto}, {"native", MetadataEncodingNative}, {"legacy", MetadataEncodingLegacy},
	}
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		for _, sender := range encodings {
			for _, receiver := range encodings {
				t.Run(mode.String()+"/"+sender.name+"/"+receiver.name, func(t *testing.T) {
					h := startHarness(t, mode)
					subject := streamTopicNameReplacer.Replace(t.Name())
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					opts := &SubscriptionOptions{MetadataEncoding: receiver.encoding}
					var sub *pubsub.Subscription
					var err error
					if mode == SubscriptionModePull {
						sub, err = OpenPullSubscription(h.modern, subject, "", opts)
					} else {
						sub, err = OpenPushSubscription(h.modern, subject, opts)
					}
					if err != nil {
						t.Fatal(err)
					}
					defer sub.Shutdown(ctx)
					topic, err := OpenTopic(h.modern, subject, &TopicOptions{MetadataEncoding: sender.encoding})
					if err != nil {
						t.Fatal(err)
					}
					defer topic.Shutdown(ctx)
					if err := topic.Send(ctx, &pubsub.Message{Body: []byte("payload"), Metadata: map[string]string{"a+b%20c": "x+y%2Bz"}}); err != nil {
						t.Fatal(err)
					}
					msg, err := sub.Receive(ctx)
					if err != nil {
						t.Fatal(err)
					}
					msg.Ack()
					want := map[string]string{"a+b%20c": "x+y%2Bz"}
					switch {
					case sender.encoding == MetadataEncodingNative && receiver.encoding == MetadataEncodingLegacy:
						want = map[string]string{"a b c": "x y+z"}
					case sender.encoding != MetadataEncodingNative && receiver.encoding == MetadataEncodingNative,
						sender.encoding == MetadataEncodingLegacy && receiver.encoding == MetadataEncodingAuto:
						want = map[string]string{"a%2Bb%2520c": "x%2By%252Bz"}
					}
					if sender.encoding == MetadataEncodingAuto && receiver.encoding == MetadataEncodingNative {
						want["Gocloud-Metadata-Encoding"] = "query-v1"
					}
					if !reflect.DeepEqual(msg.Metadata, want) {
						t.Errorf("metadata = %#v, want %#v", msg.Metadata, want)
					}
					if string(msg.Body) != "payload" {
						t.Errorf("body = %q", msg.Body)
					}
				})
			}
		}
	}
}

func TestMetadataExternalPublisherAuto(t *testing.T) {
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		t.Run(mode.String(), func(t *testing.T) {
			h := startHarness(t, mode)
			subject := streamTopicNameReplacer.Replace(t.Name())
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var sub *pubsub.Subscription
			var err error
			if mode == SubscriptionModePull {
				sub, err = OpenPullSubscription(h.modern, subject, "", nil)
			} else {
				sub, err = OpenPushSubscription(h.modern, subject, nil)
			}
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Shutdown(ctx)
			headers := nats.Header{"a+b%20c": {"literal+%20%2B", "second+%25"}, "Percent": {"100%"}}
			if _, err := h.modern.PublishMsg(ctx, &nats.Msg{Subject: subject, Header: headers, Data: []byte("external")}); err != nil {
				t.Fatal(err)
			}
			msg, err := sub.Receive(ctx)
			if err != nil {
				t.Fatal(err)
			}
			msg.Ack()
			want := map[string]string{"a+b%20c": "literal+%20%2B", "Percent": "100%"}
			if !reflect.DeepEqual(msg.Metadata, want) {
				t.Errorf("metadata = %#v, want %#v", msg.Metadata, want)
			}
			var native jetstream.Msg
			if !msg.As(&native) {
				t.Fatal("missing native message")
			}
			if !reflect.DeepEqual(native.Headers(), headers) {
				t.Errorf("native headers = %#v, want %#v", native.Headers(), headers)
			}
		})
	}
}

func TestMetadataNativeTopicToNATSSubscriber(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	subject := streamTopicNameReplacer.Replace(t.Name())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	sub, err := h.nc.SubscribeSync(subject)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	if err := h.nc.Flush(); err != nil {
		t.Fatal(err)
	}
	topic, err := OpenTopic(h.modern, subject, &TopicOptions{MetadataEncoding: MetadataEncodingNative})
	if err != nil {
		t.Fatal(err)
	}
	defer topic.Shutdown(ctx)
	metadata := map[string]string{"a+b%20c": "literal+%20%2B", "Percent": "100%"}
	if err := topic.Send(ctx, &pubsub.Message{Metadata: metadata}); err != nil {
		t.Fatal(err)
	}
	msg, err := sub.NextMsgWithContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := nats.Header{"a+b%20c": {"literal+%20%2B"}, "Percent": {"100%"}}
	if !reflect.DeepEqual(msg.Header, want) {
		t.Errorf("headers = %#v, want %#v", msg.Header, want)
	}
}
