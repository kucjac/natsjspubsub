// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"context"
	"errors"
	"maps"
	"net/url"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"gocloud.dev/gcerrors"
	"gocloud.dev/pubsub"
)

func TestMetadataURL(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	subject := t.Name()
	opener := URLOpener{
		JetStream:           h.modern,
		TopicOptions:        TopicOptions{MetadataEncoding: MetadataEncodingNative},
		SubscriptionOptions: SubscriptionOptions{MetadataEncoding: MetadataEncodingLegacy},
	}
	for _, tc := range []struct{ query, wire, marker, received string }{
		{"", "a+b", "", "a b"},
		{"metadataencoding=auto", "a%2Bb", "query-v1", "a+b"},
		{"MetadataEncoding=NATIVE", "a+b", "", "a+b"},
		{"metadataencoding=legacy", "a%2Bb", "", "a+b"},
		{"", "a+b", "", "a b"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			u := &url.URL{Host: subject, RawQuery: tc.query}
			sub, err := opener.OpenSubscriptionURL(ctx, u)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Shutdown(ctx)
			topic, err := opener.OpenTopicURL(ctx, u)
			if err != nil {
				t.Fatal(err)
			}
			defer topic.Shutdown(ctx)
			var wire nats.Header
			err = topic.Send(ctx, &pubsub.Message{Metadata: map[string]string{"Label": "a+b"}, BeforeSend: func(as func(any) bool) error {
				var m *nats.Msg
				if !as(&m) {
					return errors.New("missing native message")
				}
				wire = m.Header
				return nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			got, err := sub.Receive(ctx)
			if err != nil {
				t.Fatal(err)
			}
			got.Ack()
			if wire.Get("Label") != tc.wire || wire.Get("Gocloud-Metadata-Encoding") != tc.marker || got.Metadata["Label"] != tc.received {
				t.Fatalf("wire=%v, received=%v", wire, got.Metadata)
			}
		})
	}
}

func TestInvalidMetadataEncoding(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	opener := URLOpener{JetStream: h.modern}
	for _, q := range []string{"metadataencoding=other", "metadataencoding=", "metadataencoding=%zz", "metadataencoding=auto&metadataencoding=legacy", "metadataencoding=native&MetadataEncoding=auto"} {
		u := &url.URL{Host: t.Name(), RawQuery: q}
		if topic, err := opener.OpenTopicURL(t.Context(), u); err == nil {
			topic.Shutdown(t.Context())
			t.Errorf("accepted topic %q", q)
		}
		if sub, err := opener.OpenSubscriptionURL(t.Context(), u); err == nil {
			sub.Shutdown(t.Context())
			t.Errorf("accepted subscription %q", q)
		}
	}
	if topic, err := OpenTopic(h.modern, t.Name(), &TopicOptions{MetadataEncoding: "unknown"}); err == nil {
		topic.Shutdown(t.Context())
		t.Error("accepted invalid topic encoding")
	}
	opts := &SubscriptionOptions{MetadataEncoding: "unknown"}
	if opts.Validate() == nil {
		t.Error("accepted invalid subscription encoding")
	}
	for _, mode := range []SubscriptionMode{SubscriptionModePull, SubscriptionModePush} {
		opts.Mode = mode
		if sub, err := openSubscription(h.modern, t.Name(), opts); err == nil {
			sub.Close()
			t.Errorf("accepted invalid %v encoding", mode)
		}
	}
}

func TestMetadataValidation(t *testing.T) {
	h := startHarness(t, SubscriptionModePull)
	for _, tc := range []struct {
		mode       MetadataEncoding
		key, value string
	}{
		{MetadataEncodingNative, "", "empty"},
		{MetadataEncodingNative, "not valid", "v"},
		{MetadataEncodingNative, "not:valid", "v"},
		{MetadataEncodingNative, "a/b", "v"},
		{MetadataEncodingNative, "東京", "v"},
		{MetadataEncodingNative, "key", "a\rb"},
		{MetadataEncodingNative, "key", "a\nb"},
		{MetadataEncodingNative, "key", " leading"},
		{MetadataEncodingNative, "key", "trailing\t"},
		{MetadataEncodingAuto, "Gocloud-Metadata-Encoding", "query-v1"},
		{MetadataEncodingLegacy, "gocloud-metadata-encoding", "v"},
		{MetadataEncodingNative, "Gocloud-Metadata-Encoding", "other"},
		{MetadataEncodingAuto, "Nats-Msg-Id", "changed\nvalue"},
	} {
		topic, err := OpenTopic(h.modern, t.Name(), &TopicOptions{MetadataEncoding: tc.mode})
		if err != nil {
			t.Fatal(err)
		}
		err = topic.Send(t.Context(), &pubsub.Message{Metadata: map[string]string{tc.key: tc.value}})
		if gcerrors.Code(err) != gcerrors.InvalidArgument {
			t.Errorf("%q %q=%q: got %v, want InvalidArgument", tc.mode, tc.key, tc.value, err)
		}
		topic.Shutdown(t.Context())
	}
	info, err := h.stream.Info(t.Context())
	if err != nil || info.State.Msgs != 0 {
		t.Fatalf("invalid message published: %v, %v", info, err)
	}
}

func TestDecodeMetadata(t *testing.T) {
	const marker = "Gocloud-Metadata-Encoding"
	for _, tc := range []struct {
		name    string
		mode    MetadataEncoding
		headers nats.Header
		want    map[string]string
	}{
		{"empty", MetadataEncodingAuto, nil, nil},
		{"unknown marker", MetadataEncodingAuto, nats.Header{marker: {"future"}, "X": {"C++"}}, map[string]string{marker: "future", "X": "C++"}},
		{"ambiguous marker", MetadataEncodingAuto, nats.Header{marker: {"query-v1", "other"}, "X": {"C++"}}, map[string]string{marker: "query-v1", "X": "C++"}},
		{"legacy malformed", MetadataEncodingLegacy, nats.Header{"bad%": {"100%"}, "Empty": {}}, map[string]string{"bad%": "100%", "Empty": ""}},
		{"literal wins", MetadataEncodingLegacy, nats.Header{"A%42": {"encoded"}, "AB": {"literal"}}, map[string]string{"AB": "literal"}},
		{"encoded tie", MetadataEncodingAuto, nats.Header{marker: {"query-v1"}, "%41B": {"first"}, "A%42": {"last"}}, map[string]string{"AB": "first"}},
		{"control", MetadataEncodingAuto, nats.Header{marker: {"query-v1"}, "Nats-Msg-Id": {"a+b%20"}, "Label": {"a+b"}}, map[string]string{"Nats-Msg-Id": "a+b%20", "Label": "a b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for range 20 {
				if got := decodeMetadata(tc.headers, tc.mode); !maps.Equal(got, tc.want) {
					t.Fatalf("got %#v want %#v", got, tc.want)
				}
			}
		})
	}
}

func TestMetadataRoundTrip(t *testing.T) {
	for _, mode := range []MetadataEncoding{MetadataEncodingAuto, MetadataEncodingNative, MetadataEncodingLegacy} {
		for _, tc := range []struct {
			name     string
			metadata map[string]string
		}{
			{"none", nil}, {"empty", map[string]string{}},
			{"control", map[string]string{"Nats-Msg-Id": "id+%20", "Trace": "a+b%20"}},
			{"overlapping escapes", map[string]string{"A+B": "literal", "A B": "space", "A%2BB": "percent"}},
		} {
			if mode == MetadataEncodingNative && tc.name == "overlapping escapes" {
				continue
			}
			t.Run(string(mode)+"/"+tc.name, func(t *testing.T) {
				headers, err := encodeMetadata(tc.metadata, mode)
				if err != nil {
					t.Fatal(err)
				}
				if len(tc.metadata) == 0 && len(headers) != 0 {
					t.Errorf("unexpected headers %v", headers)
				}
				if headers.Get("Nats-Msg-Id") != tc.metadata["Nats-Msg-Id"] {
					t.Errorf("control header changed: %v", headers)
				}
				if got := decodeMetadata(headers, mode); !maps.Equal(got, tc.metadata) {
					t.Fatalf("got %v, want %v", got, tc.metadata)
				}
			})
		}
	}
}
