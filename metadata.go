// SPDX-License-Identifier: Apache-2.0

package natsjspubsub

import (
	"fmt"
	"maps"
	"net/textproto"
	"net/url"
	"slices"
	"strings"

	"github.com/nats-io/nats.go"
)

const (
	encodingHeader = "Gocloud-Metadata-Encoding"
	queryEncoding  = "query-v1"
)

func (e MetadataEncoding) validate() error {
	switch e {
	case MetadataEncodingAuto, MetadataEncodingNative, MetadataEncodingLegacy:
		return nil
	default:
		return fmt.Errorf("natsjspubsub: unsupported metadata encoding %q", e)
	}
}

func parseMetadataEncoding(value string) (MetadataEncoding, error) {
	switch strings.ToLower(value) {
	case "auto":
		return MetadataEncodingAuto, nil
	case "native":
		return MetadataEncodingNative, nil
	case "legacy":
		return MetadataEncodingLegacy, nil
	default:
		return "", fmt.Errorf("natsjspubsub: unsupported metadataencoding %q", value)
	}
}

// NATS interprets these headers itself, including message IDs and publish
// expectations. Their wire values must not change with the metadata mode.
func isNATSHeader(key string) bool {
	return len(key) >= 5 && strings.EqualFold(key[:5], "Nats-")
}

func encodeMetadata(metadata map[string]string, mode MetadataEncoding) (nats.Header, error) {
	if metadata == nil {
		return nil, nil
	}
	headers := make(nats.Header, len(metadata)+1)
	if mode == MetadataEncodingAuto && len(metadata) > 0 {
		headers.Set(encodingHeader, queryEncoding)
	}
	for key, value := range metadata {
		if strings.EqualFold(key, encodingHeader) {
			return nil, fmt.Errorf("%w: reserved metadata key %q", nats.ErrInvalidMsg, key)
		}
		if mode != MetadataEncodingNative && !isNATSHeader(key) {
			key, value = url.QueryEscape(key), url.QueryEscape(value)
		} else if strings.ContainsAny(value, "\r\n") || textproto.TrimString(value) != value {
			// nats.go rejects invalid keys but silently normalizes these values.
			return nil, fmt.Errorf("%w: NATS would modify the value of header %q", nats.ErrInvalidMsg, key)
		}
		headers.Set(key, value)
	}
	return headers, nil
}

func decodeMetadata(headers nats.Header, mode MetadataEncoding) map[string]string {
	if len(headers) == 0 {
		return nil
	}
	marker := headers[encodingHeader]
	marked := len(marker) == 1 && marker[0] == queryEncoding
	decode := mode == MetadataEncodingLegacy || mode == MetadataEncodingAuto && marked
	result := make(map[string]string, len(headers))
	keys := maps.Keys(headers)
	if decode && len(headers) > 1 {
		// Process escaped aliases in a stable order. Literal keys always win.
		keys = slices.Values(slices.Sorted(keys))
	}
	for key := range keys {
		values := headers[key]
		var value string
		if len(values) > 0 {
			value = values[0]
		}
		if !decode || isNATSHeader(key) {
			result[key] = value
			continue
		}
		if key == encodingHeader && marked {
			continue
		}
		decoded := decodeHeader(key)
		if decoded != key {
			if _, ok := result[decoded]; ok {
				continue
			}
		}
		result[decoded] = decodeHeader(value)
	}
	return result
}

// Native NATS publishers may include literal percent signs in their headers.
// A header outside the driver's escaping convention must not stop delivery.
func decodeHeader(value string) string {
	decoded, err := url.QueryUnescape(value)
	if err != nil {
		return value
	}
	return decoded
}
