package natsserver

import (
	"encoding/json"
	"fmt"

	"github.com/IchiroFan/a2a-nats/pkg/codec"
)

// operationInfo captures the method name extracted from a JSON-RPC-like body,
// used as a fallback when the Nats-Operation header is not set.
type operationInfo struct {
	Method string `json:"method"`
}

// parseOperation is a JSON-specific fallback to detect the operation from the
// message body. It is only used when the Nats-Operation header is absent.
// Returns the operation name and the raw body; for Protobuf codec, this will
// fail and the caller should rely solely on the header.
func parseOperation(data []byte) (string, []byte, error) {
	var op operationInfo
	if err := json.Unmarshal(data, &op); err == nil && op.Method != "" {
		return op.Method, data, nil
	}
	// If no method field, treat the entire body as a raw request
	return "SendMessage", data, nil
}

// decodeBody unmarshals data into v using the provided codec.
func decodeBody(data []byte, v any, c codec.Codec) error {
	return c.Unmarshal(data, v)
}

// encodeBody marshals v using the provided codec.
func encodeBody(v any, c codec.Codec) ([]byte, error) {
	data, err := c.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("encode: %w", err)
	}
	return data, nil
}
