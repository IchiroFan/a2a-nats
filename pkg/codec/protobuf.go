// Package codec provides serialization/deserialization for A2A message payloads.
package codec

import (
	"fmt"

	"github.com/IchiroFan/a2a-nats/pkg/a2anats"
	"google.golang.org/protobuf/proto"
)

// Compile-time interface check.
var _ Codec = (*ProtobufCodec)(nil)

// ProtobufCodec implements Codec using Protocol Buffers.
// Values passed to Marshal/Unmarshal must implement proto.Message.
type ProtobufCodec struct{}

// NewProtobufCodec creates a new ProtobufCodec.
func NewProtobufCodec() *ProtobufCodec {
	return &ProtobufCodec{}
}

// Marshal serializes v into protobuf bytes.
// v must implement proto.Message.
// Returns an empty byte slice if v is a nil proto.Message.
func (c *ProtobufCodec) Marshal(v any) ([]byte, error) {
	msg, ok := v.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("protobuf codec: value does not implement proto.Message (type: %T)", v)
	}
	return proto.Marshal(msg)
}

// Unmarshal deserializes protobuf data into v.
// v must implement proto.Message.
func (c *ProtobufCodec) Unmarshal(data []byte, v any) error {
	msg, ok := v.(proto.Message)
	if !ok {
		return fmt.Errorf("protobuf codec: value does not implement proto.Message (type: %T)", v)
	}
	return proto.Unmarshal(data, msg)
}

// ContentType returns the MIME type for protobuf.
func (c *ProtobufCodec) ContentType() string {
	return a2anats.ContentTypeA2AProtobuf
}
