// Package codec defines serialization/deserialization interfaces and implementations
// for the A2A over NATS transport layer.
package codec

import "fmt"

// Codec defines the serialization/deserialization interface.
type Codec interface {
	// Marshal serializes v into bytes.
	Marshal(v any) ([]byte, error)
	// Unmarshal deserializes data into v.
	Unmarshal(data []byte, v any) error
	// ContentType returns the MIME type for this codec.
	ContentType() string
}

// ParseCodec parses a string into a Codec.
// Valid values: "json" (default) and "pb" (or "protobuf").
func ParseCodec(name string) (Codec, error) {
	switch name {
	case "json", "":
		return NewJSONCodec(), nil
	case "pb", "protobuf":
		return NewA2AProtobufCodec(), nil
	default:
		return nil, fmt.Errorf("unknown codec: %q (valid: json, pb)", name)
	}
}
