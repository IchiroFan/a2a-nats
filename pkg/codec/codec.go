// Package codec defines serialization/deserialization interfaces and implementations
// for the A2A over NATS transport layer.
package codec

// Codec defines the serialization/deserialization interface.
type Codec interface {
	// Marshal serializes v into bytes.
	Marshal(v any) ([]byte, error)
	// Unmarshal deserializes data into v.
	Unmarshal(data []byte, v any) error
	// ContentType returns the MIME type for this codec.
	ContentType() string
}
