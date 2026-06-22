package codec

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestProtobufCodec_MarshalUnmarshal(t *testing.T) {
	c := NewProtobufCodec()

	original := &timestamppb.Timestamp{
		Seconds: 1234567890,
		Nanos:   123456789,
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded timestamppb.Timestamp
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}

	if !proto.Equal(original, &decoded) {
		t.Errorf("Unmarshal() = %+v, want %+v", &decoded, original)
	}
}

func TestProtobufCodec_ContentType(t *testing.T) {
	c := NewProtobufCodec()
	if ct := c.ContentType(); ct != "application/a2a+protobuf" {
		t.Errorf("ContentType() = %q, want %q", ct, "application/a2a+protobuf")
	}
}

func TestProtobufCodec_Marshal_NonProtoMessage(t *testing.T) {
	c := NewProtobufCodec()

	// A plain struct without proto.Message should fail.
	type testStruct struct {
		Name string
	}

	_, err := c.Marshal(testStruct{Name: "hello"})
	if err == nil {
		t.Fatal("Marshal() expected error for non-proto.Message type, got nil")
	}
}

func TestProtobufCodec_Unmarshal_NonProtoMessage(t *testing.T) {
	c := NewProtobufCodec()

	var s string
	err := c.Unmarshal([]byte{0x01}, &s)
	if err == nil {
		t.Fatal("Unmarshal() expected error for non-proto.Message type, got nil")
	}
}

func TestProtobufCodec_InterfaceType(t *testing.T) {
	// Verify ProtobufCodec implements Codec.
	var c Codec = NewProtobufCodec()
	if c == nil {
		t.Fatal("ProtobufCodec should implement Codec interface")
	}
}

func TestProtobufCodec_RoundTrip_WithTimestamp(t *testing.T) {
	// Test round-trip with a different timestamp value (regression check).
	c := NewProtobufCodec()

	original := &timestamppb.Timestamp{
		Seconds: 987654321,
		Nanos:   987654321,
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded timestamppb.Timestamp
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}

	if !proto.Equal(original, &decoded) {
		t.Errorf("Unmarshal() mismatch: got %+v, want %+v", &decoded, original)
	}
}

func TestProtobufCodec_InterfaceType_CompileTime(t *testing.T) {
	// Compile-time check: ProtobufCodec must implement Codec.
	// The actual compile-time assertion is in protobuf.go (var _ Codec = (*ProtobufCodec)(nil)).
	var c Codec = NewProtobufCodec()
	if c == nil {
		t.Fatal("ProtobufCodec should implement Codec interface")
	}
}
