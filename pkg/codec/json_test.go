package codec

import (
	"testing"
)

func TestJSONCodec_MarshalUnmarshal(t *testing.T) {
	c := NewJSONCodec()

	type testStruct struct {
		Name  string `json:"name"`
		Value int    `json:"value"`
	}

	original := testStruct{Name: "test", Value: 42}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded testStruct
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}

	if decoded.Name != original.Name || decoded.Value != original.Value {
		t.Errorf("Unmarshal() = %+v, want %+v", decoded, original)
	}
}

func TestJSONCodec_ContentType(t *testing.T) {
	c := NewJSONCodec()
	if ct := c.ContentType(); ct != "application/json" {
		t.Errorf("ContentType() = %q, want %q", ct, "application/json")
	}
}

func TestJSONCodec_InterfaceType(t *testing.T) {
	// Verify JSONCodec implements Codec
	var c Codec = NewJSONCodec()
	if c == nil {
		t.Error("JSONCodec should implement Codec interface")
	}
}
