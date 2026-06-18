package natsserver

import (
	"encoding/json"
	"fmt"
)

// operationInfo captures the method name extracted from a JSON-RPC-like body.
type operationInfo struct {
	Method string `json:"method"`
}

// parseOperation extracts the A2A operation name from the message body.
// It expects a JSON object with a "method" field, or falls back to
// wrapping the entire body as a raw operation.
func parseOperation(data []byte) (string, []byte, error) {
	var op operationInfo
	if err := json.Unmarshal(data, &op); err == nil && op.Method != "" {
		return op.Method, data, nil
	}
	// If no method field, treat the entire body as a raw request
	// (for simpler integration with A2A clients that may not use JSON-RPC)
	return "SendMessage", data, nil
}

// decodeJSON unmarshals JSON data into the given target.
func decodeJSON(data []byte, v any) error {
	return json.Unmarshal(data, v)
}

// encodeJSON marshals the given value to JSON.
func encodeJSON(v any) ([]byte, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("marshal json: %w", err)
	}
	return data, nil
}
