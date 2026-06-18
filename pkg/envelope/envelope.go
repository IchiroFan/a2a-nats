// Package envelope defines the transport-level envelope types for the A2A over NATS transport layer.
//
// The envelope carries transport-level metadata only (not A2A business semantics).
// A2A operation types are identified by the message body content, which is handled
// by the A2A binding layer.
package envelope

import "github.com/IchiroFan/a2a-nats/pkg/a2anats"

// EnvelopeMeta carries transport-level metadata for a request.
// It does NOT include A2A business semantics.
type EnvelopeMeta struct {
	MsgID         string
	ContentType   string
	TaskID        string
	CorrelationID string
	Headers       map[string]string
}

// ResponseMeta carries transport-level metadata for a response.
type ResponseMeta struct {
	MsgID         string
	CorrelationID string
	ContentType   string
	Error         string            // transport-level error (not an A2A error)
	Headers       map[string]string // additional response headers
}

// EventMeta carries transport-level metadata for a streaming event.
type EventMeta struct {
	MsgID         string
	CorrelationID string
	ContentType   string
}

// NewRequestMeta creates an EnvelopeMeta from NATS message headers.
func NewRequestMeta(headers map[string]string) *EnvelopeMeta {
	meta := &EnvelopeMeta{
		MsgID:         headers[a2anats.HeaderMsgID],
		ContentType:   headers[a2anats.HeaderContentType],
		TaskID:        headers[a2anats.HeaderTaskID],
		CorrelationID: headers[a2anats.HeaderCorrelationID],
		Headers:       make(map[string]string),
	}
	if meta.ContentType == "" {
		meta.ContentType = a2anats.ContentTypeA2AJSON
	}
	// Copy all headers not consumed as standard fields
	for k, v := range headers {
		switch k {
		case a2anats.HeaderMsgID, a2anats.HeaderContentType,
			a2anats.HeaderTaskID, a2anats.HeaderCorrelationID:
			continue
		default:
			meta.Headers[k] = v
		}
	}
	return meta
}

// ToHeaders converts the envelope metadata to a NATS-compatible header map.
func (m *EnvelopeMeta) ToHeaders() map[string]string {
	h := make(map[string]string)
	if m.MsgID != "" {
		h[a2anats.HeaderMsgID] = m.MsgID
	}
	if m.ContentType != "" {
		h[a2anats.HeaderContentType] = m.ContentType
	}
	if m.TaskID != "" {
		h[a2anats.HeaderTaskID] = m.TaskID
	}
	if m.CorrelationID != "" {
		h[a2anats.HeaderCorrelationID] = m.CorrelationID
	}
	for k, v := range m.Headers {
		h[k] = v
	}
	return h
}

// NewResponseMeta creates a ResponseMeta from NATS message headers.
func NewResponseMeta(headers map[string]string) *ResponseMeta {
	return &ResponseMeta{
		MsgID:         headers[a2anats.HeaderMsgID],
		CorrelationID: headers[a2anats.HeaderCorrelationID],
		ContentType:   headers[a2anats.HeaderContentType],
		Error:         headers[a2anats.HeaderError],
	}
}

// ToHeaders converts response metadata to a NATS-compatible header map.
func (m *ResponseMeta) ToHeaders() map[string]string {
	h := make(map[string]string)
	if m.MsgID != "" {
		h[a2anats.HeaderMsgID] = m.MsgID
	}
	if m.CorrelationID != "" {
		h[a2anats.HeaderCorrelationID] = m.CorrelationID
	}
	if m.ContentType != "" {
		h[a2anats.HeaderContentType] = m.ContentType
	}
	if m.Error != "" {
		h[a2anats.HeaderError] = m.Error
	}
	for k, v := range m.Headers {
		h[k] = v
	}
	return h
}

// NewEventMeta creates an EventMeta from NATS message headers.
func NewEventMeta(headers map[string]string) *EventMeta {
	ct := headers[a2anats.HeaderContentType]
	if ct == "" {
		ct = a2anats.ContentTypeJSON
	}
	return &EventMeta{
		MsgID:         headers[a2anats.HeaderMsgID],
		CorrelationID: headers[a2anats.HeaderCorrelationID],
		ContentType:   ct,
	}
}

// ToHeaders converts event metadata to a NATS-compatible header map.
func (m *EventMeta) ToHeaders() map[string]string {
	h := make(map[string]string)
	if m.MsgID != "" {
		h[a2anats.HeaderMsgID] = m.MsgID
	}
	if m.CorrelationID != "" {
		h[a2anats.HeaderCorrelationID] = m.CorrelationID
	}
	if m.ContentType != "" {
		h[a2anats.HeaderContentType] = m.ContentType
	}
	return h
}
