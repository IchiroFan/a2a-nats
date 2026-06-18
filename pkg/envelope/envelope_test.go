package envelope

import (
	"testing"

	"github.com/IchiroFan/a2a-nats/pkg/a2anats"
)

func TestNewRequestMeta(t *testing.T) {
	headers := map[string]string{
		a2anats.HeaderMsgID:         "msg-001",
		a2anats.HeaderContentType:   "application/json",
		a2anats.HeaderTaskID:        "task-001",
		a2anats.HeaderCorrelationID: "corr-001",
		"X-Custom":                  "custom-value",
	}

	meta := NewRequestMeta(headers)

	if meta.MsgID != "msg-001" {
		t.Errorf("MsgID = %q, want %q", meta.MsgID, "msg-001")
	}
	if meta.ContentType != "application/json" {
		t.Errorf("ContentType = %q, want %q", meta.ContentType, "application/json")
	}
	if meta.TaskID != "task-001" {
		t.Errorf("TaskID = %q, want %q", meta.TaskID, "task-001")
	}
	if meta.CorrelationID != "corr-001" {
		t.Errorf("CorrelationID = %q, want %q", meta.CorrelationID, "corr-001")
	}
	if v, ok := meta.Headers["X-Custom"]; !ok || v != "custom-value" {
		t.Errorf("Headers[X-Custom] = %q, want %q", v, "custom-value")
	}
}

func TestNewRequestMeta_DefaultContentType(t *testing.T) {
	headers := map[string]string{
		a2anats.HeaderMsgID: "msg-001",
	}
	meta := NewRequestMeta(headers)
	if meta.ContentType != a2anats.ContentTypeA2AJSON {
		t.Errorf("Default ContentType = %q, want %q", meta.ContentType, a2anats.ContentTypeA2AJSON)
	}
}

func TestEnvelopeMeta_ToHeaders(t *testing.T) {
	meta := &EnvelopeMeta{
		MsgID:         "msg-001",
		ContentType:   "application/json",
		TaskID:        "task-001",
		CorrelationID: "corr-001",
		Headers: map[string]string{
			"X-Custom": "value",
		},
	}

	headers := meta.ToHeaders()

	if headers[a2anats.HeaderMsgID] != "msg-001" {
		t.Errorf("Header %q = %q, want %q", a2anats.HeaderMsgID, headers[a2anats.HeaderMsgID], "msg-001")
	}
	if headers[a2anats.HeaderContentType] != "application/json" {
		t.Errorf("Header %q = %q", a2anats.HeaderContentType, headers[a2anats.HeaderContentType])
	}
	if headers[a2anats.HeaderTaskID] != "task-001" {
		t.Errorf("Header %q = %q", a2anats.HeaderTaskID, headers[a2anats.HeaderTaskID])
	}
	if headers[a2anats.HeaderCorrelationID] != "corr-001" {
		t.Errorf("Header %q = %q", a2anats.HeaderCorrelationID, headers[a2anats.HeaderCorrelationID])
	}
	if headers["X-Custom"] != "value" {
		t.Errorf("Header X-Custom = %q", headers["X-Custom"])
	}
}

func TestResponseMeta_ToHeaders(t *testing.T) {
	meta := &ResponseMeta{
		MsgID:         "resp-001",
		CorrelationID: "corr-001",
		ContentType:   "application/json",
		Error:         "some error",
		Headers: map[string]string{
			"X-Task-Instance": "i-abc123",
		},
	}

	headers := meta.ToHeaders()

	if headers[a2anats.HeaderMsgID] != "resp-001" {
		t.Errorf("Header MsgID = %q", headers[a2anats.HeaderMsgID])
	}
	if headers[a2anats.HeaderCorrelationID] != "corr-001" {
		t.Errorf("Header CorrelationID = %q", headers[a2anats.HeaderCorrelationID])
	}
	if headers[a2anats.HeaderError] != "some error" {
		t.Errorf("Header Error = %q", headers[a2anats.HeaderError])
	}
	if headers["X-Task-Instance"] != "i-abc123" {
		t.Errorf("Header X-Task-Instance = %q", headers["X-Task-Instance"])
	}
}

func TestEventMeta_DefaultContentType(t *testing.T) {
	headers := map[string]string{}
	meta := NewEventMeta(headers)
	if meta.ContentType != a2anats.ContentTypeJSON {
		t.Errorf("Default ContentType = %q, want %q", meta.ContentType, a2anats.ContentTypeJSON)
	}
}
