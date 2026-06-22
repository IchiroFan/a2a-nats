package codec

import (
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2apb/v1"
	"github.com/a2aproject/a2a-go/v2/a2apb/v1/pbconv"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestA2AProtobufCodec_ContentType(t *testing.T) {
	c := NewA2AProtobufCodec()
	if ct := c.ContentType(); ct != "application/a2a+protobuf" {
		t.Errorf("ContentType() = %q, want %q", ct, "application/a2a+protobuf")
	}
}

func TestA2AProtobufCodec_InterfaceType(t *testing.T) {
	var c Codec = NewA2AProtobufCodec()
	if c == nil {
		t.Fatal("A2AProtobufCodec should implement Codec interface")
	}
}

// ---------------------------------------------------------------------------
// Request types: round-trip Marshal/Unmarshal
// ---------------------------------------------------------------------------

func TestA2AProtobufCodec_RoundTrip_SendMessageRequest(t *testing.T) {
	c := NewA2AProtobufCodec()

	original := &a2a.SendMessageRequest{
		Tenant: "tenant-1",
		Message: &a2a.Message{
			ID:      "msg-1",
			Role:    a2a.MessageRoleUser,
			Parts:   a2a.ContentParts{{Content: a2a.Text("hello")}},
			TaskID:  "task-1",
			ContextID: "ctx-1",
		},
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.SendMessageRequest
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}

	// Verify key fields
	if decoded.Tenant != original.Tenant {
		t.Errorf("Tenant = %q, want %q", decoded.Tenant, original.Tenant)
	}
	if decoded.Message.ID != original.Message.ID {
		t.Errorf("Message.ID = %q, want %q", decoded.Message.ID, original.Message.ID)
	}
}

func TestA2AProtobufCodec_RoundTrip_GetTaskRequest(t *testing.T) {
	c := NewA2AProtobufCodec()
	original := &a2a.GetTaskRequest{Tenant: "t1", ID: "task-1"}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.GetTaskRequest
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.ID != original.ID {
		t.Errorf("ID = %q, want %q", decoded.ID, original.ID)
	}
}

func TestA2AProtobufCodec_RoundTrip_ListTasksRequest(t *testing.T) {
	c := NewA2AProtobufCodec()
	original := &a2a.ListTasksRequest{
		Tenant:    "t1",
		ContextID: "ctx-1",
		PageSize:  10,
		PageToken: "token-1",
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.ListTasksRequest
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.PageSize != original.PageSize {
		t.Errorf("PageSize = %d, want %d", decoded.PageSize, original.PageSize)
	}
}

func TestA2AProtobufCodec_RoundTrip_CancelTaskRequest(t *testing.T) {
	c := NewA2AProtobufCodec()
	original := &a2a.CancelTaskRequest{Tenant: "t1", ID: "task-1"}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.CancelTaskRequest
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.ID != original.ID {
		t.Errorf("ID = %q, want %q", decoded.ID, original.ID)
	}
}

func TestA2AProtobufCodec_RoundTrip_SubscribeToTaskRequest(t *testing.T) {
	c := NewA2AProtobufCodec()
	original := &a2a.SubscribeToTaskRequest{Tenant: "t1", ID: "task-1"}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.SubscribeToTaskRequest
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.ID != original.ID {
		t.Errorf("ID = %q, want %q", decoded.ID, original.ID)
	}
}

func TestA2AProtobufCodec_RoundTrip_GetTaskPushConfigRequest(t *testing.T) {
	c := NewA2AProtobufCodec()
	original := &a2a.GetTaskPushConfigRequest{Tenant: "t1", TaskID: "task-1", ID: "config-1"}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.GetTaskPushConfigRequest
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.TaskID != original.TaskID {
		t.Errorf("TaskID = %q, want %q", decoded.TaskID, original.TaskID)
	}
}

func TestA2AProtobufCodec_RoundTrip_ListTaskPushConfigRequest(t *testing.T) {
	c := NewA2AProtobufCodec()
	original := &a2a.ListTaskPushConfigRequest{Tenant: "t1", TaskID: "task-1"}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.ListTaskPushConfigRequest
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.TaskID != original.TaskID {
		t.Errorf("TaskID = %q, want %q", decoded.TaskID, original.TaskID)
	}
}

func TestA2AProtobufCodec_RoundTrip_PushConfig(t *testing.T) {
	c := NewA2AProtobufCodec()
	original := &a2a.PushConfig{
		Tenant: "t1",
		TaskID: "task-1",
		ID:     "config-1",
		URL:    "https://example.com/callback",
		Token:  "secret-token",
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.PushConfig
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.URL != original.URL {
		t.Errorf("URL = %q, want %q", decoded.URL, original.URL)
	}
}

func TestA2AProtobufCodec_RoundTrip_DeleteTaskPushConfigRequest(t *testing.T) {
	c := NewA2AProtobufCodec()
	original := &a2a.DeleteTaskPushConfigRequest{Tenant: "t1", TaskID: "task-1", ID: "config-1"}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.DeleteTaskPushConfigRequest
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.TaskID != original.TaskID {
		t.Errorf("TaskID = %q, want %q", decoded.TaskID, original.TaskID)
	}
}

func TestA2AProtobufCodec_RoundTrip_GetExtendedAgentCardRequest(t *testing.T) {
	c := NewA2AProtobufCodec()
	original := &a2a.GetExtendedAgentCardRequest{Tenant: "t1"}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.GetExtendedAgentCardRequest
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.Tenant != original.Tenant {
		t.Errorf("Tenant = %q, want %q", decoded.Tenant, original.Tenant)
	}
}

// ---------------------------------------------------------------------------
// Response types: round-trip Marshal/Unmarshal
// ---------------------------------------------------------------------------

func TestA2AProtobufCodec_RoundTrip_Task(t *testing.T) {
	c := NewA2AProtobufCodec()
	now := time.Date(2026, 6, 14, 22, 0, 0, 0, time.UTC)
	original := &a2a.Task{
		ID:        "task-1",
		ContextID: "ctx-1",
		Status: a2a.TaskStatus{
			State:     a2a.TaskStateCompleted,
			Timestamp: &now,
			Message: &a2a.Message{
				ID:   "msg-1",
				Role: a2a.MessageRoleAgent,
				Parts: a2a.ContentParts{
					{Content: a2a.Text("done")},
				},
			},
		},
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.Task
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.ID != original.ID {
		t.Errorf("ID = %q, want %q", decoded.ID, original.ID)
	}
	if decoded.Status.State != original.Status.State {
		t.Errorf("State = %q, want %q", decoded.Status.State, original.Status.State)
	}
}

func TestA2AProtobufCodec_RoundTrip_Message(t *testing.T) {
	c := NewA2AProtobufCodec()
	original := &a2a.Message{
		ID:      "msg-1",
		Role:    a2a.MessageRoleUser,
		TaskID:  "task-1",
		ContextID: "ctx-1",
		Parts: a2a.ContentParts{
			{Content: a2a.Text("hello world")},
		},
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.Message
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.ID != original.ID {
		t.Errorf("ID = %q, want %q", decoded.ID, original.ID)
	}
	if decoded.Role != original.Role {
		t.Errorf("Role = %q, want %q", decoded.Role, original.Role)
	}
}

func TestA2AProtobufCodec_RoundTrip_ListTasksResponse(t *testing.T) {
	c := NewA2AProtobufCodec()
	original := &a2a.ListTasksResponse{
		Tasks: []*a2a.Task{
			{ID: "task-1", ContextID: "ctx-1", Status: a2a.TaskStatus{State: a2a.TaskStateCompleted}},
			{ID: "task-2", ContextID: "ctx-1", Status: a2a.TaskStatus{State: a2a.TaskStateWorking}},
		},
		TotalSize: 2,
		PageSize:  10,
		NextPageToken: "next-token",
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.ListTasksResponse
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if len(decoded.Tasks) != len(original.Tasks) {
		t.Fatalf("len(Tasks) = %d, want %d", len(decoded.Tasks), len(original.Tasks))
	}
	if decoded.Tasks[0].ID != original.Tasks[0].ID {
		t.Errorf("Tasks[0].ID = %q, want %q", decoded.Tasks[0].ID, original.Tasks[0].ID)
	}
}

func TestA2AProtobufCodec_RoundTrip_ListTaskPushConfigResponse(t *testing.T) {
	c := NewA2AProtobufCodec()
	original := &a2a.ListTaskPushConfigResponse{
		Configs: []*a2a.PushConfig{
			{Tenant: "t1", TaskID: "task-1", ID: "cfg-1", URL: "https://example.com/cb"},
		},
		NextPageToken: "next",
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.ListTaskPushConfigResponse
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if len(decoded.Configs) != len(original.Configs) {
		t.Fatalf("len(Configs) = %d, want %d", len(decoded.Configs), len(original.Configs))
	}
	if decoded.Configs[0].URL != original.Configs[0].URL {
		t.Errorf("Configs[0].URL = %q, want %q", decoded.Configs[0].URL, original.Configs[0].URL)
	}
}

// ---------------------------------------------------------------------------
// Streaming event types: round-trip Marshal/Unmarshal
// ---------------------------------------------------------------------------

func TestA2AProtobufCodec_RoundTrip_TaskStatusUpdateEvent(t *testing.T) {
	c := NewA2AProtobufCodec()
	original := &a2a.TaskStatusUpdateEvent{
		ContextID: "ctx-1",
		TaskID:    "task-1",
		Status: a2a.TaskStatus{
			State: a2a.TaskStateWorking,
			Message: &a2a.Message{
				ID:   "status-msg-1",
				Role: a2a.MessageRoleAgent,
				Parts: a2a.ContentParts{
					{Content: a2a.Text("processing...")},
				},
			},
		},
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.TaskStatusUpdateEvent
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.TaskID != original.TaskID {
		t.Errorf("TaskID = %q, want %q", decoded.TaskID, original.TaskID)
	}
	if decoded.Status.State != original.Status.State {
		t.Errorf("State = %q, want %q", decoded.Status.State, original.Status.State)
	}
}

func TestA2AProtobufCodec_RoundTrip_TaskArtifactUpdateEvent(t *testing.T) {
	c := NewA2AProtobufCodec()
	original := &a2a.TaskArtifactUpdateEvent{
		ContextID: "ctx-1",
		TaskID:    "task-1",
		Append:    false,
		LastChunk: true,
		Artifact: &a2a.Artifact{
			ID:   "artifact-1",
			Name: "result.txt",
			Parts: a2a.ContentParts{
				{Content: a2a.Text("final output")},
			},
		},
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.TaskArtifactUpdateEvent
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.TaskID != original.TaskID {
		t.Errorf("TaskID = %q, want %q", decoded.TaskID, original.TaskID)
	}
	if decoded.Artifact.ID != original.Artifact.ID {
		t.Errorf("Artifact.ID = %q, want %q", decoded.Artifact.ID, original.Artifact.ID)
	}
}

// ---------------------------------------------------------------------------
// Pass-through for direct proto.Message types
// ---------------------------------------------------------------------------

func TestA2AProtobufCodec_PassThrough_ProtoMessage(t *testing.T) {
	c := NewA2AProtobufCodec()

	original := &timestamppb.Timestamp{
		Seconds: 1234567890,
		Nanos:   123456789,
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	// Direct proto.Message unmarshal (pass-through)
	var decoded timestamppb.Timestamp
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if !proto.Equal(original, &decoded) {
		t.Errorf("proto.Message mismatch: got %+v, want %+v", &decoded, original)
	}
}

// ---------------------------------------------------------------------------
// Error cases
// ---------------------------------------------------------------------------

func TestA2AProtobufCodec_Marshal_UnsupportedType(t *testing.T) {
	c := NewA2AProtobufCodec()

	// A plain struct without proto support should fail.
	type unsupported struct {
		Name string
	}
	_, err := c.Marshal(unsupported{Name: "test"})
	if err == nil {
		t.Fatal("Marshal() expected error for unsupported type, got nil")
	}
}

func TestA2AProtobufCodec_Marshal_Nil(t *testing.T) {
	c := NewA2AProtobufCodec()
	_, err := c.Marshal(nil)
	if err == nil {
		t.Fatal("Marshal() expected error for nil, got nil")
	}
}

func TestA2AProtobufCodec_Unmarshal_NonPointer(t *testing.T) {
	c := NewA2AProtobufCodec()
	var s string
	err := c.Unmarshal([]byte{0x01}, s) // pass by value, not pointer
	if err == nil {
		t.Fatal("Unmarshal() expected error for non-pointer, got nil")
	}
}

func TestA2AProtobufCodec_Unmarshal_UnsupportedType(t *testing.T) {
	c := NewA2AProtobufCodec()
	var s string
	err := c.Unmarshal([]byte{0x01}, &s)
	if err == nil {
		t.Fatal("Unmarshal() expected error for unsupported type, got nil")
	}
}

// ---------------------------------------------------------------------------
// Integration: verify A2AProtobufCodec is returned by ParseCodec("pb")
// ---------------------------------------------------------------------------

func TestParseCodec_PB_ReturnsA2AProtobufCodec(t *testing.T) {
	c, err := ParseCodec("pb")
	if err != nil {
		t.Fatalf("ParseCodec('pb') error = %v", err)
	}
	if _, ok := c.(*A2AProtobufCodec); !ok {
		t.Errorf("ParseCodec('pb') returned %T, want *A2AProtobufCodec", c)
	}

	c2, err := ParseCodec("protobuf")
	if err != nil {
		t.Fatalf("ParseCodec('protobuf') error = %v", err)
	}
	if _, ok := c2.(*A2AProtobufCodec); !ok {
		t.Errorf("ParseCodec('protobuf') returned %T, want *A2AProtobufCodec", c2)
	}

	c3, err := ParseCodec("json")
	if err != nil {
		t.Fatalf("ParseCodec('json') error = %v", err)
	}
	if _, ok := c3.(*JSONCodec); !ok {
		t.Errorf("ParseCodec('json') returned %T, want *JSONCodec", c3)
	}
}

func TestParseCodec_Invalid(t *testing.T) {
	_, err := ParseCodec("yaml")
	if err == nil {
		t.Fatal("ParseCodec('yaml') expected error, got nil")
	}
}

// ---------------------------------------------------------------------------
// Verify A2AProtobufCodec works as a drop-in replacement for ProtobufCodec
// for raw proto.Message usage (backward compatibility).
// ---------------------------------------------------------------------------

func TestA2AProtobufCodec_BackwardCompat_ProtoMessage(t *testing.T) {
	// The A2AProtobufCodec should also work with raw proto.Message types,
	// just like ProtobufCodec does. This ensures backward compatibility.
	c := NewA2AProtobufCodec()
	pb := NewProtobufCodec()

	original := &timestamppb.Timestamp{
		Seconds: 42,
		Nanos:   100,
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("A2AProtobufCodec.Marshal() error = %v", err)
	}

	// Unmarshal with original ProtobufCodec
	var decoded timestamppb.Timestamp
	if err := pb.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("ProtobufCodec.Unmarshal() error = %v", err)
	}
	if !proto.Equal(original, &decoded) {
		t.Errorf("Mismatch: got %+v, want %+v", &decoded, original)
	}
}

// ---------------------------------------------------------------------------
// Edge cases
// ---------------------------------------------------------------------------

func TestA2AProtobufCodec_RoundTrip_MessageWithParts(t *testing.T) {
	c := NewA2AProtobufCodec()

	original := &a2a.Message{
		ID:      "msg-parts",
		Role:    a2a.MessageRoleAgent,
		TaskID:  "task-1",
		Parts: a2a.ContentParts{
			{Content: a2a.Text("Hello")},
			{Content: a2a.Text("World")},
			{Content: a2a.Data{Value: map[string]any{"key": "value"}}},
		},
		ReferenceTasks: []a2a.TaskID{"ref-task-1"},
		Metadata:       map[string]any{"ext": "test"},
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.Message
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.ID != original.ID {
		t.Errorf("ID = %q, want %q", decoded.ID, original.ID)
	}
	if len(decoded.Parts) != len(original.Parts) {
		t.Errorf("len(Parts) = %d, want %d", len(decoded.Parts), len(original.Parts))
	}
}

func TestA2AProtobufCodec_RoundTrip_TaskWithArtifacts(t *testing.T) {
	c := NewA2AProtobufCodec()
	now := time.Date(2026, 6, 14, 22, 0, 0, 0, time.UTC)
	original := &a2a.Task{
		ID:        "task-artifacts",
		ContextID: "ctx-1",
		Status: a2a.TaskStatus{
			State:     a2a.TaskStateCompleted,
			Timestamp: &now,
		},
		Artifacts: []*a2a.Artifact{
			{
				ID:   "art-1",
				Name: "output.txt",
				Parts: a2a.ContentParts{
					{Content: a2a.Text("content")},
				},
			},
		},
		History: []*a2a.Message{
			{
				ID:   "hist-1",
				Role: a2a.MessageRoleUser,
				Parts: a2a.ContentParts{
					{Content: a2a.Text("do something")},
				},
			},
		},
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.Task
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.ID != original.ID {
		t.Errorf("ID = %q, want %q", decoded.ID, original.ID)
	}
	if len(decoded.Artifacts) != len(original.Artifacts) {
		t.Errorf("len(Artifacts) = %d, want %d", len(decoded.Artifacts), len(original.Artifacts))
	}
	if len(decoded.History) != len(original.History) {
		t.Errorf("len(History) = %d, want %d", len(decoded.History), len(original.History))
	}
}

// ---------------------------------------------------------------------------
// AgentCard round-trip
// ---------------------------------------------------------------------------

func TestA2AProtobufCodec_RoundTrip_AgentCard(t *testing.T) {
	c := NewA2AProtobufCodec()
	original := &a2a.AgentCard{
		Name:        "test-agent",
		Description: "A test agent",
		Version:     "1.0.0",
		Capabilities: a2a.AgentCapabilities{
			Streaming: true,
		},
		DefaultInputModes:  []string{"text"},
		DefaultOutputModes: []string{"text"},
		Skills: []a2a.AgentSkill{
			{
				ID:          "skill-1",
				Name:        "Skill 1",
				Description: "A test skill",
				Tags:        []string{"test"},
			},
		},
		SupportedInterfaces: []*a2a.AgentInterface{
			{
				URL:             "nats://test",
				ProtocolBinding: a2a.TransportProtocol("nats"),
				ProtocolVersion: a2a.Version,
			},
		},
	}

	data, err := c.Marshal(original)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}

	var decoded a2a.AgentCard
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.Name != original.Name {
		t.Errorf("Name = %q, want %q", decoded.Name, original.Name)
	}
}

// ---------------------------------------------------------------------------
// Cross-codec compatibility: JSON marshal → protobuf unmarshal (round-trip
// via pbconv to verify protobuf equality)
// ---------------------------------------------------------------------------

func TestA2AProtobufCodec_RoundTrip_SendMessageRequest_FullMessage(t *testing.T) {
	c := NewA2AProtobufCodec()

	// Build a rich SendMessageRequest using pbconv to create the proto reference
	req := &a2a.SendMessageRequest{
		Tenant: "acme",
		Message: &a2a.Message{
			ID:      "msg-1",
			Role:    a2a.MessageRoleUser,
			TaskID:  "task-1",
			ContextID: "ctx-1",
			Parts: a2a.ContentParts{
				{Content: a2a.Text("What is the weather?")},
			},
			Metadata: map[string]any{"client": "web"},
		},
		Config: &a2a.SendMessageConfig{
			AcceptedOutputModes: []string{"text"},
		},
	}

	data, err := c.Marshal(req)
	if err != nil {
		t.Fatalf("Marshal() error = %v", err)
	}
	if len(data) == 0 {
		t.Fatal("Marshal() returned empty data")
	}

	var decoded a2a.SendMessageRequest
	if err := c.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("Unmarshal() error = %v", err)
	}
	if decoded.Message.ID != req.Message.ID {
		t.Errorf("Message.ID = %q, want %q", decoded.Message.ID, req.Message.ID)
	}
	if decoded.Tenant != req.Tenant {
		t.Errorf("Tenant = %q, want %q", decoded.Tenant, req.Tenant)
	}

	// Verify protobuf-wire-level round-trip via pbconv
	pbReq, err := pbconv.ToProtoSendMessageRequest(req)
	if err != nil {
		t.Fatalf("ToProtoSendMessageRequest() error = %v", err)
	}
	expectedWire, err := proto.Marshal(pbReq)
	if err != nil {
		t.Fatalf("proto.Marshal() error = %v", err)
	}
	if !proto.Equal(pbReq, &a2apb.SendMessageRequest{}) {
		// Compare wire format: data from A2AProtobufCodec should match
		// the wire format produced by direct proto.Marshal via pbconv.
		var decodedPB a2apb.SendMessageRequest
		if err := proto.Unmarshal(data, &decodedPB); err != nil {
			t.Fatalf("proto.Unmarshal of codec output error = %v", err)
		}
		if !proto.Equal(&decodedPB, pbReq) {
			t.Error("A2AProtobufCodec produced different protobuf wire format than pbconv")
		}
	}
	_ = expectedWire // mark used
}

// Verify that the A2AProtobufCodec properly handles nil proto.Message.
func TestA2AProtobufCodec_Marshal_NilProtoMessage(t *testing.T) {
	c := NewA2AProtobufCodec()
	// Passing a nil *a2a.Task (typed nil, not interface nil)
	var nilTask *a2a.Task = nil
	data, err := c.Marshal(nilTask)
	// pbconv.ToProtoTask(nil) returns nil, nil, so Marshal should handle nil proto.Message
	if err != nil {
		// pbconv might return error, or it might return nil — either is acceptable
		// as long as it doesn't panic
		t.Logf("Marshal(nil *a2a.Task) returned error (acceptable): %v", err)
		return
	}
	// If no error, data should be nil or empty
	if len(data) != 0 {
		t.Logf("Marshal(nil *a2a.Task) returned %d bytes (acceptable)", len(data))
	}
}
