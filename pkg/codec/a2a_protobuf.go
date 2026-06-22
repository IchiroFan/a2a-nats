// Package codec provides serialization/deserialization for A2A message payloads.
package codec

import (
	"fmt"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2apb/v1"
	"github.com/a2aproject/a2a-go/v2/a2apb/v1/pbconv"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Compile-time interface check.
var _ Codec = (*A2AProtobufCodec)(nil)

// A2AProtobufCodec implements Codec for A2A protocol types using protobuf.
//
// It transparently converts between a2a.* Go types and their a2apb.* protobuf
// equivalents, enabling handler and transport code to work with natural a2a.*
// types while serializing protobuf on the wire.
//
// When passed a value that already implements proto.Message, it falls through
// to the underlying ProtobufCodec for direct protobuf serialization.
type A2AProtobufCodec struct {
	inner *ProtobufCodec
}

// NewA2AProtobufCodec creates a new A2AProtobufCodec.
func NewA2AProtobufCodec() *A2AProtobufCodec {
	return &A2AProtobufCodec{inner: NewProtobufCodec()}
}

// Marshal serializes an a2a.* value into protobuf bytes.
func (c *A2AProtobufCodec) Marshal(v any) ([]byte, error) {
	pv, err := toProto(v)
	if err != nil {
		return nil, err
	}
	return c.inner.Marshal(pv)
}

// Unmarshal deserializes protobuf data into an a2a.* value.
// v must be a non-nil pointer to an a2a.* type.
func (c *A2AProtobufCodec) Unmarshal(data []byte, v any) error {
	// Pass-through for raw proto.Message types.
	if msg, ok := v.(proto.Message); ok {
		return c.inner.Unmarshal(data, msg)
	}
	return fromProto(data, v, c.inner)
}

// ContentType returns the MIME type for A2A protobuf.
func (c *A2AProtobufCodec) ContentType() string {
	return c.inner.ContentType()
}

// ---------------------------------------------------------------------------
// toProto: a2a.* → proto.Message
// ---------------------------------------------------------------------------

func toProto(v any) (proto.Message, error) {
	// Pass-through for values that are already proto.Message.
	// Handles raw protobuf usage and nil-proto.Message.
	if msg, ok := v.(proto.Message); ok {
		return msg, nil
	}

	switch t := v.(type) {
	case nil:
		return nil, fmt.Errorf("a2a protobuf codec: cannot marshal nil")

	// --- Request types ---
	case *a2a.SendMessageRequest:
		return pbconv.ToProtoSendMessageRequest(t)
	case *a2a.GetTaskRequest:
		return pbconv.ToProtoGetTaskRequest(t)
	case *a2a.ListTasksRequest:
		return pbconv.ToProtoListTasksRequest(t)
	case *a2a.CancelTaskRequest:
		return pbconv.ToProtoCancelTaskRequest(t)
	case *a2a.SubscribeToTaskRequest:
		return pbconv.ToProtoSubscribeToTaskRequest(t)
	case *a2a.GetTaskPushConfigRequest:
		return pbconv.ToProtoGetTaskPushConfigRequest(t)
	case *a2a.ListTaskPushConfigRequest:
		return pbconv.ToProtoListTaskPushConfigRequest(t)
	case *a2a.PushConfig:
		return pbconv.ToProtoTaskPushConfig(t)
	case *a2a.DeleteTaskPushConfigRequest:
		return pbconv.ToProtoDeleteTaskPushConfigRequest(t)
	case *a2a.GetExtendedAgentCardRequest:
		return pbconv.ToProtoGetExtendedAgentCardRequest(t)

	// --- Response / result types ---
	case *a2a.Task:
		return pbconv.ToProtoTask(t)
	case *a2a.Message:
		return messageToProto(t)
	case *a2a.ListTasksResponse:
		return pbconv.ToProtoListTasksResponse(t)
	case *a2a.ListTaskPushConfigResponse:
		return pbconv.ToProtoListTaskPushConfigResponse(t)
	case *a2a.AgentCard:
		return pbconv.ToProtoAgentCard(t)

	// --- Streaming event types ---
	case *a2a.TaskStatusUpdateEvent:
		return taskStatusUpdateEventToProto(t)
	case *a2a.TaskArtifactUpdateEvent:
		return taskArtifactUpdateEventToProto(t)

	default:
		return nil, fmt.Errorf("a2a protobuf codec: unsupported type for marshal: %T", v)
	}
}

// ---------------------------------------------------------------------------
// fromProto: proto bytes → a2a.*
// ---------------------------------------------------------------------------

func fromProto(data []byte, v any, inner *ProtobufCodec) error {
	switch ptr := v.(type) {
	case *a2a.SendMessageRequest:
		var pb a2apb.SendMessageRequest
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := pbconv.FromProtoSendMessageRequest(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.GetTaskRequest:
		var pb a2apb.GetTaskRequest
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := pbconv.FromProtoGetTaskRequest(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.ListTasksRequest:
		var pb a2apb.ListTasksRequest
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := pbconv.FromProtoListTasksRequest(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.CancelTaskRequest:
		var pb a2apb.CancelTaskRequest
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := pbconv.FromProtoCancelTaskRequest(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.SubscribeToTaskRequest:
		var pb a2apb.SubscribeToTaskRequest
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := pbconv.FromProtoSubscribeToTaskRequest(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.GetTaskPushConfigRequest:
		var pb a2apb.GetTaskPushNotificationConfigRequest
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := pbconv.FromProtoGetTaskPushConfigRequest(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.ListTaskPushConfigRequest:
		var pb a2apb.ListTaskPushNotificationConfigsRequest
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := pbconv.FromProtoListTaskPushConfigRequest(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.PushConfig:
		var pb a2apb.TaskPushNotificationConfig
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := pbconv.FromProtoTaskPushConfig(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.DeleteTaskPushConfigRequest:
		var pb a2apb.DeleteTaskPushNotificationConfigRequest
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := pbconv.FromProtoDeleteTaskPushConfigRequest(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.GetExtendedAgentCardRequest:
		var pb a2apb.GetExtendedAgentCardRequest
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := pbconv.FromProtoGetExtendedAgentCardRequest(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.Task:
		var pb a2apb.Task
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := pbconv.FromProtoTask(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.Message:
		var pb a2apb.Message
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := pbconv.FromProtoMessage(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.ListTasksResponse:
		var pb a2apb.ListTasksResponse
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := pbconv.FromProtoListTasksResponse(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.ListTaskPushConfigResponse:
		var pb a2apb.ListTaskPushNotificationConfigsResponse
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := pbconv.FromProtoListTaskPushConfigResponse(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.AgentCard:
		var pb a2apb.AgentCard
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := pbconv.FromProtoAgentCard(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.TaskStatusUpdateEvent:
		var pb a2apb.TaskStatusUpdateEvent
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := taskStatusUpdateEventFromProto(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	case *a2a.TaskArtifactUpdateEvent:
		var pb a2apb.TaskArtifactUpdateEvent
		if err := inner.Unmarshal(data, &pb); err != nil {
			return err
		}
		result, err := taskArtifactUpdateEventFromProto(&pb)
		if err != nil {
			return err
		}
		*ptr = *result
		return nil

	default:
		return fmt.Errorf("a2a protobuf codec: unsupported type for unmarshal: %T", v)
	}
}

// ---------------------------------------------------------------------------
// Conversion helpers (mirroring private helpers from pbconv)
// ---------------------------------------------------------------------------

// messageToProto converts *a2a.Message to *a2apb.Message.
func messageToProto(msg *a2a.Message) (*a2apb.Message, error) {
	if msg == nil {
		return nil, nil
	}
	parts, err := partsToProto(msg.Parts)
	if err != nil {
		return nil, fmt.Errorf("failed to convert parts: %w", err)
	}
	pMetadata, err := mapToProto(msg.Metadata)
	if err != nil {
		return nil, fmt.Errorf("failed to convert metadata: %w", err)
	}
	var taskIDs []string
	for _, tid := range msg.ReferenceTasks {
		taskIDs = append(taskIDs, string(tid))
	}
	return &a2apb.Message{
		MessageId:        msg.ID,
		ContextId:        msg.ContextID,
		Extensions:       msg.Extensions,
		Parts:            parts,
		Role:             roleToProto(msg.Role),
		TaskId:           string(msg.TaskID),
		Metadata:         pMetadata,
		ReferenceTaskIds: taskIDs,
	}, nil
}

// partsToProto converts a2a.ContentParts to []*a2apb.Part.
func partsToProto(parts a2a.ContentParts) ([]*a2apb.Part, error) {
	pParts := make([]*a2apb.Part, len(parts))
	for i, part := range parts {
		pPart, err := partToProto(part)
		if err != nil {
			return nil, fmt.Errorf("failed to convert part: %w", err)
		}
		pParts[i] = pPart
	}
	return pParts, nil
}

// partToProto converts *a2a.Part to *a2apb.Part.
func partToProto(part *a2a.Part) (*a2apb.Part, error) {
	if part == nil {
		return nil, fmt.Errorf("part cannot be nil")
	}
	meta, err := mapToProto(part.Metadata)
	if err != nil {
		return nil, fmt.Errorf("failed to convert part metadata: %w", err)
	}
	pPart := &a2apb.Part{
		Metadata:  meta,
		Filename:  part.Filename,
		MediaType: part.MediaType,
	}
	switch content := part.Content.(type) {
	case a2a.Text:
		pPart.Content = &a2apb.Part_Text{Text: string(content)}
	case a2a.Raw:
		pPart.Content = &a2apb.Part_Raw{Raw: content}
	case a2a.Data:
		dataPart, err := dataPartToProto(content)
		if err != nil {
			return nil, err
		}
		pPart.Content = dataPart
	case a2a.URL:
		pPart.Content = &a2apb.Part_Url{Url: string(content)}
	default:
		return nil, fmt.Errorf("unsupported part content type: %T", content)
	}
	return pPart, nil
}

// dataPartToProto converts a2a.Data to a2apb.Part_Data.
func dataPartToProto(content a2a.Data) (*a2apb.Part_Data, error) {
	m, ok := content.Value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("data part value must be a map for protobuf, got %T", content.Value)
	}
	s, err := structpb.NewStruct(m)
	if err != nil {
		return nil, fmt.Errorf("failed to convert data to struct: %w", err)
	}
	return &a2apb.Part_Data{Data: structpb.NewStructValue(s)}, nil
}

// roleToProto converts a2a.MessageRole to a2apb.Role.
func roleToProto(role a2a.MessageRole) a2apb.Role {
	switch role {
	case a2a.MessageRoleUser:
		return a2apb.Role_ROLE_USER
	case a2a.MessageRoleAgent:
		return a2apb.Role_ROLE_AGENT
	default:
		return a2apb.Role_ROLE_UNSPECIFIED
	}
}

// taskStateToProto converts a2a.TaskState to a2apb.TaskState.
func taskStateToProto(state a2a.TaskState) a2apb.TaskState {
	if code, ok := a2apb.TaskState_value[string(state)]; ok {
		return a2apb.TaskState(code)
	}
	return a2apb.TaskState_TASK_STATE_UNSPECIFIED
}

// taskStatusToProto converts a2a.TaskStatus to *a2apb.TaskStatus.
func taskStatusToProto(status a2a.TaskStatus) (*a2apb.TaskStatus, error) {
	message, err := messageToProto(status.Message)
	if err != nil {
		return nil, fmt.Errorf("failed to convert message for task status: %w", err)
	}
	pStatus := &a2apb.TaskStatus{
		State:   taskStateToProto(status.State),
		Message: message,
	}
	if status.Timestamp != nil {
		pStatus.Timestamp = timestamppb.New(*status.Timestamp)
	}
	return pStatus, nil
}

// artifactToProto converts *a2a.Artifact to *a2apb.Artifact.
func artifactToProto(artifact *a2a.Artifact) (*a2apb.Artifact, error) {
	if artifact == nil {
		return nil, nil
	}
	metadata, err := mapToProto(artifact.Metadata)
	if err != nil {
		return nil, fmt.Errorf("failed to convert artifact metadata: %w", err)
	}
	parts, err := partsToProto(artifact.Parts)
	if err != nil {
		return nil, fmt.Errorf("failed to convert artifact parts: %w", err)
	}
	return &a2apb.Artifact{
		ArtifactId:  string(artifact.ID),
		Name:        artifact.Name,
		Description: artifact.Description,
		Parts:       parts,
		Metadata:    metadata,
		Extensions:  artifact.Extensions,
	}, nil
}

// artifactsToProto converts []*a2a.Artifact to []*a2apb.Artifact.
func artifactsToProto(artifacts []*a2a.Artifact) ([]*a2apb.Artifact, error) {
	result := make([]*a2apb.Artifact, len(artifacts))
	for i, artifact := range artifacts {
		pArtifact, err := artifactToProto(artifact)
		if err != nil {
			return nil, fmt.Errorf("failed to convert artifact: %w", err)
		}
		result[i] = pArtifact
	}
	return result, nil
}

// taskStatusUpdateEventToProto converts *a2a.TaskStatusUpdateEvent to *a2apb.TaskStatusUpdateEvent.
func taskStatusUpdateEventToProto(event *a2a.TaskStatusUpdateEvent) (*a2apb.TaskStatusUpdateEvent, error) {
	if event == nil {
		return nil, nil
	}
	status, err := taskStatusToProto(event.Status)
	if err != nil {
		return nil, fmt.Errorf("failed to convert status: %w", err)
	}
	metadata, err := mapToProto(event.Metadata)
	if err != nil {
		return nil, fmt.Errorf("failed to convert metadata: %w", err)
	}
	return &a2apb.TaskStatusUpdateEvent{
		ContextId: event.ContextID,
		Status:    status,
		TaskId:    string(event.TaskID),
		Metadata:  metadata,
	}, nil
}

// taskArtifactUpdateEventToProto converts *a2a.TaskArtifactUpdateEvent to *a2apb.TaskArtifactUpdateEvent.
func taskArtifactUpdateEventToProto(event *a2a.TaskArtifactUpdateEvent) (*a2apb.TaskArtifactUpdateEvent, error) {
	if event == nil {
		return nil, nil
	}
	artifact, err := artifactToProto(event.Artifact)
	if err != nil {
		return nil, fmt.Errorf("failed to convert artifact: %w", err)
	}
	metadata, err := mapToProto(event.Metadata)
	if err != nil {
		return nil, fmt.Errorf("failed to convert metadata: %w", err)
	}
	return &a2apb.TaskArtifactUpdateEvent{
		Append:    event.Append,
		Artifact:  artifact,
		ContextId: event.ContextID,
		LastChunk: event.LastChunk,
		TaskId:    string(event.TaskID),
		Metadata:  metadata,
	}, nil
}

// mapToProto converts map[string]any to *structpb.Struct.
func mapToProto(meta map[string]any) (*structpb.Struct, error) {
	if meta == nil {
		return nil, nil
	}
	return structpb.NewStruct(meta)
}

// ---------------------------------------------------------------------------
// fromProto helpers (proto → a2a)
// ---------------------------------------------------------------------------

// taskStatusUpdateEventFromProto converts *a2apb.TaskStatusUpdateEvent to *a2a.TaskStatusUpdateEvent.
func taskStatusUpdateEventFromProto(pEvent *a2apb.TaskStatusUpdateEvent) (*a2a.TaskStatusUpdateEvent, error) {
	if pEvent == nil {
		return nil, nil
	}
	status, err := taskStatusFromProto(pEvent.GetStatus())
	if err != nil {
		return nil, fmt.Errorf("failed to convert status: %w", err)
	}
	return &a2a.TaskStatusUpdateEvent{
		ContextID: pEvent.GetContextId(),
		Status:    status,
		TaskID:    a2a.TaskID(pEvent.GetTaskId()),
		Metadata:  mapFromProto(pEvent.GetMetadata()),
	}, nil
}

// taskArtifactUpdateEventFromProto converts *a2apb.TaskArtifactUpdateEvent to *a2a.TaskArtifactUpdateEvent.
func taskArtifactUpdateEventFromProto(pEvent *a2apb.TaskArtifactUpdateEvent) (*a2a.TaskArtifactUpdateEvent, error) {
	if pEvent == nil {
		return nil, nil
	}
	artifact, err := artifactFromProto(pEvent.GetArtifact())
	if err != nil {
		return nil, fmt.Errorf("failed to convert artifact: %w", err)
	}
	return &a2a.TaskArtifactUpdateEvent{
		Append:    pEvent.GetAppend(),
		Artifact:  artifact,
		ContextID: pEvent.GetContextId(),
		LastChunk: pEvent.GetLastChunk(),
		TaskID:    a2a.TaskID(pEvent.GetTaskId()),
		Metadata:  mapFromProto(pEvent.GetMetadata()),
	}, nil
}

// taskStatusFromProto converts *a2apb.TaskStatus to a2a.TaskStatus.
func taskStatusFromProto(pStatus *a2apb.TaskStatus) (a2a.TaskStatus, error) {
	if pStatus == nil {
		return a2a.TaskStatus{}, fmt.Errorf("task status cannot be nil")
	}
	message, err := messageFromProto(pStatus.GetMessage())
	if err != nil {
		return a2a.TaskStatus{}, fmt.Errorf("failed to convert message: %w", err)
	}
	status := a2a.TaskStatus{
		State:   taskStateFromProto(pStatus.GetState()),
		Message: message,
	}
	if pStatus.Timestamp != nil {
		t := pStatus.Timestamp.AsTime()
		status.Timestamp = &t
	}
	return status, nil
}

// taskStateFromProto converts a2apb.TaskState to a2a.TaskState.
func taskStateFromProto(state a2apb.TaskState) a2a.TaskState {
	if state != a2apb.TaskState_TASK_STATE_UNSPECIFIED {
		if name, ok := a2apb.TaskState_name[int32(state)]; ok {
			return a2a.TaskState(name)
		}
	}
	return a2a.TaskStateUnspecified
}

// artifactFromProto converts *a2apb.Artifact to *a2a.Artifact.
func artifactFromProto(pArtifact *a2apb.Artifact) (*a2a.Artifact, error) {
	if pArtifact == nil {
		return nil, nil
	}
	contentParts, err := partsFromProto(pArtifact.GetParts())
	if err != nil {
		return nil, fmt.Errorf("failed to convert artifact parts: %w", err)
	}
	return &a2a.Artifact{
		ID:          a2a.ArtifactID(pArtifact.GetArtifactId()),
		Name:        pArtifact.GetName(),
		Description: pArtifact.GetDescription(),
		Parts:       contentParts,
		Extensions:  pArtifact.GetExtensions(),
		Metadata:    mapFromProto(pArtifact.GetMetadata()),
	}, nil
}

// partsFromProto converts []*a2apb.Part to a2a.ContentParts.
func partsFromProto(pParts []*a2apb.Part) (a2a.ContentParts, error) {
	contentParts := make([]*a2a.Part, len(pParts))
	for i, pPart := range pParts {
		part, err := partFromProto(pPart)
		if err != nil {
			return nil, fmt.Errorf("failed to convert part: %w", err)
		}
		contentParts[i] = &part
	}
	return contentParts, nil
}

// partFromProto converts *a2apb.Part to a2a.Part.
func partFromProto(p *a2apb.Part) (a2a.Part, error) {
	if p == nil {
		return a2a.Part{}, fmt.Errorf("part cannot be nil")
	}
	part := a2a.Part{
		Filename:  p.GetFilename(),
		MediaType: p.GetMediaType(),
		Metadata:  mapFromProto(p.Metadata),
	}
	switch content := p.GetContent().(type) {
	case *a2apb.Part_Text:
		part.Content = a2a.Text(content.Text)
	case *a2apb.Part_Raw:
		part.Content = a2a.Raw(content.Raw)
	case *a2apb.Part_Data:
		part.Content = a2a.Data{Value: content.Data.GetStructValue().AsMap()}
	case *a2apb.Part_Url:
		part.Content = a2a.URL(content.Url)
	default:
		return a2a.Part{}, fmt.Errorf("unsupported part type: %T", content)
	}
	return part, nil
}

// messageFromProto converts *a2apb.Message to *a2a.Message.
func messageFromProto(pMsg *a2apb.Message) (*a2a.Message, error) {
	// We can reuse the public pbconv function since FromProtoMessage is public.
	return pbconv.FromProtoMessage(pMsg)
}

// mapFromProto converts *structpb.Struct to map[string]any.
func mapFromProto(meta *structpb.Struct) map[string]any {
	if meta == nil {
		return nil
	}
	return meta.AsMap()
}
