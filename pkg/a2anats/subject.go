package a2anats

import (
	"fmt"
	"strings"
)

// SubjectBuilder builds and parses NATS subjects for A2A communication.
type SubjectBuilder struct {
	agentID    string
	instanceID string
	capability string
}

// NewSubjectBuilder creates a new SubjectBuilder.
func NewSubjectBuilder(capability, agentID string) *SubjectBuilder {
	return &SubjectBuilder{
		agentID:    agentID,
		capability: capability,
	}
}

// WithInstanceID sets the instance ID for building instance-specific subjects.
func (b *SubjectBuilder) WithInstanceID(instanceID string) *SubjectBuilder {
	b.instanceID = instanceID
	return b
}

// GeneralSubject builds the general entry subject:
//
//	a2a.<capability>.<agentId>
func (b *SubjectBuilder) GeneralSubject() string {
	return fmt.Sprintf("a2a.%s.%s", b.capability, b.agentID)
}

// InstanceSubject builds the instance direct-addressing subject:
//
//	a2a.<capability>.<agentId>.instances.<instanceId>
func (b *SubjectBuilder) InstanceSubject() string {
	return fmt.Sprintf("a2a.%s.%s.instances.%s", b.capability, b.agentID, b.instanceID)
}

// HeartbeatSubject builds the heartbeat subject:
//
//	a2a.<capability>.<agentId>.hb.<instanceId>
func (b *SubjectBuilder) HeartbeatSubject() string {
	return fmt.Sprintf("a2a.%s.%s.hb.%s", b.capability, b.agentID, b.instanceID)
}

// TaskEventSubject builds the Task event subject:
//
//	a2a.<capability>.<agentId>.tasks.<taskId>
func (b *SubjectBuilder) TaskEventSubject(taskID string) string {
	return fmt.Sprintf("a2a.%s.%s.tasks.%s", b.capability, b.agentID, taskID)
}

// NotificationSubject builds the push notification subject:
//
//	a2a.notify.<agentId>
func (b *SubjectBuilder) NotificationSubject() string {
	return fmt.Sprintf("a2a.notify.%s", b.agentID)
}

// ParseAgentSubject parses a NATS subject and extracts components.
// Supports patterns:
//   - a2a.<capability>.<agentId>
//   - a2a.<capability>.<agentId>.instances.<instanceId>
//   - a2a.<capability>.<agentId>.tasks.<taskId>
//   - a2a.<capability>.<agentId>.hb.<instanceId>
func ParseAgentSubject(subject string) (capability, agentID string, err error) {
	parts := strings.Split(subject, ".")
	if len(parts) < 3 || parts[0] != "a2a" {
		return "", "", fmt.Errorf("invalid agent subject: %s", subject)
	}
	return parts[1], parts[2], nil
}

// MatchCapability checks whether the given subject belongs to the specified capability.
func MatchCapability(subject, capability string) bool {
	cap, _, err := ParseAgentSubject(subject)
	if err != nil {
		return false
	}
	return cap == capability
}

// SubjectForCapability returns a wildcard subject that matches all agents
// under the given capability:
//
//	a2a.<capability>.*
func SubjectForCapability(capability string) string {
	return fmt.Sprintf("a2a.%s.*", capability)
}

// HeartbeatWildcard returns a wildcard subject for discovering heartbeats
// under the given capability:
//
//	a2a.<capability>.*.hb.>
func HeartbeatWildcard(capability string) string {
	return fmt.Sprintf("a2a.%s.*.hb.>", capability)
}

// AllHeartbeatsWildcard returns a wildcard subject for all heartbeats:
//
//	a2a.*.*.hb.>
func AllHeartbeatsWildcard() string {
	return "a2a.*.*.hb.>"
}
