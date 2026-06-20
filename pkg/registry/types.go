package registry

import (
	"encoding/json"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
)
// InstanceEntry represents a heartbeat entry published to the Stream.
type InstanceEntry struct {
	InstanceID string         `json:"instanceId"`
	AgentID    string         `json:"agentId"`
	Card       *a2a.AgentCard `json:"card"`
	Skills     []string       `json:"skills"`
	Version    string         `json:"version"`
	StartedAt  time.Time      `json:"startedAt"`
	Revision   int64          `json:"revision"` // Agent Card version
	HBSubject  string         `json:"-"`        // Internal: NATS subject this heartbeat came from
}

// AgentEntry represents an aggregated Agent entry (with all instances).
type AgentEntry struct {
	AgentID      string         `json:"agentId"`
	Card         *a2a.AgentCard `json:"card"`
	Revision     int64          `json:"revision"`
	Instances    []InstanceInfo `json:"instances"`
	Capabilities []string       `json:"capabilities"`
	Version      string         `json:"version"`
	Status       string         `json:"status"` // online | partial | offline
}

// InstanceInfo represents a summary of an instance.
type InstanceInfo struct {
	InstanceID string    `json:"instanceId"`
	Subject    string    `json:"subject"` // instance direct subject
	StartedAt  time.Time `json:"startedAt"`
}

// AgentFilter represents search filter criteria.
type AgentFilter struct {
	Capability string   // filter by capability
	Version    string   // filter by version
	AgentID    string   // filter by Agent ID
	Tags       []string // filter by tags
}

// CachedEntry is the local cache entry for an Agent.
type CachedEntry struct {
	Card      *a2a.AgentCard
	Revision  int64
	Instances []InstanceInfo
	UpdatedAt time.Time
}

// RepositoryOptions holds configuration for the Agent Repository.
type RepositoryOptions struct {
	StreamName        string        // default "A2A_REGISTRY"
	MaxAge            time.Duration // default 90s (heartbeat max lifetime)
	HeartbeatInterval time.Duration // default 25s (heartbeat publish interval)
	Codec             Codec
}

// Codec is the serialization/deserialization interface used by registry.
type Codec interface {
	Marshal(v any) ([]byte, error)
	Unmarshal(data []byte, v any) error
}

// RepositoryOption is a functional option for configuring Repository.
type RepositoryOption func(*RepositoryOptions)

// WithStreamName sets the JetStream stream name.
func WithStreamName(name string) RepositoryOption {
	return func(o *RepositoryOptions) {
		o.StreamName = name
	}
}

// WithMaxAge sets the heartbeat max age.
func WithMaxAge(d time.Duration) RepositoryOption {
	return func(o *RepositoryOptions) {
		o.MaxAge = d
	}
}

// WithHeartbeatInterval sets the heartbeat publish interval.
func WithHeartbeatInterval(d time.Duration) RepositoryOption {
	return func(o *RepositoryOptions) {
		o.HeartbeatInterval = d
	}
}

// WithCodec sets the codec for serialization.
func WithCodec(c Codec) RepositoryOption {
	return func(o *RepositoryOptions) {
		o.Codec = c
	}
}

// jsonCodec implements Codec using encoding/json.
type jsonCodec struct{}

func (jsonCodec) Marshal(v any) ([]byte, error) {
	return json.Marshal(v)
}

func (jsonCodec) Unmarshal(data []byte, v any) error {
	return json.Unmarshal(data, v)
}

// defaultCodec is the shared default JSON codec.
var defaultCodec Codec = jsonCodec{}

func defaultRepositoryOptions() *RepositoryOptions {
	return &RepositoryOptions{
		StreamName:        "A2A_REGISTRY",
		MaxAge:            90 * time.Second,
		HeartbeatInterval: 25 * time.Second,
		Codec:             defaultCodec,
	}
}
