package natsserver

import (
	"time"

	"github.com/IchiroFan/a2a-nats/pkg/codec"
	"github.com/IchiroFan/a2a-nats/pkg/registry"
)

// ServerOptions holds configuration for the NATS Transport Server.
type ServerOptions struct {
	AgentID           string
	InstanceID        string   // optional, auto-generated if empty
	Version           string
	Capabilities      []string
	HeartbeatInterval time.Duration // default 25s
	Codec             codec.Codec
	Registry          *registry.Repository
}

// ServerOption is a functional option for configuring Server.
type ServerOption func(*ServerOptions)

// WithAgentID sets the Agent ID.
func WithAgentID(id string) ServerOption {
	return func(o *ServerOptions) {
		o.AgentID = id
	}
}

// WithInstanceID sets the instance ID.
func WithInstanceID(id string) ServerOption {
	return func(o *ServerOptions) {
		o.InstanceID = id
	}
}

// WithVersion sets the Agent version.
func WithVersion(ver string) ServerOption {
	return func(o *ServerOptions) {
		o.Version = ver
	}
}

// WithCapabilities sets the Agent capabilities.
func WithCapabilities(caps ...string) ServerOption {
	return func(o *ServerOptions) {
		o.Capabilities = caps
	}
}

// WithHeartbeatInterval sets the heartbeat publish interval.
func WithHeartbeatInterval(d time.Duration) ServerOption {
	return func(o *ServerOptions) {
		o.HeartbeatInterval = d
	}
}

// WithCodec sets the codec for message serialization.
func WithCodec(c codec.Codec) ServerOption {
	return func(o *ServerOptions) {
		o.Codec = c
	}
}

// WithRegistry sets the Agent Repository.
func WithRegistry(repo *registry.Repository) ServerOption {
	return func(o *ServerOptions) {
		o.Registry = repo
	}
}

func defaultServerOptions() *ServerOptions {
	return &ServerOptions{
		HeartbeatInterval: 25 * time.Second,
		Codec:             codec.NewJSONCodec(),
	}
}
