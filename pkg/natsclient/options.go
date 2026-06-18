package natsclient

import (
	"time"

	"github.com/IchiroFan/a2a-nats/pkg/codec"
	"github.com/IchiroFan/a2a-nats/pkg/registry"
)

// ClientOptions holds configuration for the NATS Transport client.
type ClientOptions struct {
	Codec          codec.Codec
	RequestTimeout time.Duration // default 30s
	StreamTimeout  time.Duration // default 5min
	Registry       *registry.Repository
	LocalRegistry  *registry.LocalRegistry
}

// Option is a functional option for configuring the Transport.
type Option func(*ClientOptions)

// WithCodec sets the codec for message serialization.
func WithCodec(c codec.Codec) Option {
	return func(o *ClientOptions) {
		o.Codec = c
	}
}

// WithRequestTimeout sets the timeout for synchronous requests.
func WithRequestTimeout(d time.Duration) Option {
	return func(o *ClientOptions) {
		o.RequestTimeout = d
	}
}

// WithStreamTimeout sets the timeout for streaming operations.
func WithStreamTimeout(d time.Duration) Option {
	return func(o *ClientOptions) {
		o.StreamTimeout = d
	}
}

// WithRegistry sets the Agent Repository for service discovery.
func WithRegistry(repo *registry.Repository) Option {
	return func(o *ClientOptions) {
		o.Registry = repo
	}
}

// WithLocalRegistry sets the local cache for discovered Agents.
func WithLocalRegistry(lr *registry.LocalRegistry) Option {
	return func(o *ClientOptions) {
		o.LocalRegistry = lr
	}
}

func defaultClientOptions() *ClientOptions {
	return &ClientOptions{
		RequestTimeout: 30 * time.Second,
		StreamTimeout:  5 * time.Minute,
		Codec:          codec.NewJSONCodec(),
	}
}
