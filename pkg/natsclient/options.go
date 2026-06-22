// Package natsclient implements the a2aclient.Transport interface using NATS
// as the underlying transport.
package natsclient

import (
	"time"

	"github.com/IchiroFan/a2a-nats/pkg/codec"
	"github.com/IchiroFan/a2a-nats/pkg/registry"
	"github.com/nats-io/nats.go"
)

// ClientOptions holds configuration for the NATS Transport client.
//
// NATS connection can be configured in two ways:
//  1. Provide a pre-existing connection via WithNATSConnection. The caller
//     retains ownership; Transport.Destroy() will not close it.
//  2. Set NATS connection parameters (WithNATSURL, WithNATSCreds,
//     WithNATSUserInfo) and let the Transport create the connection lazily
//     on first use. Transport.Destroy() will close it.
type ClientOptions struct {
	Codec          codec.Codec
	RequestTimeout time.Duration // default 30s
	StreamTimeout  time.Duration // default 5min
	Registry       *registry.Repository
	LocalRegistry  *registry.LocalRegistry

	// NATS connection configuration (for lazy init when NATSConn is nil).
	NATSURL   string
	NATSCreds string
	NATSUser  string
	NATSPass  string

	// NATSConn is a pre-existing NATS connection. When set, it takes
	// priority over URL/creds/user/pass options. The caller retains
	// ownership — Destroy() will not close it.
	NATSConn *nats.Conn

	// NATSName is the client name for the NATS connection.
	NATSName string

	// NATSErrorHandler handles async NATS errors (permissions, etc.).
	// subject and queue identify the subscription involved (may be empty).
	NATSErrorHandler func(err error, subject, queue string)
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

// --- NATS connection options ---

// WithNATSURL sets the NATS server URL.
// Default: nats://localhost:4222
func WithNATSURL(url string) Option {
	return func(o *ClientOptions) {
		o.NATSURL = url
	}
}

// WithNATSCreds sets the path to a NATS credentials file (.creds).
// This takes priority over WithNATSUserInfo if both are set.
func WithNATSCreds(path string) Option {
	return func(o *ClientOptions) {
		o.NATSCreds = path
	}
}

// WithNATSUserInfo sets NATS username and password for authentication.
// Lower priority than WithNATSCreds.
func WithNATSUserInfo(user, pass string) Option {
	return func(o *ClientOptions) {
		o.NATSUser = user
		o.NATSPass = pass
	}
}

// WithNATSConnection passes a pre-existing NATS connection to the Transport.
//
// When set, the Transport uses this connection instead of creating one
// from URL/credentials options. The caller is responsible for closing it;
// Transport.Destroy() will not close an externally-owned connection.
func WithNATSConnection(nc *nats.Conn) Option {
	return func(o *ClientOptions) {
		o.NATSConn = nc
	}
}

// WithNATSName sets the client name for the NATS connection.
// This is passed as nats.Name to nats.Connect.
func WithNATSName(name string) Option {
	return func(o *ClientOptions) {
		o.NATSName = name
	}
}

// WithNATSErrorHandler sets the async NATS error handler.
// The handler receives the error, subject, and queue group of the
// subscription involved (subject and queue may be empty for
// connection-level errors).
func WithNATSErrorHandler(h func(err error, subject, queue string)) Option {
	return func(o *ClientOptions) {
		o.NATSErrorHandler = h
	}
}

func defaultClientOptions() *ClientOptions {
	return &ClientOptions{
		RequestTimeout: 30 * time.Second,
		StreamTimeout:  5 * time.Minute,
		Codec:          codec.NewJSONCodec(),
	}
}
