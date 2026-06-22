package natsserver

import (
	"log/slog"
	"strings"
	"time"

	"github.com/IchiroFan/a2a-nats/pkg/codec"
	"github.com/IchiroFan/a2a-nats/pkg/registry"
	"github.com/nats-io/nats.go"
)

// ServerOptions holds configuration for the NATS Transport Server.
type ServerOptions struct {
	AgentID           string
	InstanceID        string // optional, auto-generated if empty
	Version           string
	Capabilities      []string
	HeartbeatInterval time.Duration // default 25s
	Codec             codec.Codec
	Registry          *registry.Repository

	// NATS connection (optional — if NATSConn is set, it's used directly;
	// otherwise one is created from URL/creds/user/pass).
	NATSURL   string
	NATSCreds string
	NATSUser  string
	NATSPass  string
	NATSConn  *nats.Conn // pre-existing connection (bypasses internal creation)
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

// --- NATS connection options ---

// WithNATSURL sets the NATS server URL.
// Default: nats://localhost:4222
func WithNATSURL(url string) ServerOption {
	return func(o *ServerOptions) {
		o.NATSURL = url
	}
}

// WithNATSCredentials sets the path to a NATS credentials file (.creds).
// This takes priority over WithNATSUserInfo if set.
func WithNATSCredentials(path string) ServerOption {
	return func(o *ServerOptions) {
		o.NATSCreds = path
	}
}

// WithNATSUserInfo sets NATS username and password for authentication.
// Lower priority than WithNATSCredentials.
func WithNATSUserInfo(user, pass string) ServerOption {
	return func(o *ServerOptions) {
		o.NATSUser = user
		o.NATSPass = pass
	}
}

// WithNATSConn passes a pre-existing NATS connection to the server.
// When set, the server uses this connection instead of creating one
// from URL/credentials options. The caller is responsible for closing it.
func WithNATSConn(conn *nats.Conn) ServerOption {
	return func(o *ServerOptions) {
		o.NATSConn = conn
	}
}

func defaultServerOptions() *ServerOptions {
	return &ServerOptions{
		HeartbeatInterval: 25 * time.Second,
		Codec:             codec.NewJSONCodec(),
	}
}

// createNATSConn builds a NATS connection from ServerOptions.
func createNATSConn(o *ServerOptions) (*nats.Conn, error) {
	var natsOpts []nats.Option
	natsOpts = append(natsOpts,
		nats.Name("a2a-agent-"+o.AgentID),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
	)

	// Error handler – surfaces permissions violations at warning, others at error.
	natsOpts = append(natsOpts, nats.ErrorHandler(func(conn *nats.Conn, sub *nats.Subscription, err error) {
		if strings.Contains(err.Error(), "permissions violation") {
			if sub != nil {
				slog.Warn("NATS permission denied",
					"subject", sub.Subject,
					"queue", sub.Queue,
				)
			} else {
				slog.Warn("NATS permission denied", "error", err)
			}
		} else {
			slog.Error("NATS connection error", "error", err)
		}
	}))

	if o.NATSCreds != "" {
		natsOpts = append(natsOpts, nats.UserCredentials(o.NATSCreds))
	} else if o.NATSUser != "" && o.NATSPass != "" {
		natsOpts = append(natsOpts, nats.UserInfo(o.NATSUser, o.NATSPass))
	}

	url := o.NATSURL
	if url == "" {
		url = nats.DefaultURL
	}

	conn, err := nats.Connect(url, natsOpts...)
	if err != nil {
		return nil, err
	}
	return conn, nil
}
