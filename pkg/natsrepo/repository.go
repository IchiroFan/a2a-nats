// Package natsrepo provides a managed registry.Repository that owns its NATS
// connection, with a Close method to clean up the connection when done.
//
// This is a convenience wrapper around pkg/registry that handles NATS connection
// lifecycle automatically. Use New to create a Repository with a managed
// connection, or NewFromConn to reuse an existing connection.
package natsrepo

import (
	"fmt"
	"time"

	"github.com/IchiroFan/a2a-nats/pkg/registry"
	"github.com/nats-io/nats.go"
)

// Config configures a Repository that creates its own NATS connection.
//
// When using New, the NATS connection is owned by the returned Repository.
// Use NewFromConn to reuse an existing connection instead.
type Config struct {
	NATSURL           string
	NATSCreds         string
	NATSUser          string
	NATSPass          string
	StreamName        string
	MaxAge            time.Duration
	HeartbeatInterval time.Duration
}

// Repository wraps registry.Repository with NATS connection lifecycle.
//
// The embedded *registry.Repository provides all registry operations
// (Register, Deregister, List, Search, etc.). Call Close to release
// the NATS connection if it was created by New.
type Repository struct {
	*registry.Repository
	nc       *nats.Conn
	ownsConn bool
}

// New creates a Repository that manages its own NATS connection.
//
//	repo, err := natsrepo.New(&natsrepo.Config{
//	    NATSURL: "nats://localhost:4222",
//	})
//	defer repo.Close()
//
// The NATS connection is closed when repo.Close() is called.
func New(config *Config) (*Repository, error) {
	var natsOpts []nats.Option
	natsOpts = append(natsOpts,
		nats.Name("a2a-agent-repo"),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
	)

	if config.NATSCreds != "" {
		natsOpts = append(natsOpts, nats.UserCredentials(config.NATSCreds))
	} else if config.NATSUser != "" && config.NATSPass != "" {
		natsOpts = append(natsOpts, nats.UserInfo(config.NATSUser, config.NATSPass))
	}

	url := config.NATSURL
	if url == "" {
		url = nats.DefaultURL
	}

	nc, err := nats.Connect(url, natsOpts...)
	if err != nil {
		return nil, fmt.Errorf("connect to NATS for repository: %w", err)
	}

	var repoOpts []registry.RepositoryOption
	if config.StreamName != "" {
		repoOpts = append(repoOpts, registry.WithStreamName(config.StreamName))
	}
	if config.MaxAge > 0 {
		repoOpts = append(repoOpts, registry.WithMaxAge(config.MaxAge))
	}
	if config.HeartbeatInterval > 0 {
		repoOpts = append(repoOpts, registry.WithHeartbeatInterval(config.HeartbeatInterval))
	}

	repo, err := registry.NewRepository(nc, repoOpts...)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("create repository: %w", err)
	}

	return &Repository{Repository: repo, nc: nc, ownsConn: true}, nil
}

// NewFromConn creates a Repository that reuses an existing NATS connection.
// The caller retains ownership of the connection and must close it.
//
//	repo, err := natsrepo.NewFromConn(nc,
//	    registry.WithMaxAge(90*time.Second),
//	)
func NewFromConn(nc *nats.Conn, opts ...registry.RepositoryOption) (*Repository, error) {
	repo, err := registry.NewRepository(nc, opts...)
	if err != nil {
		return nil, err
	}
	return &Repository{Repository: repo, nc: nc}, nil
}

// Close closes the NATS connection if it was created by New.
// It is safe to call multiple times. When the Repository was created with
// NewFromConn, Close is a no-op.
func (r *Repository) Close() error {
	if r.ownsConn && r.nc != nil {
		r.nc.Close()
	}
	return nil
}
