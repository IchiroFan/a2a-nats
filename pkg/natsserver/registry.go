package natsserver

import (
	"fmt"
	"time"

	"github.com/IchiroFan/a2a-nats/pkg/registry"
	"github.com/nats-io/nats.go"
)

// RepoConfig configures a registry.Repository that creates its own NATS connection.
//
// When using NewRepository, the NATS connection is owned by the returned repository.
// Use NewRepositoryFromConn to reuse an existing connection instead.
type RepoConfig struct {
	NATSURL           string
	NATSCreds         string
	NATSUser          string
	NATSPass          string
	StreamName        string
	MaxAge            time.Duration
	HeartbeatInterval time.Duration
}

// NewRepository creates a registry.Repository that manages its own NATS connection.
//
//	repo, err := natsserver.NewRepository(&natsserver.RepoConfig{
//	    NATSURL: "nats://localhost:4222",
//	})
//
// The underlying NATS connection lives as long as the Repository is alive.
// Use NewRepositoryFromConn if you need explicit control over the connection lifecycle.
func NewRepository(config *RepoConfig) (*registry.Repository, error) {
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

	return repo, nil
}

// NewRepositoryFromConn creates a registry.Repository that reuses an existing
// NATS connection. The caller retains ownership of the connection and must close it.
//
//	repo, err := natsserver.NewRepositoryFromConn(nc,
//	    registry.WithMaxAge(90*time.Second),
//	)
func NewRepositoryFromConn(nc *nats.Conn, opts ...registry.RepositoryOption) (*registry.Repository, error) {
	return registry.NewRepository(nc, opts...)
}
