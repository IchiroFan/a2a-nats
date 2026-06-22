package natsclient

import (
	"fmt"

	"github.com/nats-io/nats.go"
)

// NewNATSConn creates a NATS connection from natsclient configuration options.
//
// It supports the following options:
//   - WithNATSURL — NATS server URL (default: nats://localhost:4222)
//   - WithNATSCreds — path to credentials file
//   - WithNATSUserInfo — username/password
//   - WithNATSConnection — pre-existing connection (returned as-is)
//   - WithNATSName — client name for nats.Name
//   - WithNATSErrorHandler — async error handler
//
// If WithNATSConnection is provided with a non-nil connection, it is returned
// directly without creating a new one. The caller retains ownership.
//
// Otherwise, a new connection is created from URL/credentials options. The
// caller is responsible for closing it.
//
// Example:
//
//	nc, err := natsclient.NewNATSConn(
//	    natsclient.WithNATSURL("nats://localhost:4222"),
//	    natsclient.WithNATSCreds("/path/to/creds"),
//	    natsclient.WithNATSName("my-app"),
//	    natsclient.WithNATSErrorHandler(func(err error, subject, queue string) {
//	        slog.Warn("NATS error", "error", err, "subject", subject)
//	    }),
//	)
func NewNATSConn(opts ...Option) (*nats.Conn, error) {
	o := defaultClientOptions()
	for _, opt := range opts {
		opt(o)
	}

	// Priority 1: Use pre-existing connection from WithNATSConnection.
	if o.NATSConn != nil {
		return o.NATSConn, nil
	}

	// Priority 2: Build connection from URL/credentials options.
	var natsOpts []nats.Option
	natsOpts = append(natsOpts,
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
	)
	if o.NATSName != "" {
		natsOpts = append(natsOpts, nats.Name(o.NATSName))
	}
	if o.NATSErrorHandler != nil {
		h := o.NATSErrorHandler
		natsOpts = append(natsOpts, nats.ErrorHandler(func(conn *nats.Conn, sub *nats.Subscription, err error) {
			subject := ""
			queue := ""
			if sub != nil {
				subject = sub.Subject
				queue = sub.Queue
			}
			h(err, subject, queue)
		}))
	}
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
		return nil, fmt.Errorf("natsclient: connect: %w", err)
	}
	return conn, nil
}
