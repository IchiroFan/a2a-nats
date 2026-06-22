package natsserver

import (
	"context"
	"fmt"
	"strings"

	"github.com/IchiroFan/a2a-nats/pkg/codec"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv/push"
	"github.com/nats-io/nats.go"
)

// Compile-time check: NatsPushSender implements push.Sender.
var _ push.Sender = (*NatsPushSender)(nil)

// PushSenderConfig configures a NatsPushSender that creates its own NATS connection.
type PushSenderConfig struct {
	NATSURL   string
	NATSCreds string
	NATSUser  string
	NATSPass  string
}

// NatsPushSender implements push.Sender by publishing events as NATS Pub/Sub
// messages. When a task state changes, it publishes the event to the notification
// subject specified in the PushConfig URL.
type NatsPushSender struct {
	nc       *nats.Conn
	ownsConn bool
	codec    codec.Codec
}

// PushSenderOption configures a NatsPushSender.
type PushSenderOption func(*NatsPushSender)

// WithPushSenderCodec sets the codec for push event serialization.
func WithPushSenderCodec(c codec.Codec) PushSenderOption {
	return func(s *NatsPushSender) {
		s.codec = c
	}
}

// NewPushSender creates a new NatsPushSender that manages its own NATS connection.
//
//	sender, err := natsserver.NewPushSender(&natsserver.PushSenderConfig{
//	    NATSURL: "nats://localhost:4222",
//	})
//
// The NATS connection is closed when sender.Close() is called.
func NewPushSender(config *PushSenderConfig, opts ...PushSenderOption) (*NatsPushSender, error) {
	var natsOpts []nats.Option
	natsOpts = append(natsOpts,
		nats.Name("a2a-push-sender"),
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
		return nil, fmt.Errorf("connect to NATS: %w", err)
	}

	s := &NatsPushSender{nc: nc, ownsConn: true, codec: codec.NewJSONCodec()}
	for _, opt := range opts {
		opt(s)
	}
	return s, nil
}

// NewPushSenderFromConn creates a NatsPushSender that reuses an existing NATS
// connection. The caller retains ownership of the connection and must close it.
func NewPushSenderFromConn(nc *nats.Conn, opts ...PushSenderOption) *NatsPushSender {
	s := &NatsPushSender{nc: nc, codec: codec.NewJSONCodec()}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// SendPush marshals the event using the configured codec and publishes it
// to the NATS subject from config.URL. The URL may optionally have a "nats://"
// prefix, which is stripped before publishing.
func (s *NatsPushSender) SendPush(_ context.Context, config *a2a.PushConfig, event a2a.Event) error {
	data, err := s.codec.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal push event: %w", err)
	}
	// config.URL contains the NATS subject with optional "nats://" prefix
	subject := strings.TrimPrefix(config.URL, "nats://")
	return s.nc.Publish(subject, data)
}

// Close closes the NATS connection if it was created by NewPushSender.
// It is safe to call multiple times. When the sender was created with
// NewPushSenderFromConn, Close is a no-op.
func (s *NatsPushSender) Close() error {
	if s.ownsConn && s.nc != nil {
		s.nc.Close()
	}
	return nil
}
