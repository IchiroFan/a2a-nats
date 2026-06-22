// Package natsclient implements the a2aclient.Transport interface using NATS
// as the underlying transport.
package natsclient

import (
	"fmt"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/nats-io/nats.go"
)

// PushSubscriber subscribes to a NATS notification subject and dispatches
// a2a.Event messages to the provided handler function. It handles message
// deserialization and error propagation, providing a clean callback-based
// API over raw NATS subscriptions.
//
// Lifecycle:
//
//	1. Create via NewPushSubscriber (subscribes automatically, or call Subscribe)
//	2. Process events via DrainNotifications
//	3. Clean up via Close
type PushSubscriber struct {
	nc       *nats.Conn
	ownsConn bool
	sub      *nats.Subscription
	opts     *pushSubscriberOptions
}

// pushSubscriberOptions holds all configurable options for a PushSubscriber.
type pushSubscriberOptions struct {
	natsConn     *nats.Conn // pre-existing connection (caller-owned)
	subject      string
	errorHandler func(error)
	drainTimeout time.Duration
	natsURL      string
	natsCreds    string
	natsUser     string
	natsPass     string
}

// PushSubscriberOption configures a PushSubscriber.
type PushSubscriberOption func(*pushSubscriberOptions)

// defaultPushSubscriberOptions returns the default configuration.
func defaultPushSubscriberOptions() *pushSubscriberOptions {
	return &pushSubscriberOptions{
		drainTimeout: 500 * time.Millisecond,
	}
}

// ---------------------------------------------------------------------------
// Functional options
// ---------------------------------------------------------------------------

// WithPushSubject sets the NATS notification subject to subscribe to.
// This is required; DrainNotifications returns an error if unset.
//
// The subject is typically of the form "a2a.notify.<agentId>", which matches
// the subject used by NatsPushSender when publishing push events.
func WithPushSubject(subject string) PushSubscriberOption {
	return func(o *pushSubscriberOptions) {
		o.subject = subject
	}
}

// WithPushErrorHandler sets the error handler. It is called for non-fatal
// errors during event processing (unmarshal failures, handler errors, etc.).
// If not set, non-fatal errors are silently skipped and processing continues.
func WithPushErrorHandler(h func(error)) PushSubscriberOption {
	return func(o *pushSubscriberOptions) {
		o.errorHandler = h
	}
}

// WithPushDrainTimeout sets the per-message timeout used by DrainNotifications.
// After the timeout expires without a new message, DrainNotifications returns
// normally. Default: 500ms.
func WithPushDrainTimeout(d time.Duration) PushSubscriberOption {
	return func(o *pushSubscriberOptions) {
		o.drainTimeout = d
	}
}

// WithPushNATSURL sets the NATS server URL for lazy connection creation.
// Only used when no pre-existing connection is provided via WithNATSConn.
// Default: nats.DefaultURL.
func WithPushNATSURL(url string) PushSubscriberOption {
	return func(o *pushSubscriberOptions) {
		o.natsURL = url
	}
}

// WithPushNATSCreds sets the path to a NATS credentials file (.creds) for
// lazy connection creation. Only used when no pre-existing connection is
// provided via WithNATSConn.
func WithPushNATSCreds(path string) PushSubscriberOption {
	return func(o *pushSubscriberOptions) {
		o.natsCreds = path
	}
}

// WithPushNATSUserInfo sets NATS username and password for lazy connection
// creation. Only used when no pre-existing connection is provided via
// WithNATSConn. Lower priority than WithPushNATSCreds.
func WithPushNATSUserInfo(user, pass string) PushSubscriberOption {
	return func(o *pushSubscriberOptions) {
		o.natsUser = user
		o.natsPass = pass
	}
}

// WithNATSConn provides a pre-existing NATS connection. The caller retains
// ownership; Close() will not close it. When set, all NATS URL options
// (WithPushNATSURL, WithPushNATSCreds, WithPushNATSUserInfo) are ignored.
func WithNATSConn(nc *nats.Conn) PushSubscriberOption {
	return func(o *pushSubscriberOptions) {
		o.natsConn = nc
	}
}

// ---------------------------------------------------------------------------
// Constructor
// ---------------------------------------------------------------------------

// NewPushSubscriber creates a new PushSubscriber.
//
// The caller must provide a NATS connection (via WithNATSConn) or NATS URL
// options (WithPushNATSURL, etc.) for lazy connection creation.
//
// Two usage patterns matching the design intent:
//
// Way 1 — With existing NATS connection:
//
//	sub, err := natsclient.NewPushSubscriber(
//	    natsclient.WithNATSConn(nc),
//	    natsclient.WithPushSubject("a2a.notify.my-agent"),
//	    natsclient.WithPushErrorHandler(myErrorHandler),
//	)
//
// Way 2 — With connection from options:
//
//	sub, err := natsclient.NewPushSubscriber(
//	    natsclient.WithPushSubject("a2a.notify.my-agent"),
//	    natsclient.WithPushNATSURL("nats://localhost:4222"),
//	)
func NewPushSubscriber(opts ...PushSubscriberOption) (*PushSubscriber, error) {
	o := defaultPushSubscriberOptions()
	for _, opt := range opts {
		opt(o)
	}

	if o.subject == "" {
		return nil, fmt.Errorf("natsclient: push subject is required (use WithPushSubject)")
	}

	s := &PushSubscriber{
		opts: o,
	}

	// Priority 1: Use pre-existing connection from WithNATSConn.
	if o.natsConn != nil {
		s.nc = o.natsConn
		s.ownsConn = false
		return s, nil
	}

	// Priority 2: No NATS connection provided — require NATS URL options.
	if o.natsURL == "" && o.natsCreds == "" && o.natsUser == "" && o.natsPass == "" {
		return nil, fmt.Errorf("natsclient: no NATS connection or URL configured; use WithNATSConn or WithPushNATSURL")
	}

	// Priority 3: Build NATS connection from URL/credentials options.
	var natsOpts []nats.Option
	natsOpts = append(natsOpts,
		nats.Name("a2a-push-subscriber"),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
	)
	if o.natsCreds != "" {
		natsOpts = append(natsOpts, nats.UserCredentials(o.natsCreds))
	} else if o.natsUser != "" && o.natsPass != "" {
		natsOpts = append(natsOpts, nats.UserInfo(o.natsUser, o.natsPass))
	}

	url := o.natsURL
	if url == "" {
		url = nats.DefaultURL
	}

	conn, err := nats.Connect(url, natsOpts...)
	if err != nil {
		return nil, fmt.Errorf("natsclient: connect to NATS: %w", err)
	}

	s.nc = conn
	s.ownsConn = true
	return s, nil
}

// NewPushSubscriberWithConn creates a PushSubscriber from an existing NATS
// connection and error handler. This is a convenience constructor for the
// common case where the caller already has a NATS connection.
//
//	sub, err := natsclient.NewPushSubscriberWithConn(nc, myErrorHandler,
//	    natsclient.WithPushSubject("a2a.notify.my-agent"),
//	)
func NewPushSubscriberWithConn(nc *nats.Conn, errorHandler func(error), opts ...PushSubscriberOption) (*PushSubscriber, error) {
	// Merge connection and error handler with provided opts.
	allOpts := append([]PushSubscriberOption{
		WithNATSConn(nc),
		func(o *pushSubscriberOptions) {
			o.errorHandler = errorHandler
		},
	}, opts...)

	return NewPushSubscriber(allOpts...)
}

// ---------------------------------------------------------------------------
// NATS connection accessor
// ---------------------------------------------------------------------------

// getConn returns the NATS connection or an error if not configured.
func (s *PushSubscriber) getConn() (*nats.Conn, error) {
	if s.nc != nil {
		return s.nc, nil
	}
	return nil, fmt.Errorf("natsclient: no NATS connection configured; use WithNATSConn or NATS URL options")
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

// Subject returns the notification subject this subscriber is configured for.
func (s *PushSubscriber) Subject() string {
	return s.opts.subject
}

// Subscribe subscribes to the notification subject. Safe to call multiple
// times — subsequent calls are no-ops if already subscribed.
func (s *PushSubscriber) Subscribe() error {
	if s.sub != nil {
		return nil // already subscribed
	}

	nc, err := s.getConn()
	if err != nil {
		return err
	}

	sub, err := nc.SubscribeSync(s.opts.subject)
	if err != nil {
		return fmt.Errorf("natsclient: subscribe to %q: %w", s.opts.subject, err)
	}
	s.sub = sub
	return nil
}

// Unsubscribe cancels the subscription. Safe to call multiple times —
// subsequent calls are no-ops if not subscribed.
func (s *PushSubscriber) Unsubscribe() error {
	if s.sub == nil {
		return nil
	}
	err := s.sub.Unsubscribe()
	s.sub = nil
	if err != nil {
		return fmt.Errorf("natsclient: unsubscribe: %w", err)
	}
	return nil
}

// DrainNotifications subscribes (if not already subscribed) and processes
// pending push notification events. It reads available messages until the
// drain timeout expires without receiving a new message.
//
// Each incoming NATS message is deserialized from JSON into an a2a.Event
// and dispatched to the provided handler. If the handler returns an error,
// or if deserialization fails, the error handler (if configured via
// WithPushErrorHandler) is called and processing continues with the next
// message.
//
// The handler receives the parsed a2a.Event value. The concrete type may be
// *a2a.Task, *a2a.Message, *a2a.TaskStatusUpdateEvent, or
// *a2a.TaskArtifactUpdateEvent, depending on the payload.
//
// Example:
//
//	err = sub.DrainNotifications(func(event a2a.Event) error {
//	    switch e := event.(type) {
//	    case *a2a.Task:
//	        fmt.Printf("Task %s is now %s\n", e.ID, e.Status.State)
//	    case *a2a.TaskStatusUpdateEvent:
//	        fmt.Printf("Task %s status: %s\n", e.TaskID, e.Status.State)
//	    }
//	    return nil
//	})
func (s *PushSubscriber) DrainNotifications(handler func(a2a.Event) error) error {
	if err := s.Subscribe(); err != nil {
		return err
	}

	for {
		msg, err := s.sub.NextMsg(s.opts.drainTimeout)
		if err != nil {
			// Timeout or subscription closed — normal termination.
			return nil
		}

		event, err := parseEvent(msg.Data)
		if err != nil {
			s.handleError(fmt.Errorf("natsclient: parse push event: %w", err))
			continue
		}

		if err := handler(event); err != nil {
			s.handleError(fmt.Errorf("natsclient: push event handler: %w", err))
			continue
		}
	}
}

// Close cleans up the subscription and the NATS connection if it was
// created by the subscriber (i.e., when using WithPushNATSURL rather than
// WithNATSConn). Safe to call multiple times.
func (s *PushSubscriber) Close() error {
	_ = s.Unsubscribe()

	if s.ownsConn && s.nc != nil {
		s.nc.Close()
		s.nc = nil
	}
	return nil
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

// handleError calls the configured error handler if set.
func (s *PushSubscriber) handleError(err error) {
	if s.opts.errorHandler != nil {
		s.opts.errorHandler(err)
	}
}
