// Package natsclient implements the a2aclient.Transport interface using NATS as the underlying transport.
package natsclient

import (
	"context"
	"fmt"
	"iter"
	"log/slog"
	"strings"
	"sync"

	"github.com/IchiroFan/a2a-nats/pkg/a2anats"
	"github.com/IchiroFan/a2a-nats/pkg/codec"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

// Transport implements a2aclient.Transport using NATS as the underlying transport.
// It wraps NATS Request/Reply and Pub/Sub to provide the A2A protocol operations.
//
// NATS connection lifecycle:
//   - If created via NewTransport(conn, opts...), the caller owns the connection.
//   - If created via NewTransportFactory(opts...), the Transport creates the
//     NATS connection lazily on first use and owns it (Destroy() will close it).
//   - If opts include WithNATSConnection(nc), the caller retains ownership.
type Transport struct {
	conn    *nats.Conn
	connOwned bool
	connMu  sync.Mutex

	js             nats.JetStreamContext
	codec          codec.Codec
	opts           *ClientOptions
	defaultSubject string // pre-resolved subject from AgentCard URL
	capability     string // capability part from parsed subject
	agentID        string // agent ID part from parsed subject
}

// NewTransport creates a new NATS Transport client from a pre-existing NATS connection.
// The caller retains ownership of the connection; Transport.Destroy() will not close it.
func NewTransport(conn *nats.Conn, opts ...Option) *Transport {
	o := defaultClientOptions()
	for _, opt := range opts {
		opt(o)
	}

	js, _ := conn.JetStream()

	return &Transport{
		conn:  conn,
		js:    js,
		codec: o.Codec,
		opts:  o,
	}
}

// Compile-time interface check
var _ a2aclient.Transport = (*Transport)(nil)

// getConn ensures the NATS connection is established and returns it.
//
// When called for the first time with no pre-existing connection, it creates
// one from the options (NATSURL, NATSCreds, NATSUser, NATSPass). Subsequent
// calls return the cached connection. This is safe for concurrent use.
func (t *Transport) getConn() (*nats.Conn, error) {
	t.connMu.Lock()
	defer t.connMu.Unlock()

	if t.conn != nil {
		return t.conn, nil
	}

	// Use pre-existing connection from options if provided.
	if t.opts.NATSConn != nil {
		t.conn = t.opts.NATSConn
		t.connOwned = false
		t.js, _ = t.conn.JetStream()
		return t.conn, nil
	}

	// No connection configured.
	if t.opts.NATSURL == "" {
		return nil, fmt.Errorf("natsclient: NATS URL not configured; use WithNATSURL, WithNATSConnection, or pass a *nats.Conn to NewTransport")
	}

	// Build NATS connection from options.
	var natsOpts []nats.Option
	natsOpts = append(natsOpts,
		nats.Name("a2a-nats-client"),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
	)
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

	if t.opts.NATSCreds != "" {
		natsOpts = append(natsOpts, nats.UserCredentials(t.opts.NATSCreds))
	} else if t.opts.NATSUser != "" && t.opts.NATSPass != "" {
		natsOpts = append(natsOpts, nats.UserInfo(t.opts.NATSUser, t.opts.NATSPass))
	}

	nc, err := nats.Connect(t.opts.NATSURL, natsOpts...)
	if err != nil {
		return nil, fmt.Errorf("natsclient: connect to NATS: %w", err)
	}

	t.conn = nc
	t.connOwned = true
	t.js, _ = nc.JetStream()
	return t.conn, nil
}

// --- Helper: doRequest ---

// doRequest is a helper that ensures the NATS connection is established,
// builds a NATS request message with standard headers, sends it, and
// checks for transport-level errors. It returns the raw reply message
// for caller-specific response parsing.
func (t *Transport) doRequest(subject string, data []byte, operation string) (*nats.Msg, error) {
	conn, err := t.getConn()
	if err != nil {
		return nil, err
	}

	natsMsg := nats.NewMsg(subject)
	natsMsg.Header.Set(a2anats.HeaderMsgID, uuid.New().String())
	natsMsg.Header.Set(a2anats.HeaderContentType, t.codec.ContentType())
	natsMsg.Header.Set(a2anats.HeaderOperation, operation)
	natsMsg.Data = data

	reply, err := conn.RequestMsg(natsMsg, t.opts.RequestTimeout)
	if err != nil {
		return nil, fmt.Errorf("nats request: %w", err)
	}
	if errHeader := reply.Header.Get(a2anats.HeaderError); errHeader != "" {
		return nil, fmt.Errorf("server error: %s", errHeader)
	}
	return reply, nil
}

// --- Synchronous Operations ---

// SendMessage sends a message to an Agent and waits for the response.
func (t *Transport) SendMessage(ctx context.Context, params a2aclient.ServiceParams, req *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	subject, err := t.resolveSubject(params)
	if err != nil {
		return nil, fmt.Errorf("resolve subject: %w", err)
	}

	data, err := t.codec.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	reply, err := t.doRequest(subject, data, "SendMessage")
	if err != nil {
		return nil, err
	}

	// Parse the response as Task (most common case)
	var task a2a.Task
	if err := t.codec.Unmarshal(reply.Data, &task); err == nil && task.ID != "" {
		return &task, nil
	}

	// Fall back to Message type
	var msg a2a.Message
	if err := t.codec.Unmarshal(reply.Data, &msg); err == nil && msg.ID != "" {
		return &msg, nil
	}

	return nil, fmt.Errorf("unable to parse response: %s", string(reply.Data))
}

// GetTask retrieves a Task by ID.
func (t *Transport) GetTask(ctx context.Context, params a2aclient.ServiceParams, req *a2a.GetTaskRequest) (*a2a.Task, error) {
	subject, err := t.resolveSubject(params)
	if err != nil {
		return nil, fmt.Errorf("resolve subject: %w", err)
	}

	data, err := t.codec.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	reply, err := t.doRequest(subject, data, "GetTask")
	if err != nil {
		return nil, err
	}

	var task a2a.Task
	if err := t.codec.Unmarshal(reply.Data, &task); err != nil {
		return nil, fmt.Errorf("parse task: %w (data: %s)", err, string(reply.Data))
	}
	return &task, nil
}

// ListTasks lists Tasks matching the request filter.
func (t *Transport) ListTasks(ctx context.Context, params a2aclient.ServiceParams, req *a2a.ListTasksRequest) (*a2a.ListTasksResponse, error) {
	subject, err := t.resolveSubject(params)
	if err != nil {
		return nil, fmt.Errorf("resolve subject: %w", err)
	}

	data, err := t.codec.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	reply, err := t.doRequest(subject, data, "ListTasks")
	if err != nil {
		return nil, err
	}

	var resp a2a.ListTasksResponse
	if err := t.codec.Unmarshal(reply.Data, &resp); err != nil {
		return nil, fmt.Errorf("parse list response: %w", err)
	}
	return &resp, nil
}

// CancelTask cancels a Task by ID.
func (t *Transport) CancelTask(ctx context.Context, params a2aclient.ServiceParams, req *a2a.CancelTaskRequest) (*a2a.Task, error) {
	subject, err := t.resolveSubject(params)
	if err != nil {
		return nil, fmt.Errorf("resolve subject: %w", err)
	}

	data, err := t.codec.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	reply, err := t.doRequest(subject, data, "CancelTask")
	if err != nil {
		return nil, err
	}

	var task a2a.Task
	if err := t.codec.Unmarshal(reply.Data, &task); err != nil {
		return nil, fmt.Errorf("parse task: %w", err)
	}
	return &task, nil
}

// --- Streaming Operations ---

// SendStreamingMessage sends a streaming message and returns an iterator of events.
func (t *Transport) SendStreamingMessage(ctx context.Context, params a2aclient.ServiceParams, req *a2a.SendMessageRequest) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		subject, err := t.resolveSubject(params)
		if err != nil {
			yield(nil, fmt.Errorf("resolve subject: %w", err))
			return
		}

		conn, err := t.getConn()
		if err != nil {
			yield(nil, err)
			return
		}

		// Create an Inbox subscription for streaming events.
		inbox := nats.NewInbox()
		sub, err := conn.SubscribeSync(inbox)
		if err != nil {
			yield(nil, fmt.Errorf("subscribe inbox: %w", err))
			return
		}
		defer sub.Unsubscribe()

		data, _ := t.codec.Marshal(req)
		natsMsg := nats.NewMsg(subject)
		natsMsg.Header.Set(a2anats.HeaderMsgID, uuid.New().String())
		natsMsg.Header.Set(a2anats.HeaderContentType, t.codec.ContentType())
		natsMsg.Header.Set(a2anats.HeaderCorrelationID, natsMsg.Header.Get(a2anats.HeaderMsgID))
		natsMsg.Data = data
		natsMsg.Header.Set(a2anats.HeaderOperation, "SendStreamingMessage")
		natsMsg.Reply = inbox

		// Publish directly instead of using RequestMsg to avoid double subscription.
		if err := conn.PublishMsg(natsMsg); err != nil {
			yield(nil, fmt.Errorf("publish: %w", err))
			return
		}
		conn.Flush()

		// Read all events from the inbox.
		for {
			eventMsg, err := sub.NextMsg(t.opts.StreamTimeout)
			if err != nil {
				// Timeout or subscription closed: stream ended
				return
			}

			// Check for transport-level error.
			if errHeader := eventMsg.Header.Get(a2anats.HeaderError); errHeader != "" {
				yield(nil, fmt.Errorf("server error: %s", errHeader))
				return
			}

			// Check for end-of-stream marker sent by the server.
			if eventMsg.Header.Get(a2anats.HeaderStreamDone) == "true" {
				return
			}

			// Extract X-Task-Instance header for instance affinity (from first event).
			taskInstance := eventMsg.Header.Get(a2anats.HeaderTaskInstance)
			if taskInstance != "" {
				slog.Debug("streaming response carries instance affinity",
					"taskInstance", taskInstance)
			}

			event, err := parseEvent(eventMsg.Data, t.codec)
			if err != nil {
				yield(nil, fmt.Errorf("parse event: %w", err))
				return
			}

			if !yield(event, nil) {
				return // caller stopped iteration
			}

			// Check if this is a terminal event (Task in final state).
			if task, ok := event.(*a2a.Task); ok {
				if task.Status.State.Terminal() {
					return
				}
			}
		}
	}
}

// SubscribeToTask subscribes to Task events using request-reply streaming.
//
// It sends a request to the agent entry subject with the subscribeToTask
// operation and streams events back via the reply inbox.
func (t *Transport) SubscribeToTask(ctx context.Context, params a2aclient.ServiceParams, req *a2a.SubscribeToTaskRequest) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		subject, err := t.resolveSubject(params)
		if err != nil {
			yield(nil, fmt.Errorf("resolve subject: %w", err))
			return
		}

		conn, err := t.getConn()
		if err != nil {
			yield(nil, err)
			return
		}

		// Create an Inbox subscription for streaming events.
		inbox := nats.NewInbox()
		sub, err := conn.SubscribeSync(inbox)
		if err != nil {
			yield(nil, fmt.Errorf("subscribe inbox: %w", err))
			return
		}
		defer sub.Unsubscribe()

		data, _ := t.codec.Marshal(req)
		natsMsg := nats.NewMsg(subject)
		natsMsg.Header.Set(a2anats.HeaderMsgID, uuid.New().String())
		natsMsg.Header.Set(a2anats.HeaderContentType, t.codec.ContentType())
		natsMsg.Header.Set(a2anats.HeaderCorrelationID, natsMsg.Header.Get(a2anats.HeaderMsgID))
		natsMsg.Data = data
		natsMsg.Header.Set(a2anats.HeaderOperation, "tasks/subscribeToTask")
		natsMsg.Reply = inbox

		// Publish directly instead of using RequestMsg to avoid double subscription.
		if err := conn.PublishMsg(natsMsg); err != nil {
			yield(nil, fmt.Errorf("publish: %w", err))
			return
		}
		conn.Flush()

		// Read all events from the inbox.
		for {
			eventMsg, err := sub.NextMsg(t.opts.StreamTimeout)
			if err != nil {
				// Timeout or subscription closed: stream ended
				return
			}

			// Check for transport-level error.
			if errHeader := eventMsg.Header.Get(a2anats.HeaderError); errHeader != "" {
				yield(nil, fmt.Errorf("server error: %s", errHeader))
				return
			}

			// Check for end-of-stream marker sent by the server.
			if eventMsg.Header.Get(a2anats.HeaderStreamDone) == "true" {
				return
			}

			// Extract X-Task-Instance header for instance affinity.
			taskInstance := eventMsg.Header.Get(a2anats.HeaderTaskInstance)
			if taskInstance != "" {
				slog.Debug("streaming response carries instance affinity",
					"taskInstance", taskInstance)
			}

			event, err := parseEvent(eventMsg.Data, t.codec)
			if err != nil {
				yield(nil, fmt.Errorf("parse event: %w", err))
				return
			}

			if !yield(event, nil) {
				return // caller stopped iteration
			}

			// Check if this is a terminal event (Task in final state).
			if task, ok := event.(*a2a.Task); ok {
				if task.Status.State.Terminal() {
					return
				}
			}
		}
	}
}

// --- Push Config Operations ---

// GetTaskPushConfig retrieves a push config for a Task.
func (t *Transport) GetTaskPushConfig(ctx context.Context, params a2aclient.ServiceParams, req *a2a.GetTaskPushConfigRequest) (*a2a.PushConfig, error) {
	subject, err := t.resolveSubject(params)
	if err != nil {
		return nil, fmt.Errorf("resolve subject: %w", err)
	}
	data, _ := t.codec.Marshal(req)
	reply, err := t.doRequest(subject, data, "pushConfig/get")
	if err != nil {
		return nil, err
	}
	var config a2a.PushConfig
	if err := t.codec.Unmarshal(reply.Data, &config); err != nil {
		return nil, fmt.Errorf("parse push config: %w (data: %s)", err, string(reply.Data))
	}
	return &config, nil
}

// ListTaskPushConfigs lists push configs for a Task.
func (t *Transport) ListTaskPushConfigs(ctx context.Context, params a2aclient.ServiceParams, req *a2a.ListTaskPushConfigRequest) ([]*a2a.PushConfig, error) {
	subject, err := t.resolveSubject(params)
	if err != nil {
		return nil, fmt.Errorf("resolve subject: %w", err)
	}
	data, _ := t.codec.Marshal(req)
	reply, err := t.doRequest(subject, data, "pushConfig/list")
	if err != nil {
		return nil, err
	}
	var result struct {
		Configs []*a2a.PushConfig `json:"configs,omitempty"`
	}
	if err := t.codec.Unmarshal(reply.Data, &result); err != nil {
		// Try plain array fallback
		var configs []*a2a.PushConfig
		if err2 := t.codec.Unmarshal(reply.Data, &configs); err2 != nil {
			return nil, fmt.Errorf("parse push config list: %w (data: %s)", err, string(reply.Data))
		}
		return configs, nil
	}
	return result.Configs, nil
}

// CreateTaskPushConfig creates a push config for a Task.
func (t *Transport) CreateTaskPushConfig(ctx context.Context, params a2aclient.ServiceParams, req *a2a.PushConfig) (*a2a.PushConfig, error) {
	subject, err := t.resolveSubject(params)
	if err != nil {
		return nil, fmt.Errorf("resolve subject: %w", err)
	}
	data, _ := t.codec.Marshal(req)
	reply, err := t.doRequest(subject, data, "pushConfig/create")
	if err != nil {
		return nil, err
	}
	var config a2a.PushConfig
	if err := t.codec.Unmarshal(reply.Data, &config); err != nil {
		return nil, fmt.Errorf("parse push config: %w (data: %s)", err, string(reply.Data))
	}
	return &config, nil
}

// DeleteTaskPushConfig deletes a push config for a Task.
func (t *Transport) DeleteTaskPushConfig(ctx context.Context, params a2aclient.ServiceParams, req *a2a.DeleteTaskPushConfigRequest) error {
	subject, err := t.resolveSubject(params)
	if err != nil {
		return fmt.Errorf("resolve subject: %w", err)
	}
	data, _ := t.codec.Marshal(req)
	_, err = t.doRequest(subject, data, "pushConfig/delete")
	return err
}

// GetExtendedAgentCard retrieves the extended Agent Card.
func (t *Transport) GetExtendedAgentCard(ctx context.Context, params a2aclient.ServiceParams, req *a2a.GetExtendedAgentCardRequest) (*a2a.AgentCard, error) {
	return nil, fmt.Errorf("extended agent card not implemented in phase 1")
}

// Destroy cleans up transport resources.
//
// If the Transport owns its NATS connection (created lazily), it closes it.
// If the connection was provided externally (via NewTransport or
// WithNATSConnection), Destroy is a no-op and the caller retains ownership.
func (t *Transport) Destroy() error {
	t.connMu.Lock()
	defer t.connMu.Unlock()

	if t.conn != nil && t.connOwned {
		t.conn.Close()
		t.conn = nil
		t.js = nil
	}
	return nil
}

// --- Subject Resolution ---

// resolveSubject determines the target NATS subject from ServiceParams.
// Priority:
//  1. "subject" param (explicit override, e.g. for instance direct addressing)
//  2. "instance" param — build instance direct subject if capability/agentID known
//  3. defaultSubject — pre-resolved from AgentCard URL in NewTransportFactory
func (t *Transport) resolveSubject(params a2aclient.ServiceParams) (string, error) {
	if params != nil {
		// Priority 1: explicit subject override
		if subjects := params.Get("subject"); len(subjects) > 0 {
			return subjects[0], nil
		}
		// Priority 2: instance direct addressing
		if instances := params.Get("instance"); len(instances) > 0 {
			if t.capability != "" && t.agentID != "" {
				return fmt.Sprintf("a2a.%s.%s.instances.%s", t.capability, t.agentID, instances[0]), nil
			}
		}
	}
	// Priority 3: default subject from AgentCard URL
	if t.defaultSubject != "" {
		return t.defaultSubject, nil
	}
	return "", fmt.Errorf("no subject in service params and no default subject configured")
}

// --- Event Parsing ---

// parseEvent determines the concrete event type from serialized data using the given codec.
func parseEvent(data []byte, c codec.Codec) (a2a.Event, error) {
	// Try Task first (most common for terminal events)
	var task a2a.Task
	if err := c.Unmarshal(data, &task); err == nil && task.ID != "" {
		return &task, nil
	}

	// Try Message
	var msg a2a.Message
	if err := c.Unmarshal(data, &msg); err == nil && msg.ID != "" {
		return &msg, nil
	}

	// Try TaskStatusUpdateEvent
	var statusUpdate a2a.TaskStatusUpdateEvent
	if err := c.Unmarshal(data, &statusUpdate); err == nil && statusUpdate.TaskID != "" {
		return &statusUpdate, nil
	}

	// Try TaskArtifactUpdateEvent
	var artifactUpdate a2a.TaskArtifactUpdateEvent
	if err := c.Unmarshal(data, &artifactUpdate); err == nil && artifactUpdate.TaskID != "" {
		return &artifactUpdate, nil
	}

	return nil, fmt.Errorf("unrecognized event type: %s", string(data))
}

// NewTransportFactory creates a Transport factory that creates NATS Transports
// from AgentCard interfaces. This enables integration with a2aclient.Factory.
//
// The NATS connection is established lazily on the first transport operation.
// By default, NATS URL is empty — use WithNATSURL or WithNATSConnection to
// configure it, or the factory will return an error when first used.
//
// The returned Transport has defaultSubject, capability, and agentID pre-populated
// from the AgentCard URL, enabling automatic subject resolution for all
// a2aclient.Client methods (GetTask, ListTasks, CancelTask, SendMessage,
// SendStreamingMessage, SubscribeToTask).
func NewTransportFactory(opts ...Option) a2aclient.TransportFactory {
	o := defaultClientOptions()
	for _, opt := range opts {
		opt(o)
	}

	return a2aclient.TransportFactoryFn(func(ctx context.Context, card *a2a.AgentCard, iface *a2a.AgentInterface) (a2aclient.Transport, error) {
		// Verify the URL uses the NATS scheme and extract subject
		url := iface.URL
		if !strings.HasPrefix(url, "nats://") {
			return nil, fmt.Errorf("invalid NATS URL: %s", url)
		}

		transport := &Transport{
			opts:  o,
			codec: o.Codec,
		}

		// If a pre-existing connection was provided via options, wire it up now.
		if o.NATSConn != nil {
			transport.conn = o.NATSConn
			transport.connOwned = false
			transport.js, _ = o.NATSConn.JetStream()
		}

		// Parse subject from the URL
		subject := strings.TrimPrefix(url, "nats://")

		// Extract capability and agentID for building instance and task subjects
		cap, agentID, err := a2anats.ParseAgentSubject(subject)
		if err != nil {
			// If we can't parse, the subject still works for general entry
			cap = ""
			agentID = ""
		}

		// Set fields directly on Transport for automatic subject resolution.
		transport.defaultSubject = subject
		transport.capability = cap
		transport.agentID = agentID
		return transport, nil
	})
}

// WithNATSTransport returns a FactoryOption that registers the NATS transport
// for use with a2aclient.Factory.
//
// NATS connection configuration is provided via options:
//
//	client, err := a2aclient.NewFromCard(ctx, card,
//	    natsclient.WithNATSTransport(
//	        natsclient.WithNATSURL("nats://localhost:4222"),
//	        natsclient.WithNATSCreds("/path/to/creds"),
//	    ),
//	)
//
// Or, to reuse an existing NATS connection:
//
//	client, err := a2aclient.NewFromCard(ctx, card,
//	    natsclient.WithNATSTransport(
//	        natsclient.WithNATSConnection(nc),
//	    ),
//	)
func WithNATSTransport(opts ...Option) a2aclient.FactoryOption {
	return a2aclient.WithTransport(
		a2anats.NATSTransportProtocol,
		NewTransportFactory(opts...),
	)
}
