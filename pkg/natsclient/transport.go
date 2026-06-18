// Package natsclient implements the a2aclient.Transport interface using NATS as the underlying transport.
package natsclient

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"log/slog"
	"strings"

	"github.com/IchiroFan/a2a-nats/pkg/a2anats"
	"github.com/IchiroFan/a2a-nats/pkg/codec"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

// Transport implements a2aclient.Transport using NATS as the underlying transport.
// It wraps NATS Request/Reply and Pub/Sub to provide the A2A protocol operations.
type Transport struct {
	conn  *nats.Conn
	js    nats.JetStreamContext
	codec codec.Codec
	opts  *ClientOptions
}

// NewTransport creates a new NATS Transport client.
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

// --- Synchronous Operations ---

// SendMessage sends a message to an Agent and waits for the response.
func (t *Transport) SendMessage(ctx context.Context, params a2aclient.ServiceParams, req *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	subject, err := t.resolveSubject(params)
	if err != nil {
		return nil, fmt.Errorf("resolve subject: %w", err)
	}

	data, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	// Build NATS message with envelope headers
	natsMsg := nats.NewMsg(subject)
	natsMsg.Header.Set(a2anats.HeaderMsgID, uuid.New().String())
	natsMsg.Header.Set(a2anats.HeaderContentType, a2anats.ContentTypeA2AJSON)
	natsMsg.Header.Set(a2anats.HeaderOperation, "SendMessage")
	natsMsg.Data = data
	// Send request and wait for reply
	reply, err := t.conn.RequestMsg(natsMsg, t.opts.RequestTimeout)
	if err != nil {
		return nil, fmt.Errorf("nats request: %w", err)
	}

	// Check for transport-level error
	if errHeader := reply.Header.Get(a2anats.HeaderError); errHeader != "" {
		return nil, fmt.Errorf("server error: %s", errHeader)
	}

	// Parse the response as Task (most common case)
	var task a2a.Task
	if err := json.Unmarshal(reply.Data, &task); err == nil && task.ID != "" {
		return &task, nil
	}

	// Fall back to Message type
	var msg a2a.Message
	if err := json.Unmarshal(reply.Data, &msg); err == nil && msg.ID != "" {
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

	data, _ := json.Marshal(req)
	natsMsg := nats.NewMsg(subject)
	natsMsg.Header.Set(a2anats.HeaderMsgID, uuid.New().String())
	natsMsg.Header.Set(a2anats.HeaderContentType, a2anats.ContentTypeA2AJSON)
	natsMsg.Header.Set(a2anats.HeaderOperation, "GetTask")
	natsMsg.Data = data

	reply, err := t.conn.RequestMsg(natsMsg, t.opts.RequestTimeout)
	if err != nil {
		return nil, fmt.Errorf("nats request: %w", err)
	}
	if errHeader := reply.Header.Get(a2anats.HeaderError); errHeader != "" {
		return nil, fmt.Errorf("server error: %s", errHeader)
	}

	var task a2a.Task
	if err := json.Unmarshal(reply.Data, &task); err != nil {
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

	data, _ := json.Marshal(req)
	natsMsg := nats.NewMsg(subject)
	natsMsg.Header.Set(a2anats.HeaderMsgID, uuid.New().String())
	natsMsg.Header.Set(a2anats.HeaderContentType, a2anats.ContentTypeA2AJSON)
	natsMsg.Header.Set(a2anats.HeaderOperation, "ListTasks")
	natsMsg.Data = data

	reply, err := t.conn.RequestMsg(natsMsg, t.opts.RequestTimeout)
	if err != nil {
		return nil, fmt.Errorf("nats request: %w", err)
	}
	if errHeader := reply.Header.Get(a2anats.HeaderError); errHeader != "" {
		return nil, fmt.Errorf("server error: %s", errHeader)
	}

	var resp a2a.ListTasksResponse
	if err := json.Unmarshal(reply.Data, &resp); err != nil {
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

	data, _ := json.Marshal(req)
	natsMsg := nats.NewMsg(subject)
	natsMsg.Header.Set(a2anats.HeaderMsgID, uuid.New().String())
	natsMsg.Header.Set(a2anats.HeaderContentType, a2anats.ContentTypeA2AJSON)
	natsMsg.Header.Set(a2anats.HeaderOperation, "CancelTask")
	natsMsg.Data = data

	reply, err := t.conn.RequestMsg(natsMsg, t.opts.RequestTimeout)
	if err != nil {
		return nil, fmt.Errorf("nats request: %w", err)
	}
	if errHeader := reply.Header.Get(a2anats.HeaderError); errHeader != "" {
		return nil, fmt.Errorf("server error: %s", errHeader)
	}

	var task a2a.Task
	if err := json.Unmarshal(reply.Data, &task); err != nil {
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

		// Create an Inbox subscription for streaming events.
		// Unlike RequestMsg, we publish directly so there's only one subscription,
		// avoiding the double-subscription issue (RequestMsg creates its own).
		inbox := nats.NewInbox()
		sub, err := t.conn.SubscribeSync(inbox)
		if err != nil {
			yield(nil, fmt.Errorf("subscribe inbox: %w", err))
			return
		}
		defer sub.Unsubscribe()

		data, _ := json.Marshal(req)
		natsMsg := nats.NewMsg(subject)
		natsMsg.Header.Set(a2anats.HeaderMsgID, uuid.New().String())
		natsMsg.Header.Set(a2anats.HeaderContentType, a2anats.ContentTypeA2AJSON)
		natsMsg.Header.Set(a2anats.HeaderCorrelationID, natsMsg.Header.Get(a2anats.HeaderMsgID))
		natsMsg.Data = data
		natsMsg.Header.Set(a2anats.HeaderOperation, "SendStreamingMessage")
		natsMsg.Reply = inbox

		// Publish directly instead of using RequestMsg to avoid double subscription.
		if err := t.conn.PublishMsg(natsMsg); err != nil {
			yield(nil, fmt.Errorf("publish: %w", err))
			return
		}
		t.conn.Flush()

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

			event, err := parseEvent(eventMsg.Data)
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
func (t *Transport) SubscribeToTask(ctx context.Context, params a2aclient.ServiceParams, req *a2a.SubscribeToTaskRequest) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		// Build Task event subject from params
		subject, err := t.resolveTaskEventSubject(params, string(req.ID))
		if err != nil {
			yield(nil, fmt.Errorf("resolve task subject: %w", err))
			return
		}
		sub, err := t.conn.SubscribeSync(subject)
		if err != nil {
			yield(nil, fmt.Errorf("subscribe task events: %w", err))
			return
		}
		defer sub.Unsubscribe()

		slog.Debug("subscribed to task events", "subject", subject)

		for {
			msg, err := sub.NextMsg(t.opts.StreamTimeout)
			if err != nil {
				return // timeout or subscription closed
			}

			if errHeader := msg.Header.Get(a2anats.HeaderError); errHeader != "" {
				yield(nil, fmt.Errorf("event error: %s", errHeader))
				return
			}

			event, err := parseEvent(msg.Data)
			if err != nil {
				yield(nil, fmt.Errorf("parse event: %w", err))
				return
			}

			if !yield(event, nil) {
				return
			}
		}
	}
}

// --- Push Config Operations ---

// GetTaskPushConfig retrieves a push config for a Task.
func (t *Transport) GetTaskPushConfig(ctx context.Context, params a2aclient.ServiceParams, req *a2a.GetTaskPushConfigRequest) (*a2a.PushConfig, error) {
	return nil, fmt.Errorf("push config not implemented in phase 1")
}

// ListTaskPushConfigs lists push configs for a Task.
func (t *Transport) ListTaskPushConfigs(ctx context.Context, params a2aclient.ServiceParams, req *a2a.ListTaskPushConfigRequest) ([]*a2a.PushConfig, error) {
	return nil, fmt.Errorf("push config not implemented in phase 1")
}

// CreateTaskPushConfig creates a push config for a Task.
func (t *Transport) CreateTaskPushConfig(ctx context.Context, params a2aclient.ServiceParams, req *a2a.PushConfig) (*a2a.PushConfig, error) {
	return nil, fmt.Errorf("push config not implemented in phase 1")
}

// DeleteTaskPushConfig deletes a push config for a Task.
func (t *Transport) DeleteTaskPushConfig(ctx context.Context, params a2aclient.ServiceParams, req *a2a.DeleteTaskPushConfigRequest) error {
	return fmt.Errorf("push config not implemented in phase 1")
}

// GetExtendedAgentCard retrieves the extended Agent Card.
func (t *Transport) GetExtendedAgentCard(ctx context.Context, params a2aclient.ServiceParams, req *a2a.GetExtendedAgentCardRequest) (*a2a.AgentCard, error) {
	return nil, fmt.Errorf("extended agent card not implemented in phase 1")
}

// Destroy cleans up transport resources.
func (t *Transport) Destroy() error {
	return nil // NATS connection is managed externally
}

// --- Subject Resolution ---

// resolveSubject determines the target NATS subject from ServiceParams.
// It looks for a "subject" key in the params, or falls back to the
// local registry cache if available.
func (t *Transport) resolveSubject(params a2aclient.ServiceParams) (string, error) {
	if params != nil {
		if subjects := params.Get("subject"); len(subjects) > 0 {
			return subjects[0], nil
		}
	}
	return "", fmt.Errorf("no subject found in service params")
}

// resolveTaskEventSubject builds the Task event subscription subject.
func (t *Transport) resolveTaskEventSubject(params a2aclient.ServiceParams, taskID string) (string, error) {
	if taskID == "" {
		return "", fmt.Errorf("taskID is required for SubscribeToTask")
	}

	// Extract capability and agentID from params
	capability := ""
	agentID := ""
	if params != nil {
		if caps := params.Get("capability"); len(caps) > 0 {
			capability = caps[0]
		}
		if agents := params.Get("agentId"); len(agents) > 0 {
			agentID = agents[0]
		}
	}

	if capability == "" || agentID == "" {
		return "", fmt.Errorf("capability and agentID required in service params")
	}

	subject := fmt.Sprintf("a2a.%s.%s.tasks.%s", capability, agentID, taskID)
	return subject, nil
}

// --- Event Parsing ---

// parseEvent determines the concrete event type from JSON data.
func parseEvent(data []byte) (a2a.Event, error) {
	// Try Task first (most common for terminal events)
	var task a2a.Task
	if err := json.Unmarshal(data, &task); err == nil && task.ID != "" {
		return &task, nil
	}

	// Try Message
	var msg a2a.Message
	if err := json.Unmarshal(data, &msg); err == nil && msg.ID != "" {
		return &msg, nil
	}

	// Try TaskStatusUpdateEvent
	var statusUpdate a2a.TaskStatusUpdateEvent
	if err := json.Unmarshal(data, &statusUpdate); err == nil && statusUpdate.TaskID != "" {
		return &statusUpdate, nil
	}

	// Try TaskArtifactUpdateEvent
	var artifactUpdate a2a.TaskArtifactUpdateEvent
	if err := json.Unmarshal(data, &artifactUpdate); err == nil && artifactUpdate.TaskID != "" {
		return &artifactUpdate, nil
	}

	return nil, fmt.Errorf("unrecognized event type: %s", string(data))
}

// --- TransportFactory ---

// NewTransportFactory creates a Transport factory that creates NATS Transports
// from AgentCard interfaces. This enables integration with a2aclient.Factory.
func NewTransportFactory(conn *nats.Conn, opts ...Option) a2aclient.TransportFactory {
	return a2aclient.TransportFactoryFn(func(ctx context.Context, card *a2a.AgentCard, iface *a2a.AgentInterface) (a2aclient.Transport, error) {
		// Verify the URL uses the NATS scheme and extract subject
		url := iface.URL
		if !strings.HasPrefix(url, "nats://") {
			return nil, fmt.Errorf("invalid NATS URL: %s", url)
		}

		transport := NewTransport(conn, opts...)

		// Parse subject from the URL
		subject := strings.TrimPrefix(url, "nats://")

		// Extract capability and agentID for building instance subjects
		cap, agentID, err := a2anats.ParseAgentSubject(subject)
		if err != nil {
			// If we can't parse, the subject still works for general entry
			cap = ""
			agentID = ""
		}

		// Create a wrapper transport that embeds the resolved subject
		return &resolvedTransport{
			Transport:  transport,
			subject:    subject,
			capability: cap,
			agentID:    agentID,
		}, nil
	})
}

// resolvedTransport wraps Transport with pre-resolved subject information
// from the AgentCard's URL.
type resolvedTransport struct {
	*Transport
	subject    string
	capability string
	agentID    string
}

// resolveSubject overrides the base Transport's resolveSubject to use the
// pre-resolved subject from the AgentCard URL.
func (rt *resolvedTransport) resolveSubject(params a2aclient.ServiceParams) (string, error) {
	// If params specify a subject, use that (e.g. for instance direct addressing)
	if params != nil {
		if subjects := params.Get("subject"); len(subjects) > 0 {
			return subjects[0], nil
		}
	}

	// Check if we need instance direct addressing
	if params != nil {
		if instances := params.Get("instance"); len(instances) > 0 {
			// Build instance direct subject
			if rt.capability != "" && rt.agentID != "" {
				return fmt.Sprintf("a2a.%s.%s.instances.%s", rt.capability, rt.agentID, instances[0]), nil
			}
		}
	}

	return rt.subject, nil
}

// Override SendMessage to use pre-resolved subject
func (rt *resolvedTransport) SendMessage(ctx context.Context, params a2aclient.ServiceParams, req *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	// Add the subject to params if not already present
	if params == nil {
		params = make(a2aclient.ServiceParams)
	}
	if len(params.Get("subject")) == 0 {
		subj, _ := rt.resolveSubject(params)
		params["subject"] = []string{subj}
	}
	return rt.Transport.SendMessage(ctx, params, req)
}

// WithNATSTransport returns a FactoryOption that registers the NATS transport
// for use with a2aclient.Factory.
func WithNATSTransport(conn *nats.Conn, opts ...Option) a2aclient.FactoryOption {
	return a2aclient.WithTransport(
		a2anats.NATSTransportProtocol,
		NewTransportFactory(conn, opts...),
	)
}
