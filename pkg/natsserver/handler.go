package natsserver

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/IchiroFan/a2a-nats/pkg/a2anats"
	"github.com/IchiroFan/a2a-nats/pkg/envelope"
	"github.com/IchiroFan/a2a-nats/pkg/registry"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)
// Server is a NATS Transport Server that listens for A2A requests
// and dispatches them to an a2asrv.RequestHandler.
type Server struct {
	conn         *nats.Conn
	handler      a2asrv.RequestHandler
	agentID      string
	instanceID   string
	capabilities []string
	version      string
	repo         *registry.Repository
	opts         *ServerOptions

	mu             sync.Mutex
	subscriptions  []*nats.Subscription
	stopped        chan struct{}
	heartbeatCancel context.CancelFunc
	ownsConn       bool // true if we created the connection and must close it
}

// NewServer creates a new NATS Transport Server.
// NATS connection is created internally from options (WithNATSURL, etc.)
// unless WithNATSConn is used to pass a pre-existing connection.
func NewServer(handler a2asrv.RequestHandler, opts ...ServerOption) (*Server, error) {
	o := defaultServerOptions()
	for _, opt := range opts {
		opt(o)
	}

	if o.AgentID == "" {
		return nil, fmt.Errorf("agentID is required")
	}

	// Use pre-existing connection or create one from options.
	var conn *nats.Conn
	ownsConn := false
	if o.NATSConn != nil {
		conn = o.NATSConn
	} else {
		var err error
		conn, err = createNATSConn(o)
		if err != nil {
			return nil, fmt.Errorf("connect to NATS: %w", err)
		}
		ownsConn = true
	}

	instanceID := o.InstanceID
	if instanceID == "" {
		instanceID = fmt.Sprintf("%s-%s", o.AgentID, uuid.New().String()[:8])
	}

	return &Server{
		conn:         conn,
		handler:      handler,
		agentID:      o.AgentID,
		instanceID:   instanceID,
		capabilities: o.Capabilities,
		version:      o.Version,
		repo:         o.Registry,
		opts:         o,
		stopped:      make(chan struct{}),
		ownsConn:     ownsConn,
	}, nil
}

// Serve starts listening for NATS messages and blocks until Shutdown is called.
// For Phase 1 (single-instance):
//
//	1. Register with the Repository (publish heartbeat for each capability)
//	2. Subscribe to general entry subject (Queue Group) for each capability
//	3. Subscribe to instance direct subject for each capability
func (s *Server) Serve(ctx context.Context) error {
	slog.Info("starting NATS transport server",
		"agentID", s.agentID,
		"instanceID", s.instanceID,
		"capabilities", s.capabilities,
	)

	// Step 1: Register with Repository (publish heartbeat for each capability)
	if s.repo != nil {
		entry := &registry.InstanceEntry{
			InstanceID: s.instanceID,
			AgentID:    s.agentID,
			Card:       s.buildAgentCard(),
			Skills:     s.capabilities,
			Version:    s.version,
			StartedAt:  time.Now().UTC(),
			Revision:   1,
		}
		if err := s.repo.Register(ctx, entry); err != nil {
			return fmt.Errorf("register with repository: %w", err)
		}
		slog.Info("registered with repository", "skills", s.capabilities)
	}

	// Step 2: Subscribe to general entry and instance direct subjects for each capability
	for _, cap := range s.capabilities {
		sb := a2anats.NewSubjectBuilder(cap, s.agentID).WithInstanceID(s.instanceID)

		// General entry (Queue Group)
		generalSub, err := s.conn.QueueSubscribe(
			sb.GeneralSubject(),
			sb.GeneralSubject(), // Queue Group name = subject
			s.handleMessage,
		)
		if err != nil {
			return fmt.Errorf("subscribe to %s: %w", sb.GeneralSubject(), err)
		}
		slog.Debug("subscribed to general entry",
			"subject", sb.GeneralSubject(),
			"queue", sb.GeneralSubject(),
		)

		// Instance direct subject
		instanceSub, err := s.conn.Subscribe(
			sb.InstanceSubject(),
			s.handleMessage,
		)
		if err != nil {
			return fmt.Errorf("subscribe to %s: %w", sb.InstanceSubject(), err)
		}
		slog.Debug("subscribed to instance direct",
			"subject", sb.InstanceSubject(),
		)

		s.mu.Lock()
		s.subscriptions = append(s.subscriptions, generalSub, instanceSub)
		s.mu.Unlock()
	}

	// Step 3: Start heartbeat loop (Phase 2: multi-instance health monitoring)
	if s.repo != nil {
		hbgCtx, hbgCancel := context.WithCancel(ctx)
		s.heartbeatCancel = hbgCancel
		go func() {
			ticker := time.NewTicker(s.opts.HeartbeatInterval)
			defer ticker.Stop()
			// Initial heartbeat is already done via Register, but do one immediate
			// refresh to ensure consistency.
			if err := s.repo.Refresh(hbgCtx); err != nil {
				slog.Warn("initial heartbeat refresh failed", "error", err)
			}
			for {
				select {
				case <-hbgCtx.Done():
					return
				case <-ticker.C:
					if err := s.repo.Refresh(hbgCtx); err != nil {
						slog.Warn("heartbeat refresh failed", "error", err)
					}
				}
			}
		}()
		slog.Info("heartbeat loop started",
			"interval", s.opts.HeartbeatInterval,
			"skills", s.capabilities)
	}

	slog.Info("server is ready, waiting for requests")

	// Block until Shutdown
	<-s.stopped
	return nil
}
// Conn returns the NATS connection used by this server.
// The caller MUST NOT close it — the server owns the lifecycle
// (closes it on Shutdown if it was created internally).
func (s *Server) Conn() *nats.Conn {
	return s.conn
}

// InstanceID returns the unique instance ID of this server.
func (s *Server) InstanceID() string {
	return s.instanceID
}

// Shutdown gracefully stops the server.
func (s *Server) Shutdown(ctx context.Context) error {
	slog.Info("shutting down NATS transport server")

	// Stop heartbeat loop
	if s.heartbeatCancel != nil {
		s.heartbeatCancel()
	}

	s.mu.Lock()
	for _, sub := range s.subscriptions {
		if err := sub.Unsubscribe(); err != nil {
			slog.Warn("error unsubscribing", "error", err)
		}
	}
	s.subscriptions = nil
	s.mu.Unlock()

	// Close the NATS connection only if we created it
	if s.ownsConn {
		s.conn.Close()
	}

	close(s.stopped)
	return nil
}

func (s *Server) handleMessage(msg *nats.Msg) {
	// NATS handles transport-level authentication, so all NATS-authenticated
	// requests are considered authenticated at the A2A protocol level.
	ctx, callCtx := a2asrv.NewCallContext(context.Background(), nil)
	callCtx.User = a2asrv.NewAuthenticatedUser("nats", nil)

	// Extract headers from the message
	headers := make(map[string]string)
	if msg.Header != nil {
		for k := range msg.Header {
			headers[k] = msg.Header.Get(k)
		}
	}
	meta := envelope.NewRequestMeta(headers)
	slog.Debug("received request",
		"msgID", meta.MsgID,
		"subject", msg.Subject,
		"reply", msg.Reply,
	)

	// Determine the request type: prefer Nats-Operation header,
	// fall back to JSON-RPC "method" field in the body, default to "SendMessage".
	operation := msg.Header.Get(a2anats.HeaderOperation)
	if operation == "" {
		var op struct{ Method string `json:"method"` }
		if err := json.Unmarshal(msg.Data, &op); err == nil && op.Method != "" {
			operation = op.Method
		} else {
			operation = "SendMessage"
		}
	}

	// Streaming operations need special handling because they send multiple events.
	switch operation {
	case "tasks/sendStreamingMessage", "SendStreamingMessage":
		s.handleSendStreamingMessage(msg, meta, msg.Data)
		return
	case "tasks/subscribeToTask", "SubscribeToTask":
		s.handleSubscribeToTask(msg, meta, msg.Data)
		return
	}

	// Normal synchronous dispatch
	respBody, err := s.dispatch(ctx, operation, msg.Data)
	if err != nil {
		s.respondError(msg, fmt.Sprintf("handler error: %v", err))
		return
	}

	s.respond(msg, &envelope.ResponseMeta{
		MsgID:         uuid.New().String(),
		CorrelationID: meta.MsgID,
		ContentType:   s.opts.Codec.ContentType(),
	}, respBody)
}

// dispatch routes the operation to the appropriate a2asrv.RequestHandler method.
func (s *Server) dispatch(ctx context.Context, operation string, body []byte) ([]byte, error) {
	switch operation {
	case "tasks/sendMessage", "SendMessage":
		var req a2a.SendMessageRequest
		if err := decodeBody(body, &req, s.opts.Codec); err != nil {
			return nil, fmt.Errorf("decode SendMessage: %w", err)
		}
		result, err := s.handler.SendMessage(ctx, &req)
		if err != nil {
			return nil, err
		}
		return encodeBody(result, s.opts.Codec)

	case "tasks/getTask", "GetTask":
		var req a2a.GetTaskRequest
		if err := decodeBody(body, &req, s.opts.Codec); err != nil {
			return nil, fmt.Errorf("decode GetTask: %w", err)
		}
		result, err := s.handler.GetTask(ctx, &req)
		if err != nil {
			return nil, err
		}
		return encodeBody(result, s.opts.Codec)

	case "tasks/listTasks", "ListTasks":
		var req a2a.ListTasksRequest
		if err := decodeBody(body, &req, s.opts.Codec); err != nil {
			return nil, fmt.Errorf("decode ListTasks: %w", err)
		}
		result, err := s.handler.ListTasks(ctx, &req)
		if err != nil {
			return nil, err
		}
		return encodeBody(result, s.opts.Codec)

	case "tasks/cancelTask", "CancelTask":
		var req a2a.CancelTaskRequest
		if err := decodeBody(body, &req, s.opts.Codec); err != nil {
			return nil, fmt.Errorf("decode CancelTask: %w", err)
		}
		result, err := s.handler.CancelTask(ctx, &req)
		if err != nil {
			return nil, err
		}
		return encodeBody(result, s.opts.Codec)

	case "pushConfig/get", "GetTaskPushConfig":
		var req a2a.GetTaskPushConfigRequest
		if err := decodeBody(body, &req, s.opts.Codec); err != nil {
			return nil, fmt.Errorf("decode GetTaskPushConfig: %w", err)
		}
		result, err := s.handler.GetTaskPushConfig(ctx, &req)
		if err != nil {
			return nil, err
		}
		return encodeBody(result, s.opts.Codec)

	case "pushConfig/list", "ListTaskPushConfigs":
		var req a2a.ListTaskPushConfigRequest
		if err := decodeBody(body, &req, s.opts.Codec); err != nil {
			return nil, fmt.Errorf("decode ListTaskPushConfigs: %w", err)
		}
		result, err := s.handler.ListTaskPushConfigs(ctx, &req)
		if err != nil {
			return nil, err
		}
		return encodeBody(result, s.opts.Codec)

	case "pushConfig/create", "CreateTaskPushConfig":
		var req a2a.PushConfig
		if err := decodeBody(body, &req, s.opts.Codec); err != nil {
			return nil, fmt.Errorf("decode CreateTaskPushConfig: %w", err)
		}
		result, err := s.handler.CreateTaskPushConfig(ctx, &req)
		if err != nil {
			return nil, err
		}
		return encodeBody(result, s.opts.Codec)

	case "pushConfig/delete", "DeleteTaskPushConfig":
		var req a2a.DeleteTaskPushConfigRequest
		if err := decodeBody(body, &req, s.opts.Codec); err != nil {
			return nil, fmt.Errorf("decode DeleteTaskPushConfig: %w", err)
		}
		if err := s.handler.DeleteTaskPushConfig(ctx, &req); err != nil {
			return nil, err
		}
		return []byte(`{}`), nil

	case "agentCard/getExtended", "GetExtendedAgentCard":
		var req a2a.GetExtendedAgentCardRequest
		if err := decodeBody(body, &req, s.opts.Codec); err != nil {
			return nil, fmt.Errorf("decode GetExtendedAgentCard: %w", err)
		}
		result, err := s.handler.GetExtendedAgentCard(ctx, &req)
		if err != nil {
			return nil, err
		}
		return encodeBody(result, s.opts.Codec)

	default:
		return nil, fmt.Errorf("unknown operation: %s", operation)
	}
}

// handleSendStreamingMessage handles the SendStreamingMessage operation.
// Following the gRPC pattern, it iterates ALL events from the handler:
//   - First event → sent as the initial NATS reply
//   - Subsequent events → published to the reply inbox
//   - After iterator ends → publishes a stream-done marker
//
// This ensures the client receives all events without blocking on timeout.
func (s *Server) handleSendStreamingMessage(msg *nats.Msg, meta *envelope.EnvelopeMeta, reqBody []byte) {
	ctx, callCtx := a2asrv.NewCallContext(context.Background(), nil)
	callCtx.User = a2asrv.NewAuthenticatedUser("nats", nil)
	var req a2a.SendMessageRequest
	if err := decodeBody(reqBody, &req, s.opts.Codec); err != nil {
		s.respondError(msg, fmt.Sprintf("decode SendStreamingMessage: %v", err))
		return
	}

	result := s.handler.SendStreamingMessage(ctx, &req)

	respMeta := &envelope.ResponseMeta{
		MsgID:         uuid.New().String(),
		CorrelationID: meta.MsgID,
		ContentType:   s.opts.Codec.ContentType(),
		Headers: map[string]string{
			a2anats.HeaderTaskInstance: s.instanceID,
		},
	}

	first := true
	for event, err := range result {
		if err != nil {
			s.respondError(msg, fmt.Sprintf("handler error: %v", err))
			return
		}

		eventData, err := encodeBody(event, s.opts.Codec)
		if err != nil {
			s.respondError(msg, fmt.Sprintf("encode event: %v", err))
			return
		}

		if first {
			first = false
			s.respond(msg, respMeta, eventData)
			continue
		}

		if msg.Reply != "" {
			s.conn.Publish(msg.Reply, eventData)
		}
	}

	if first {
		s.respondError(msg, "no events from SendStreamingMessage")
		return
	}

	// Signal end-of-stream so the client doesn't block on sub.NextMsg timeout.
	if msg.Reply != "" {
		endMsg := nats.NewMsg(msg.Reply)
		endMsg.Header.Set(a2anats.HeaderStreamDone, "true")
		s.conn.PublishMsg(endMsg)
	}
}

func (s *Server) handleSubscribeToTask(msg *nats.Msg, meta *envelope.EnvelopeMeta, reqBody []byte) {
	ctx, callCtx := a2asrv.NewCallContext(context.Background(), nil)
	callCtx.User = a2asrv.NewAuthenticatedUser("nats", nil)
	var req a2a.SubscribeToTaskRequest
	if err := decodeBody(reqBody, &req, s.opts.Codec); err != nil {
		s.respondError(msg, fmt.Sprintf("decode SubscribeToTask: %v", err))
		return
	}

	result := s.handler.SubscribeToTask(ctx, &req)

	respMeta := &envelope.ResponseMeta{
		MsgID:         uuid.New().String(),
		CorrelationID: meta.MsgID,
		ContentType:   s.opts.Codec.ContentType(),
		Headers: map[string]string{
			a2anats.HeaderTaskInstance: s.instanceID,
		},
	}

	first := true
	for event, err := range result {
		if err != nil {
			s.respondError(msg, fmt.Sprintf("handler error: %v", err))
			return
		}

		eventData, err := encodeBody(event, s.opts.Codec)
		if err != nil {
			s.respondError(msg, fmt.Sprintf("encode event: %v", err))
			return
		}

		if first {
			first = false
			s.respond(msg, respMeta, eventData)
			continue
		}

		if msg.Reply != "" {
			s.conn.Publish(msg.Reply, eventData)
		}
	}

	if first {
		s.respondError(msg, "no events from SubscribeToTask")
		return
	}

	// Signal end-of-stream.
	if msg.Reply != "" {
		endMsg := nats.NewMsg(msg.Reply)
		endMsg.Header.Set(a2anats.HeaderStreamDone, "true")
		s.conn.PublishMsg(endMsg)
	}
}

// respond sends a NATS reply with the given response metadata and body.
func (s *Server) respond(msg *nats.Msg, meta *envelope.ResponseMeta, body []byte) {
	if msg.Reply == "" {
		return // one-way message, no reply expected
	}

	h := meta.ToHeaders()
	replyMsg := nats.NewMsg(msg.Reply)
	for k, v := range h {
		replyMsg.Header.Set(k, v)
	}
	replyMsg.Data = body

	if err := s.conn.PublishMsg(replyMsg); err != nil {
		slog.Warn("error sending reply", "error", err)
	}
}

// respondError sends an error response back to the client.
func (s *Server) respondError(msg *nats.Msg, errMsg string) {
	slog.Warn("request error", "error", errMsg)
	if msg.Reply == "" {
		return
	}

	replyMsg := nats.NewMsg(msg.Reply)
	replyMsg.Header.Set(a2anats.HeaderError, errMsg)
	replyMsg.Header.Set(a2anats.HeaderContentType, a2anats.ContentTypeJSON)
	replyMsg.Data = []byte(fmt.Sprintf(`{"error":"%s"}`, errMsg))

	if err := s.conn.PublishMsg(replyMsg); err != nil {
		slog.Warn("error sending error reply", "error", err)
	}
}

// buildAgentCard constructs an AgentCard for this server instance.
func (s *Server) buildAgentCard() *a2a.AgentCard {
	skills := make([]a2a.AgentSkill, len(s.capabilities))
	for i, cap := range s.capabilities {
		skills[i] = a2a.AgentSkill{
			ID:          cap,
			Description: fmt.Sprintf("Agent skill: %s", cap),
		}
	}

	interfaces := make([]*a2a.AgentInterface, len(s.capabilities))
	for i, cap := range s.capabilities {
		sb := a2anats.NewSubjectBuilder(cap, s.agentID)
		interfaces[i] = &a2a.AgentInterface{
			URL:             fmt.Sprintf("nats://%s", sb.GeneralSubject()),
			ProtocolBinding: a2anats.NATSTransportProtocol,
			ProtocolVersion: a2a.Version,
		}
	}

	return &a2a.AgentCard{
		Name:                s.agentID,
		Version:             s.version,
		Description:         fmt.Sprintf("Agent %s", s.agentID),
		Skills:              skills,
		SupportedInterfaces: interfaces,
		Capabilities: a2a.AgentCapabilities{
			Streaming: true,
		},
	}
}
