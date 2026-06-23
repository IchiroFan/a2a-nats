// Command agent starts an A2A Agent Server using NATS Transport.
//
// This tool demonstrates how to build and run an A2A Agent that:
//  1. Registers with the A2A_REGISTRY Stream via heartbeat
//  2. Subscribes to general entry (Queue Group) and instance direct subjects
//  3. Processes incoming A2A requests using an echo AgentExecutor
//  4. Handles graceful shutdown on SIGINT/SIGTERM
//  5. Optionally supports push notification CRUD when --push-url is set
//
// Usage:
//
//	go run ./cmd/agent/ \
//	    --nats-url nats://localhost:4222 \
//	    --agent-id my-agent \
//	    --capability echo \
//	    --version 0.1.0
//
// Environment variables (used when flags are not set):
//
//	NATS_URL        — NATS server URL (default: nats://localhost:4222)
//	NATS_CREDS      — Path to NATS credentials file (.creds)
//	NATS_USER       — NATS username
//	NATS_PASS       — NATS password
//	AGENT_ID        — Agent identifier (default: echo-agent)
//	CAPABILITIES    — Comma-separated capabilities (default: echo)
//	AGENT_VERSION   — Agent version (default: 0.1.0)
//	PUSH_URL        — Push notification URL (optional, enables push notification CRUD)
package main

import (
	"context"
	"flag"
	"fmt"
	"iter"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/a2aproject/a2a-go/v2/a2asrv/push"
	"github.com/nats-io/nats.go"

	"github.com/IchiroFan/a2a-nats/pkg/codec"
	"github.com/IchiroFan/a2a-nats/pkg/natsrepo"
	"github.com/IchiroFan/a2a-nats/pkg/natsserver"
)

// echoAgent implements a2asrv.AgentExecutor with simple echo behavior.
// It replies to every user message with an echo response, following the
// official AgentExecutor template pattern (see a2asrv/agentexec.go).
type echoAgent struct {
	agentID string
}

// Execute handles incoming A2A SendMessage requests.
// It yields: submitted task (if new) → working status → completed task.
func (e *echoAgent) Execute(ctx context.Context, execCtx *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		slog.Info("executing task", "taskID", execCtx.TaskID)

		// Step 1: If this is a brand-new task (no stored task yet),
		// emit a submitted Task as the first event. Required by the
		// a2asrv protocol — the first event must be a Task or Message.
		if execCtx.StoredTask == nil {
			if !yield(a2a.NewSubmittedTask(execCtx, execCtx.Message), nil) {
				return
			}
		}

		// Step 2: Send a working status update to inform the client
		// that processing has started.
		if !yield(a2a.NewStatusUpdateEvent(execCtx, a2a.TaskStateWorking, nil), nil) {
			return
		}

		// Extract text from the user message
		userText := ""
		if execCtx.Message != nil && len(execCtx.Message.Parts) > 0 {
			userText = execCtx.Message.Parts[0].Text()
		}

		// Step 3: Build the echo reply message.
		reply := a2a.NewMessageForTask(a2a.MessageRoleAgent, execCtx,
			a2a.NewTextPart(fmt.Sprintf("Echo from %s: %s", e.agentID, userText)))

		// Step 4: Emit a completed status update with the reply.
		// Using NewStatusUpdateEvent is the canonical pattern (matching
		// the reference agentExecutor and the a2asrv template).
		if !yield(a2a.NewStatusUpdateEvent(execCtx, a2a.TaskStateCompleted, reply), nil) {
			return
		}
	}
}

// Cancel handles task cancellation requests.
// It emits a canceled status event with a descriptive message, matching
// the reference agentExecutor pattern.
func (e *echoAgent) Cancel(_ context.Context, execCtx *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		slog.Info("cancelling task", "taskID", execCtx.TaskID)
		yield(a2a.NewStatusUpdateEvent(execCtx, a2a.TaskStateCanceled,
			a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart("Task cancelled"))), nil)
	}
}

func main() {
	// --- CLI flag definitions ---
	natsURL := flag.String("nats-url", envOrDefault("NATS_URL", nats.DefaultURL),
		"NATS server URL (supports nats://user:pass@host:port)")
	agentID := flag.String("agent-id", envOrDefault("AGENT_ID", "echo-agent"),
		"Agent identifier")
	capList := flag.String("capability", envOrDefault("CAPABILITIES", "echo"),
		"Comma-separated capabilities (e.g. echo,mail,calendar)")
	version := flag.String("version", envOrDefault("AGENT_VERSION", "0.1.0"),
		"Agent version string")
	pushURL := flag.String("push-url", envOrDefault("PUSH_URL", ""),
		"Enable push notification support (any non-empty value)")
	creds := flag.String("creds", os.Getenv("NATS_CREDS"),
		"Path to NATS credentials file (.creds)")
	user := flag.String("user", os.Getenv("NATS_USER"),
		"NATS username (alternative to creds file)")
	pass := flag.String("pass", os.Getenv("NATS_PASS"),
		"NATS password (alternative to creds file)")
	heartbeatInterval := flag.Duration("heartbeat-interval", 25*time.Second,
		"Heartbeat publish interval (must be < MaxAge/3)")
	maxAge := flag.Duration("max-age", 90*time.Second,
		"Stream MaxAge for heartbeat expiry")
	codecName := flag.String("codec", envOrDefault("CODEC", "json"), "Serialization codec: json or pb")
	showHelp := flag.Bool("help", false, "Show usage help")

	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, `A2A Agent Server — NATS Transport Demo

Starts an A2A Agent that registers via heartbeat and responds to incoming
A2A requests with an echo reply.

Usage:
  agent [flags]

Flags:
`)
		flag.PrintDefaults()
		fmt.Fprintf(os.Stderr, `
Environment variables (overridden by flags):
  NATS_URL         NATS server URL
  NATS_CREDS       Path to NATS credentials file (.creds)
  NATS_USER        NATS username
  NATS_PASS        NATS password
  AGENT_ID         Agent identifier
  CAPABILITIES     Comma-separated capabilities
   CODEC            Serialization codec: json or pb (default: json)
   


Authentication priority:
  1. --creds / NATS_CREDS (credentials file, highest priority)
  2. URL embedded user:pass (nats://user:pass@host:port)
  3. --user / NATS_USER + --pass / NATS_PASS

Examples:
   # Run with default echo agent
   go run ./cmd/agent/
   
   # Use protobuf codec
   go run ./cmd/agent/ --codec pb

  # Use credentials file
  go run ./cmd/agent/ --creds ~/.nats/creds/myapp/myuser.creds

  # Use username/password
  go run ./cmd/agent/ --user myapp --pass secret123

  # Use URL-embedded credentials (also works without flags)
  NATS_URL=nats://user:pass@localhost:4222 go run ./cmd/agent/

  # Enable push notification support (clients subscribe to a2a.notify.<id>)
  go run ./cmd/agent/ --push-url enabled

`)
	}

	flag.Parse()

	if *showHelp {
		flag.Usage()
		return
	}

	// Parse codec
	c, err := codec.ParseCodec(*codecName)
	if err != nil {
		slog.Error("invalid codec", "error", err)
		os.Exit(1)
	}

	// Parse capabilities
	caps := strings.FieldsFunc(*capList, func(r rune) bool { return r == ',' || r == ' ' })
	if len(caps) == 0 {
		caps = []string{"echo"}
	}

	// --- Logger setup ---
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	slog.Info("starting agent server",
		"agentID", *agentID,
		"natsURL", *natsURL,
		"capabilities", caps,
		"version", *version,
		"pushURL", *pushURL,
		"heartbeatInterval", *heartbeatInterval,
	)
	// --- Create the Agent Repository ---
	repo, err := natsrepo.New(&natsrepo.Config{
		NATSURL:           *natsURL,
		NATSCreds:         *creds,
		NATSUser:          *user,
		NATSPass:          *pass,
		MaxAge:            *maxAge,
		HeartbeatInterval: *heartbeatInterval,
	})
	if err != nil {
		slog.Error("failed to create repository", "error", err)
		os.Exit(1)
	}
	defer repo.Close()
	slog.Info("repository created", "stream", "A2A_REGISTRY")
	// --- Create the A2A Request Handler ---
	agentCaps := &a2a.AgentCapabilities{Streaming: true}
	handlerOpts := []a2asrv.RequestHandlerOption{
		a2asrv.WithCapabilityChecks(agentCaps),
	}

	// When --push-url is set, enable push notification support.
	// The NatsPushSender publishes events via NATS Pub/Sub to the notification
	// subject that the client specifies in the PushConfig URL.
	if *pushURL != "" {
		agentCaps.PushNotifications = true
		store := push.NewInMemoryStore()
		sender, err := natsserver.NewPushSender(&natsserver.PushSenderConfig{
			NATSURL:   *natsURL,
			NATSCreds: *creds,
			NATSUser:  *user,
			NATSPass:  *pass,
		}, natsserver.WithPushSenderCodec(c))
		if err != nil {
			slog.Error("failed to create push sender", "error", err)
			os.Exit(1)
		}
		defer sender.Close()
		handlerOpts = append(handlerOpts, a2asrv.WithPushNotifications(store, sender))
		slog.Info("push notifications enabled via NATS Pub/Sub")
	}

	handler := a2asrv.NewHandler(&echoAgent{agentID: *agentID}, handlerOpts...)

	// --- Create the NATS Transport Server ---
	server, err := natsserver.NewServer(handler,
		natsserver.WithAgentID(*agentID),
		natsserver.WithCapabilities(caps...),
		natsserver.WithVersion(*version),
		natsserver.WithNATSURL(*natsURL),
		natsserver.WithNATSCredentials(*creds),
		natsserver.WithNATSUserInfo(*user, *pass),
		natsserver.WithRegistry(repo.Repository),
		natsserver.WithHeartbeatInterval(*heartbeatInterval),
		natsserver.WithCodec(c),
	)
	if err != nil {
		slog.Error("failed to create server", "error", err)
		os.Exit(1)
	}

	slog.Info("server created",
		"instanceID", server.InstanceID(),
		"subjects", formatSubjects(caps, *agentID),
	)

	// --- Handle graceful shutdown ---
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		slog.Info("shutting down", "signal", sig)
		cancel()
		if err := server.Shutdown(context.Background()); err != nil {
			slog.Warn("shutdown error", "error", err)
		}
	}()

	// --- Start serving (blocking) ---
	slog.Info("server is ready, waiting for requests")
	if err := server.Serve(ctx); err != nil {
		slog.Error("server error", "error", err)
		os.Exit(1)
	}

	slog.Info("agent stopped")
}

// envOrDefault returns the environment variable value or a default.
func envOrDefault(key, defaultVal string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultVal
}

// formatSubjects returns a human-readable list of subscription subjects.
func formatSubjects(caps []string, agentID string) []string {
	subs := make([]string, 0, len(caps)*2)
	for _, cap := range caps {
		subs = append(subs,
			fmt.Sprintf("a2a.%s.%s (queue)", cap, agentID),
			fmt.Sprintf("a2a.%s.%s.instances.<instance>", cap, agentID),
		)
	}
	return subs
}
