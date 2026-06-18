// Command client demonstrates the A2A NATS Transport client tool.
//
// This tool demonstrates how to:
//  1. Discover Agents via Consumer Fetch (Repository)
//  2. Send synchronous messages to an Agent
//  3. Send streaming messages and receive event sequences
//  4. List discovered Agents and their instances
//
// Usage:
//
//	go run ./cmd/client/ --mode discover
//	go run ./cmd/client/ --mode send --agent-subject a2a.echo.echo-agent
//	go run ./cmd/client/ --mode stream --agent-subject a2a.echo.echo-agent
//	go run ./cmd/client/ --mode send --cap echo                       # discover by capability
//	go run ./cmd/client/ --mode all                                    # discover → send → stream
//	go run ./cmd/client/                                               # equivalent to --mode all
//
// Environment variables:
//
//	NATS_URL        — NATS server URL (default: nats://localhost:4222)
//	NATS_CREDS      — Path to NATS credentials file (.creds)
//	NATS_USER       — NATS username
//	NATS_PASS       — NATS password
//	AGENT_SUBJECT   — Target agent subject (default: a2a.echo.echo-agent)
//	CLIENT_MODE     — Operation mode: discover, send, stream, all (default: all)
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/nats-io/nats.go"

	"github.com/IchiroFan/a2a-nats/pkg/natsclient"
	"github.com/IchiroFan/a2a-nats/pkg/registry"
)

func main() {
	// --- CLI flag definitions ---
	natsURL := flag.String("nats-url", envOrDefault("NATS_URL", nats.DefaultURL),
		"NATS server URL (supports nats://user:pass@host:port)")
	agentSubject := flag.String("agent-subject", envOrDefault("AGENT_SUBJECT", ""),
		"Target agent NATS subject (e.g. a2a.echo.echo-agent)")
	mode := flag.String("mode", envOrDefault("CLIENT_MODE", "all"),
		"Operation mode: discover, send, stream, all")
	message := flag.String("message", "Hello Agent!",
		"Message text to send")
	timeout := flag.Duration("timeout", 30*time.Second,
		"Request timeout for synchronous operations")
	creds := flag.String("creds", os.Getenv("NATS_CREDS"),
		"Path to NATS credentials file (.creds)")
	user := flag.String("user", os.Getenv("NATS_USER"),
		"NATS username (alternative to creds file)")
	pass := flag.String("pass", os.Getenv("NATS_PASS"),
		"NATS password (alternative to creds file)")
	cap := flag.String("cap", "",
		"Agent capability for discovery-based addressing (overrides --agent-subject)")
	showHelp := flag.Bool("help", false, "Show usage help")

	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, `A2A Client Tool — NATS Transport Demo

Demonstrates the A2A NATS Transport client capabilities including
Agent discovery, synchronous messaging, and streaming.

Usage:
  client [flags]

Operation modes:
  discover     List all discovered Agents and their instances
  send         Send a single message and show the response
  stream       Send a streaming message and show all events
  all          (default) discover → send → stream

Flags:
`)
		flag.PrintDefaults()
		fmt.Fprintf(os.Stderr, `
Environment variables (overridden by flags):
  NATS_URL        NATS server URL
  NATS_CREDS      Path to NATS credentials file (.creds)
  NATS_USER       NATS username
  NATS_PASS       NATS password
  AGENT_SUBJECT   Target agent subject
  CLIENT_MODE     Operation mode: discover, send, stream, all

Authentication priority:
  1. --creds / NATS_CREDS (credentials file, highest priority)
  2. URL embedded user:pass (nats://user:pass@host:port)
  3. --user / NATS_USER + --pass / NATS_PASS

Subject resolution priority:
  1. --cap flag (discovers agent subject by capability)
  2. --agent-subject / AGENT_SUBJECT env (direct subject)

Examples:
  # Discover all agents
  go run ./cmd/client/ --mode discover

  # Use credentials file
  go run ./cmd/client/ --creds ~/.nats/creds/myapp/myuser.creds --mode discover

  # Send a message to a specific agent subject
  go run ./cmd/client/ --mode send --agent-subject a2a.echo.echo-agent

  # Send a message to the first agent with capability "echo"
  go run ./cmd/client/ --mode send --cap echo

  # Run full demo with capability-based discovery
  go run ./cmd/client/ --cap echo

`)
	}

	flag.Parse()

	if *showHelp {
		flag.Usage()
		return
	}

	// --- Logger setup ---
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	slog.Info("starting client",
		"natsURL", *natsURL,
		"mode", *mode,
		"cap", *cap,
		"agentSubject", *agentSubject,
	)

	// --- Connect to NATS with authentication ---
	var natsOpts []nats.Option
	natsOpts = append(natsOpts,
		nats.Name("a2a-client-demo"),
		nats.ErrorHandler(func(conn *nats.Conn, sub *nats.Subscription, err error) {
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
		}),
	)
	if *creds != "" {
		natsOpts = append(natsOpts, nats.UserCredentials(*creds))
	} else if *user != "" && *pass != "" {
		natsOpts = append(natsOpts, nats.UserInfo(*user, *pass))
	}
	// URL-embedded credentials (nats://user:pass@host) work natively
	nc, err := nats.Connect(*natsURL, natsOpts...)
	if err != nil {
		slog.Error("failed to connect to NATS", "error", err)
		os.Exit(1)
	}
	defer nc.Close()
	slog.Info("connected to NATS")

	ctx := context.Background()

	// --- Create Repository for Agent discovery ---
	repo, err := registry.NewRepository(nc)
	if err != nil {
		slog.Error("failed to create repository", "error", err)
		os.Exit(1)
	}

	// Resolve target subject if --cap is specified
	subject := *agentSubject
	if *cap != "" {
		resolved, err := resolveSubjectByCapability(ctx, repo, *cap)
		if err != nil {
			slog.Error("failed to resolve subject by capability", "cap", *cap, "error", err)
			os.Exit(1)
		}
		subject = resolved
		slog.Info("resolved subject by capability", "cap", *cap, "subject", subject)
	}
	if subject == "" {
		subject = "a2a.echo.echo-agent" // default fallback
	}

	// --- Execute selected mode(s) ---
	switch *mode {
	case "discover":
		runDiscover(ctx, repo, *cap)

	case "send":
		runSend(ctx, nc, subject, *message, *timeout)

	case "stream":
		runStream(ctx, nc, subject, *message, *timeout)

	case "all":
		fmt.Println()
		fmt.Println("╔══════════════════════════════════════════════╗")
		fmt.Println("║  1. Discovering Agents                      ║")
		fmt.Println("╚══════════════════════════════════════════════╝")
		runDiscover(ctx, repo, *cap)

		fmt.Println()
		fmt.Println("╔══════════════════════════════════════════════╗")
		fmt.Println("║  2. Sending Message (Sync)                  ║")
		fmt.Println("╚══════════════════════════════════════════════╝")
		runSend(ctx, nc, subject, *message, *timeout)

		fmt.Println()
		fmt.Println("╔══════════════════════════════════════════════╗")
		fmt.Println("║  3. Streaming Message                       ║")
		fmt.Println("╚══════════════════════════════════════════════╝")
		runStream(ctx, nc, subject, *message, *timeout)

	default:
		fmt.Fprintf(os.Stderr, "unknown mode: %s (valid: discover, send, stream, all)\n", *mode)
		os.Exit(1)
	}

	slog.Info("client demo completed")
}

// resolveSubjectByCapability discovers the first agent with the given
// capability and returns its general entry subject.
func resolveSubjectByCapability(ctx context.Context, repo *registry.Repository, capability string) (string, error) {
	agents, err := repo.Search(ctx, registry.AgentFilter{Capability: capability})
	if err != nil {
		return "", fmt.Errorf("search agents by capability: %w", err)
	}
	if len(agents) == 0 {
		return "", fmt.Errorf("no agents found with capability %q", capability)
	}
	// Use the first agent's general entry subject derived from its card interface.
	agent := agents[0]
	if agent.Card != nil && len(agent.Card.SupportedInterfaces) > 0 {
		url := agent.Card.SupportedInterfaces[0].URL
		subject := strings.TrimPrefix(url, "nats://")
		return subject, nil
	}
	// Fallback: construct subject from agent ID and first instance.
	if len(agent.Instances) > 0 {
		return agent.Instances[0].Subject, nil
	}
	return "", fmt.Errorf("no interface or instance found for agent %q", agent.AgentID)
}

// --- Mode: discover ---

// runDiscover lists all discovered Agents via Consumer Fetch.
// If capability is non-empty, only agents with that capability are shown.
func runDiscover(ctx context.Context, repo *registry.Repository, capability string) {
	slog.Info("discovering agents via Consumer Fetch...")

	var agents []*registry.AgentEntry
	var err error
	if capability != "" {
		agents, err = repo.Search(ctx, registry.AgentFilter{Capability: capability})
	} else {
		agents, err = repo.List(ctx)
	}
	if err != nil {
		slog.Warn("failed to list agents", "error", err)
		return
	}

	if len(agents) == 0 {
		fmt.Println("  No agents discovered. Ensure an Agent Server is running.")
		return
	}

	fmt.Printf("  Discovered %d agent(s):\n", len(agents))
	for _, a := range agents {
		status := a.Status
		if status == "" {
			status = "online"
		}
		fmt.Printf("    • %s\n", a.AgentID)
		fmt.Printf("      Status: %s | Version: %s | Revision: %d\n",
			status, a.Version, a.Revision)
		fmt.Printf("      Capabilities: %s\n", strings.Join(a.Capabilities, ", "))
		fmt.Printf("      Instances (%d):\n", len(a.Instances))
		for _, inst := range a.Instances {
			fmt.Printf("        - %s\n", inst.InstanceID)
			fmt.Printf("          Subject: %s\n", inst.Subject)
			fmt.Printf("          Started: %s\n", inst.StartedAt.Format(time.RFC3339))
		}
	}
}

// --- Mode: send ---

// runSend sends a synchronous message to the target agent.
func runSend(ctx context.Context, nc *nats.Conn, subject, msgText string, timeout time.Duration) {
	slog.Info("sending message", "subject", subject)

	// Create transport
	transport := natsclient.NewTransport(nc,
		natsclient.WithRequestTimeout(timeout),
	)

	// Build service params with the target subject
	params := a2aclient.ServiceParams{
		"subject": {subject},
	}

	// Send message
	result, err := transport.SendMessage(ctx, params, &a2a.SendMessageRequest{
		Message: &a2a.Message{
			ID:    a2a.NewMessageID(),
			Role:  a2a.MessageRoleUser,
			Parts: []*a2a.Part{a2a.NewTextPart(msgText)},
		},
	})
	if err != nil {
		slog.Error("send message failed", "error", err)
		return
	}

	fmt.Printf("  Response type: %T\n", result)

	switch r := result.(type) {
	case *a2a.Task:
		fmt.Printf("  Task ID:    %s\n", r.ID)
		fmt.Printf("  State:      %s\n", r.Status.State)
		fmt.Printf("  History:    %d message(s)\n", len(r.History))
		for i, msg := range r.History {
			text := ""
			if len(msg.Parts) > 0 {
				text = msg.Parts[0].Text()
			}
			fmt.Printf("    [%d] %s: %s\n", i, msg.Role, text)
		}
	case *a2a.Message:
		text := ""
		if len(r.Parts) > 0 {
			text = r.Parts[0].Text()
		}
		fmt.Printf("  Message:    %s\n", text)
	default:
		fmt.Printf("  (unexpected type)\n")
	}
}

// --- Mode: stream ---

// runStream sends a streaming message and prints all received events.
func runStream(ctx context.Context, nc *nats.Conn, subject, msgText string, timeout time.Duration) {
	slog.Info("sending streaming message", "subject", subject)

	transport := natsclient.NewTransport(nc,
		natsclient.WithRequestTimeout(timeout),
		natsclient.WithStreamTimeout(2*time.Minute),
	)

	params := a2aclient.ServiceParams{
		"subject": {subject},
	}

	eventCount := 0
	for event, err := range transport.SendStreamingMessage(ctx, params, &a2a.SendMessageRequest{
		Message: &a2a.Message{
			ID:    a2a.NewMessageID(),
			Role:  a2a.MessageRoleUser,
			Parts: []*a2a.Part{a2a.NewTextPart(msgText)},
		},
	}) {
		if err != nil {
			fmt.Printf("  ❌ Stream error: %v\n", err)
			break
		}

		eventCount++
		fmt.Printf("  Event #%d:\n", eventCount)

		switch e := event.(type) {
		case *a2a.TaskStatusUpdateEvent:
			fmt.Printf("    Type:    StatusUpdate\n")
			fmt.Printf("    State:   %s\n", e.Status.State)
			if e.Status.Message != nil && len(e.Status.Message.Parts) > 0 {
				fmt.Printf("    Message: %s\n", e.Status.Message.Parts[0].Text())
			}
		case *a2a.Message:
			text := ""
			if len(e.Parts) > 0 {
				text = e.Parts[0].Text()
			}
			fmt.Printf("    Type:    Message\n")
			fmt.Printf("    Role:    %s\n", e.Role)
			fmt.Printf("    Text:    %s\n", text)
		case *a2a.Task:
			fmt.Printf("    Type:    Task (final)\n")
			fmt.Printf("    ID:      %s\n", e.ID)
			fmt.Printf("    State:   %s\n", e.Status.State)
		default:
			fmt.Printf("    Type:    %T\n", e)
		}
	}

	if eventCount == 0 {
		fmt.Println("  No events received (agent may not be available)")
	} else {
		fmt.Printf("  Received %d event(s). Stream completed.\n", eventCount)
	}
}

// envOrDefault returns the environment variable value or a default.
func envOrDefault(key, defaultVal string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultVal
}
