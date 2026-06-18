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

	// --- Execute selected mode(s) ---
	switch *mode {
	case "discover":
		runDiscover(ctx, repo, *cap)

	case "send":
		client, err := resolveClient(ctx, nc, repo, *cap, *agentSubject, *timeout)
		if err != nil {
			slog.Error("failed to create client", "error", err)
			os.Exit(1)
		}
		defer client.Destroy()
		runSend(ctx, client, *message)

	case "stream":
		client, err := resolveClient(ctx, nc, repo, *cap, *agentSubject, *timeout)
		if err != nil {
			slog.Error("failed to create client", "error", err)
			os.Exit(1)
		}
		defer client.Destroy()
		runStream(ctx, client, *message)

	case "all":
		fmt.Println()
		fmt.Println("╔══════════════════════════════════════════════╗")
		fmt.Println("║  1. Discovering Agents                      ║")
		fmt.Println("╚══════════════════════════════════════════════╝")
		runDiscover(ctx, repo, *cap)

		client, err := resolveClient(ctx, nc, repo, *cap, *agentSubject, *timeout)
		if err != nil {
			slog.Error("failed to create client", "error", err)
			os.Exit(1)
		}
		defer client.Destroy()

		fmt.Println()
		fmt.Println("╔══════════════════════════════════════════════╗")
		fmt.Println("║  2. Sending Message (Sync)                  ║")
		fmt.Println("╚══════════════════════════════════════════════╝")
		runSend(ctx, client, *message)

		fmt.Println()
		fmt.Println("╔══════════════════════════════════════════════╗")
		fmt.Println("║  3. Streaming Message                       ║")
		fmt.Println("╚══════════════════════════════════════════════╝")
		runStream(ctx, client, *message)

	default:
		fmt.Fprintf(os.Stderr, "unknown mode: %s (valid: discover, send, stream, all)\n", *mode)
		os.Exit(1)
	}

	slog.Info("client demo completed")
}

// newClientFromSubject creates a high-level a2aclient.Client for direct NATS subject communication.
// It constructs a minimal AgentCard from the subject and uses NewFromCard + WithNATSTransport.
func newClientFromSubject(ctx context.Context, nc *nats.Conn, subject string, timeout time.Duration) (*a2aclient.Client, error) {
	card := &a2a.AgentCard{
		Name:    subject,
		Version: "1.0.0",
		SupportedInterfaces: []*a2a.AgentInterface{
			{
				URL:             fmt.Sprintf("nats://%s", subject),
				ProtocolBinding: "nats",
				ProtocolVersion: a2a.Version,
			},
		},
		Capabilities: a2a.AgentCapabilities{Streaming: true},
	}
	return a2aclient.NewFromCard(ctx, card,
		natsclient.WithNATSTransport(nc,
			natsclient.WithRequestTimeout(timeout),
			natsclient.WithStreamTimeout(2*time.Minute),
		),
	)
}

// newClientFromAgentEntry creates a high-level a2aclient.Client from a discovered AgentEntry.
// If the entry has a Card, it is used directly via NewFromCard. Otherwise falls back to
// constructing a card from the instance subject.
func newClientFromAgentEntry(ctx context.Context, nc *nats.Conn, entry *registry.AgentEntry, timeout time.Duration) (*a2aclient.Client, string, error) {
	// If the entry has a card, use it directly — this gives the SDK full visibility
	// into the agent's capabilities, interfaces, and protocol version.
	if entry.Card != nil {
		client, err := a2aclient.NewFromCard(ctx, entry.Card,
			natsclient.WithNATSTransport(nc,
				natsclient.WithRequestTimeout(timeout),
				natsclient.WithStreamTimeout(2*time.Minute),
			),
		)
		if err != nil {
			return nil, "", fmt.Errorf("create client from card: %w", err)
		}
		// Extract subject from card for display
		subject := ""
		if len(entry.Card.SupportedInterfaces) > 0 {
			subject = strings.TrimPrefix(entry.Card.SupportedInterfaces[0].URL, "nats://")
		}
		return client, subject, nil
	}

	// Fallback: extract subject from first instance and construct a minimal card.
	if len(entry.Instances) == 0 {
		return nil, "", fmt.Errorf("agent %q has no instances", entry.AgentID)
	}
	subject := entry.Instances[0].Subject
	client, err := newClientFromSubject(ctx, nc, subject, timeout)
	if err != nil {
		return nil, "", fmt.Errorf("create client from instance subject: %w", err)
	}
	return client, subject, nil
}

// resolveClient creates a high-level a2aclient.Client based on capability or subject.
//
// Priority:
//  1. If cap is non-empty, search the repository for an agent with that capability
//     and create a client from its AgentCard (or fall back to instance subject).
//  2. If subject is non-empty, create a client from that subject directly.
//  3. Default to "a2a.echo.echo-agent".
func resolveClient(ctx context.Context, nc *nats.Conn, repo *registry.Repository, cap, subject string, timeout time.Duration) (*a2aclient.Client, error) {
	if cap != "" {
		agents, err := repo.Search(ctx, registry.AgentFilter{Capability: cap})
		if err != nil {
			return nil, fmt.Errorf("search agents by capability: %w", err)
		}
		if len(agents) == 0 {
			return nil, fmt.Errorf("no agents found with capability %q", cap)
		}
		client, resolvedSubject, err := newClientFromAgentEntry(ctx, nc, agents[0], timeout)
		if err != nil {
			return nil, err
		}
		slog.Info("resolved client by capability", "cap", cap, "subject", resolvedSubject)
		return client, nil
	}

	if subject == "" {
		subject = "a2a.echo.echo-agent" // default fallback
	}

	slog.Info("creating client for subject", "subject", subject)
	return newClientFromSubject(ctx, nc, subject, timeout)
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

// runSend sends a synchronous message via the high-level a2aclient.Client.
func runSend(ctx context.Context, client *a2aclient.Client, msgText string) {
	slog.Info("sending message")

	result, err := client.SendMessage(ctx, &a2a.SendMessageRequest{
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

// runStream sends a streaming message via the high-level a2aclient.Client and prints all events.
func runStream(ctx context.Context, client *a2aclient.Client, msgText string) {
	slog.Info("sending streaming message")

	eventCount := 0
	for event, err := range client.SendStreamingMessage(ctx, &a2a.SendMessageRequest{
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
