// Command client demonstrates the A2A NATS Transport client tool.
//
// This tool demonstrates how to:
//  1. Discover Agents via Consumer Fetch (Repository)
//  2. Send synchronous messages to an Agent
//  3. Send streaming messages and receive event sequences
//  4. List discovered Agents and their instances
//  5. Get a task by ID
//  6. Cancel a task
//  7. List all tasks from an agent
//  8. Subscribe to task status update events
//
// Usage:
//
//	go run ./cmd/client/ --mode discover
//	go run ./cmd/client/ --mode send --agent-subject a2a.echo.echo-agent
//	go run ./cmd/client/ --mode stream --agent-subject a2a.echo.echo-agent
//	go run ./cmd/client/ --mode send --cap echo                       # discover by capability
//	go run ./cmd/client/ --mode all                                    # discover → send → stream
//	go run ./cmd/client/                                               # equivalent to --mode all
//	go run ./cmd/client/ --mode get-task --agent-subject a2a.echo.echo-agent
//	go run ./cmd/client/ --mode cancel --agent-subject a2a.echo.echo-agent
//	go run ./cmd/client/ --mode list-tasks --agent-subject a2a.echo.echo-agent
//	go run ./cmd/client/ --mode subscribe --agent-subject a2a.echo.echo-agent
//
// Environment variables:
//
//	NATS_URL        — NATS server URL (default: nats://localhost:4222)
//	NATS_CREDS      — Path to NATS credentials file (.creds)
//	NATS_USER       — NATS username
//	NATS_PASS       — NATS password
//	AGENT_SUBJECT   — Target agent subject (default: a2a.echo.echo-agent)
//	CLIENT_MODE     — Operation mode: discover, send, stream, get-task, cancel, list-tasks, subscribe, all (default: all)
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
		"Operation mode: discover, send, stream, get-task, cancel, list-tasks, subscribe, all")
	message := flag.String("message", "Hello Agent!",
		"Message text to send")
	taskID := flag.String("task-id", "",
		"Task ID for task operations (get-task, cancel, subscribe); if empty, creates a new task first")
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
Agent discovery, synchronous messaging, streaming, task management,
and subscription.

Usage:
  client [flags]

Operation modes:
  discover     List all discovered Agents and their instances
  send         Send a single message and show the response
  stream       Send a streaming message and show all events
  get-task     Send a message and retrieve the task by ID (or use --task-id)
  cancel       Send a message then cancel the task (or use --task-id)
  list-tasks   List all tasks from the target agent
  subscribe    Send a message and subscribe to task status updates (or use --task-id)
  all          (default) discover → send → stream → get-task → cancel → list-tasks → subscribe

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
  CLIENT_MODE     Operation mode: discover, send, stream, get-task, cancel, list-tasks, subscribe, all

Authentication priority:
  1. --creds / NATS_CREDS (credentials file, highest priority)
  2. URL embedded user:pass (nats://user:pass@host:port)
  3. --user / NATS_USER + --pass / NATS_PASS

Subject resolution priority:
  1. --cap flag (discovers agent subject by capability)
  2. --agent-subject / AGENT_SUBJECT env (direct subject)

Task ID resolution:
  1. --task-id flag (operates on existing task directly)
  2. Sends a new message and extracts the task ID from the response

Examples:
  # Discover all agents
  go run ./cmd/client/ --mode discover

  # Use credentials file
  go run ./cmd/client/ --creds ~/.nats/creds/myapp/myuser.creds --mode discover

  # Send a message to a specific agent subject
  go run ./cmd/client/ --mode send --agent-subject a2a.echo.echo-agent

  # Send a message to the first agent with capability "echo"
  go run ./cmd/client/ --mode send --cap echo

  # Get a task by ID
  go run ./cmd/client/ --mode get-task --agent-subject a2a.echo.echo-agent --task-id <taskID>

  # Cancel a task
  go run ./cmd/client/ --mode cancel --agent-subject a2a.echo.echo-agent --task-id <taskID>

  # List all tasks
  go run ./cmd/client/ --mode list-tasks --agent-subject a2a.echo.echo-agent

  # Subscribe to task updates
  go run ./cmd/client/ --mode subscribe --agent-subject a2a.echo.echo-agent --task-id <taskID>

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

	// --- Create client (used by most modes) ---
	needsClient := *mode != "discover"
	var client *a2aclient.Client
	if needsClient {
		client, err = resolveClient(ctx, nc, repo, *cap, *agentSubject, *timeout)
		if err != nil {
			slog.Error("failed to create client", "error", err)
			os.Exit(1)
		}
		defer client.Destroy()
	}

	// --- Execute selected mode(s) ---
	switch *mode {
	case "discover":
		runDiscover(ctx, repo, *cap)

	case "send":
		runSend(ctx, client, *message)

	case "stream":
		runStream(ctx, client, *message)

	case "get-task":
		runGetTask(ctx, client, *message, *taskID)

	case "cancel":
		runCancelTask(ctx, client, *message, *taskID)

	case "list-tasks":
		runListTasks(ctx, client)

	case "subscribe":
		runSubscribeToTask(ctx, client, *message, *taskID)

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
		runSend(ctx, client, *message)

		fmt.Println()
		fmt.Println("╔══════════════════════════════════════════════╗")
		fmt.Println("║  3. Streaming Message                       ║")
		fmt.Println("╚══════════════════════════════════════════════╝")
		runStream(ctx, client, *message)

		fmt.Println()
		fmt.Println("╔══════════════════════════════════════════════╗")
		fmt.Println("║  4. Get Task (Retrieve by ID)               ║")
		fmt.Println("╚══════════════════════════════════════════════╝")
		runGetTask(ctx, client, *message, *taskID)

		fmt.Println()
		fmt.Println("╔══════════════════════════════════════════════╗")
		fmt.Println("║  5. Cancel Task                             ║")
		fmt.Println("╚══════════════════════════════════════════════╝")
		runCancelTask(ctx, client, *message, *taskID)

		fmt.Println()
		fmt.Println("╔══════════════════════════════════════════════╗")
		fmt.Println("║  6. List Tasks                              ║")
		fmt.Println("╚══════════════════════════════════════════════╝")
		runListTasks(ctx, client)

		fmt.Println()
		fmt.Println("╔══════════════════════════════════════════════╗")
		fmt.Println("║  7. Subscribe to Task Events                ║")
		fmt.Println("╚══════════════════════════════════════════════╝")
		// Demonstrate SubscribeToTask by:
		//   1. Creating a task via streaming (showing its lifecycle events)
		//   2. Then subscribing to it to demonstrate the subscription API.
		// SubscribeToTask monitors an active (in-progress) execution.
		// With a synchronous agent (like our echo), the task may complete
		// before subscription is established — both outcomes are informative.
		runSubscribeToTask(ctx, client, *message, "")

	default:
		fmt.Fprintf(os.Stderr, "unknown mode: %s (valid: discover, send, stream, get-task, cancel, list-tasks, subscribe, all)\n", *mode)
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

// --- Helper: send and extract task ID ---

// sendAndExtractTaskID sends a message and extracts the task ID from the response.
// Returns empty string if the result is not a Task type.
func sendAndExtractTaskID(ctx context.Context, client *a2aclient.Client, msgText string) string {
	result, err := client.SendMessage(ctx, &a2a.SendMessageRequest{
		Message: &a2a.Message{
			ID:    a2a.NewMessageID(),
			Role:  a2a.MessageRoleUser,
			Parts: []*a2a.Part{a2a.NewTextPart(msgText)},
		},
	})
	if err != nil {
		slog.Warn("send message to extract task ID", "error", err)
		return ""
	}
	task, ok := result.(*a2a.Task)
	if !ok {
		slog.Warn("result is not a Task", "type", fmt.Sprintf("%T", result))
		return ""
	}
	return string(task.ID)
}

// sendStreamingAndExtractTaskID sends a streaming message and extracts the task ID
// from the first event without waiting for the task to complete.
// This is useful for operations like cancel that need the task ID while the task
// is still being processed.
func sendStreamingAndExtractTaskID(ctx context.Context, client *a2aclient.Client, msgText string) string {
	req := &a2a.SendMessageRequest{
		Message: &a2a.Message{
			ID:    a2a.NewMessageID(),
			Role:  a2a.MessageRoleUser,
			Parts: []*a2a.Part{a2a.NewTextPart(msgText)},
		},
	}

	for event, err := range client.SendStreamingMessage(ctx, req) {
		if err != nil {
			slog.Warn("streaming message error", "error", err)
			return ""
		}

		// The first event is typically a Task with state TASK_STATE_SUBMITTED
		if task, ok := event.(*a2a.Task); ok {
			return string(task.ID)
		}
		// Fallback: extract from status update
		if status, ok := event.(*a2a.TaskStatusUpdateEvent); ok {
			return string(status.TaskID)
		}
		break // Only need the first event
	}

	slog.Warn("no events received from streaming message")
	return ""
}

// --- Mode: get-task ---

// runGetTask retrieves a task by ID using GetTask.
// If taskID is empty, sends a message first to create one.
func runGetTask(ctx context.Context, client *a2aclient.Client, msgText, taskID string) {
	if taskID == "" {
		fmt.Println("  Sending a message to create a task...")
		taskID = sendAndExtractTaskID(ctx, client, msgText)
		if taskID == "" {
			fmt.Println("  ❌ Could not obtain task ID")
			return
		}
		fmt.Printf("  Created task: %s\n", taskID)
	}

	slog.Info("retrieving task", "taskID", taskID)
	task, err := client.GetTask(ctx, &a2a.GetTaskRequest{ID: a2a.TaskID(taskID)})
	if err != nil {
		fmt.Printf("  ❌ GetTask failed: %v\n", err)
		return
	}

	fmt.Printf("  Task ID:    %s\n", task.ID)
	fmt.Printf("  State:      %s\n", task.Status.State)
	fmt.Printf("  History:    %d message(s)\n", len(task.History))
	if task.Status.Message != nil && len(task.Status.Message.Parts) > 0 {
		fmt.Printf("  Response:   %s\n", task.Status.Message.Parts[0].Text())
	}
}

// --- Mode: cancel ---

// runCancelTask sends a message then cancels the task (or cancels by taskID).
// If taskID is empty, sends a message first to create one.
func runCancelTask(ctx context.Context, client *a2aclient.Client, msgText, taskID string) {
	if taskID == "" {
		fmt.Println("  Sending a message to create a task...")
		taskID = sendStreamingAndExtractTaskID(ctx, client, msgText)
		if taskID == "" {
			fmt.Println("  ❌ Could not obtain task ID")
			return
		}
		fmt.Printf("  Created task: %s\n", taskID)
	}

	slog.Info("cancelling task", "taskID", taskID)
	task, err := client.CancelTask(ctx, &a2a.CancelTaskRequest{ID: a2a.TaskID(taskID)})
	if err != nil {
		fmt.Printf("  ❌ CancelTask failed: %v\n", err)
		return
	}

	fmt.Printf("  Task ID:    %s\n", task.ID)
	fmt.Printf("  State:      %s\n", task.Status.State)
	fmt.Printf("  History:    %d message(s)\n", len(task.History))
}

// --- Mode: list-tasks ---

// runListTasks lists all tasks from the target agent.
func runListTasks(ctx context.Context, client *a2aclient.Client) {
	slog.Info("listing tasks")
	resp, err := client.ListTasks(ctx, &a2a.ListTasksRequest{})
	if err != nil {
		fmt.Printf("  ❌ ListTasks failed: %v\n", err)
		return
	}

	if len(resp.Tasks) == 0 {
		fmt.Println("  No tasks found. Send a message first to create a task.")
		return
	}

	fmt.Printf("  Found %d task(s):\n", len(resp.Tasks))
	for i, t := range resp.Tasks {
		fmt.Printf("    [%d] %s (state: %s)\n", i+1, t.ID, t.Status.State)
		if t.Status.Message != nil && len(t.Status.Message.Parts) > 0 {
			fmt.Printf("        Response: %s\n", t.Status.Message.Parts[0].Text())
		}
	}
}

// --- Mode: subscribe ---

// runSubscribeToTask sends a streaming message and subscribes to task updates.
// If taskID is provided, subscribes to updates for the given task.
// SubscribeToTask uses the same Request/Reply + Inbox streaming pattern as
// SendStreamingMessage — it sends a request to the agent entry subject with
// Nats-Operation: tasks/subscribeToTask, and receives events via the reply inbox.
// The server-side a2asrv.RequestHandler.SubscribeToTask handles the Resubscribe call.
func runSubscribeToTask(ctx context.Context, client *a2aclient.Client, msgText, taskID string) {
	if taskID == "" {
		// Send a streaming message and collect the task ID from the final event
		fmt.Println("  Sending a streaming message to create a task...")
		var lastTaskID string

		for event, err := range client.SendStreamingMessage(ctx, &a2a.SendMessageRequest{
			Message: &a2a.Message{
				ID:    a2a.NewMessageID(),
				Role:  a2a.MessageRoleUser,
				Parts: []*a2a.Part{a2a.NewTextPart(msgText)},
			},
		}) {
			if err != nil {
				fmt.Printf("  ❌ Stream error: %v\n", err)
				return
			}
			switch e := event.(type) {
			case *a2a.Task:
				lastTaskID = string(e.ID)
				fmt.Printf("  Task created: %s (state: %s)\n", e.ID, e.Status.State)
			case *a2a.TaskStatusUpdateEvent:
				fmt.Printf("  Status update: %s\n", e.Status.State)
			case *a2a.Message:
				text := ""
				if len(e.Parts) > 0 {
					text = e.Parts[0].Text()
				}
				fmt.Printf("  Message: %s\n", text)
			}
		}

		if lastTaskID == "" {
			fmt.Println("  ❌ Could not obtain task ID from stream")
			return
		}
		taskID = lastTaskID
	}

	fmt.Printf("  Subscribing to task events for: %s\n", taskID)
	slog.Info("subscribing to task", "taskID", taskID)

	eventCount := 0
	for event, err := range client.SubscribeToTask(ctx, &a2a.SubscribeToTaskRequest{
		ID: a2a.TaskID(taskID),
	}) {
	if err != nil {
		// "no active execution" means the task completed before the subscription
		// could be established — expected for synchronous agents like our echo.
		if strings.Contains(err.Error(), "no active execution") {
			fmt.Printf("  ℹ️  Task already completed before subscription was established.\n")
			fmt.Printf("     SubscribeToTask monitors active (in-progress) task executions.\n")
			fmt.Printf("     To receive events during execution, use SendStreamingMessage.\n")
		} else {
			fmt.Printf("  ❌ Subscribe error: %v\n", err)
		}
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
			fmt.Printf("    Type:    Task\n")
			fmt.Printf("    ID:      %s\n", e.ID)
			fmt.Printf("    State:   %s\n", e.Status.State)
		default:
			fmt.Printf("    Type:    %T\n", e)
		}
	}

	if eventCount == 0 {
		fmt.Println("  No events received via SubscribeToTask.")
	} else {
		fmt.Printf("  Received %d event(s). Subscription completed.\n", eventCount)
	}
}

// envOrDefault returns the environment variable value or a default.
func envOrDefault(key, defaultVal string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultVal
}
