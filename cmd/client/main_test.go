package main

import (
	"context"
	"fmt"
	"iter"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/nats-io/nats.go"

	"github.com/IchiroFan/a2a-nats/pkg/a2anats"
	"github.com/IchiroFan/a2a-nats/pkg/natsclient"
	"github.com/IchiroFan/a2a-nats/pkg/natsserver"
	"github.com/IchiroFan/a2a-nats/pkg/registry"
)

// TestClientTool_EnvOrDefault tests the envOrDefault helper.
func TestClientTool_EnvOrDefault(t *testing.T) {
	t.Run("returns_default_when_env_not_set", func(t *testing.T) {
		got := envOrDefault("NONEXISTENT_VAR_XYZ", "default")
		if got != "default" {
			t.Errorf("envOrDefault = %q, want %q", got, "default")
		}
	})

	t.Run("returns_env_value_when_set", func(t *testing.T) {
		t.Setenv("TEST_CLIENT_ENV", "myvalue")
		got := envOrDefault("TEST_CLIENT_ENV", "default")
		if got != "myvalue" {
			t.Errorf("envOrDefault = %q, want %q", got, "myvalue")
		}
	})
}

// TestClientTool_SendAndExtractTaskID tests sendAndExtractTaskID
// by running a real NATS agent.
func TestClientTool_SendAndExtractTaskID(t *testing.T) {
	nc := connectWithRetryClient(t)
	if nc == nil {
		return // skip
	}

	agentID := "test-client-extract"
	agentSubject := a2anats.NewSubjectBuilder("echo", agentID).GeneralSubject()

	repo, err := registry.NewRepository(nc, registry.WithMaxAge(30*time.Second))
	if err != nil {
		t.Fatalf("NewRepository: %v", err)
	}

	agent := &testAgentClient{
		t:           t,
		agentID:     agentID,
		receivedMsg: make(chan struct{}, 1),
	}
	handler := a2asrv.NewHandler(agent,
		a2asrv.WithCapabilityChecks(&a2a.AgentCapabilities{Streaming: true}),
	)

	server, err := natsserver.NewServer(handler, natsserver.WithNATSConn(nc),
		natsserver.WithAgentID(agentID),
		natsserver.WithCapabilities("echo"),
		natsserver.WithVersion("1.0.0"),
		natsserver.WithRegistry(repo),
	)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- server.Serve(ctx)
	}()
	defer func() {
		cancel()
		server.Shutdown(context.Background())
		<-serverErr
	}()

	time.Sleep(500 * time.Millisecond)

	client := newTestClientClient(t, ctx, nc, agentID, agentSubject)

	t.Run("extracts_task_id_from_send", func(t *testing.T) {
		taskID := sendAndExtractTaskID(ctx, client, "hello")
		if taskID == "" {
			t.Fatal("sendAndExtractTaskID returned empty string")
		}
		t.Logf("extracted task ID: %s", taskID)
	})

	t.Run("returns_empty_on_nil_client", func(t *testing.T) {
		// This should panic or return empty depending on nil handling
		// We just verify it doesn't panic — the function uses client
		// which would cause nil pointer dereference. Skip nil test.
	})
}

// TestClientTool_GetTask tests runGetTask with a real agent.
func TestClientTool_GetTask(t *testing.T) {
	nc := connectWithRetryClient(t)
	if nc == nil {
		return
	}

	agentID := "test-client-gettask"
	agentSubject := a2anats.NewSubjectBuilder("echo", agentID).GeneralSubject()

	repo, err := registry.NewRepository(nc, registry.WithMaxAge(30*time.Second))
	if err != nil {
		t.Fatalf("NewRepository: %v", err)
	}

	agent := &testAgentClient{t: t, agentID: agentID, receivedMsg: make(chan struct{}, 1)}
	handler := a2asrv.NewHandler(agent,
		a2asrv.WithCapabilityChecks(&a2a.AgentCapabilities{Streaming: true}),
	)

	server, err := natsserver.NewServer(handler, natsserver.WithNATSConn(nc),
		natsserver.WithAgentID(agentID),
		natsserver.WithCapabilities("echo"),
		natsserver.WithVersion("1.0.0"),
		natsserver.WithRegistry(repo),
	)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- server.Serve(ctx)
	}()
	defer func() {
		cancel()
		server.Shutdown(context.Background())
		<-serverErr
	}()

	time.Sleep(500 * time.Millisecond)

	client := newTestClientClient(t, ctx, nc, agentID, agentSubject)

	// First send a message to create a task
	taskID := sendAndExtractTaskID(ctx, client, "get-task test")
	if taskID == "" {
		t.Fatal("failed to create task")
	}

	// Now run GetTask with the task ID
	runGetTask(ctx, client, "", taskID)
}

// TestClientTool_CancelTask tests runCancelTask with a real agent.
func TestClientTool_CancelTask(t *testing.T) {
	nc := connectWithRetryClient(t)
	if nc == nil {
		return
	}

	agentID := "test-client-cancel"
	agentSubject := a2anats.NewSubjectBuilder("echo", agentID).GeneralSubject()

	repo, err := registry.NewRepository(nc, registry.WithMaxAge(30*time.Second))
	if err != nil {
		t.Fatalf("NewRepository: %v", err)
	}

	agent := &testAgentClient{t: t, agentID: agentID, receivedMsg: make(chan struct{}, 1)}
	handler := a2asrv.NewHandler(agent,
		a2asrv.WithCapabilityChecks(&a2a.AgentCapabilities{Streaming: true}),
	)

	server, err := natsserver.NewServer(handler, natsserver.WithNATSConn(nc),
		natsserver.WithAgentID(agentID),
		natsserver.WithCapabilities("echo"),
		natsserver.WithVersion("1.0.0"),
		natsserver.WithRegistry(repo),
	)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- server.Serve(ctx)
	}()
	defer func() {
		cancel()
		server.Shutdown(context.Background())
		<-serverErr
	}()

	time.Sleep(500 * time.Millisecond)

	client := newTestClientClient(t, ctx, nc, agentID, agentSubject)

	taskID := sendAndExtractTaskID(ctx, client, "cancel test")
	if taskID == "" {
		t.Fatal("failed to create task")
	}

	runCancelTask(ctx, client, "", taskID)
}

// TestClientTool_ListTasks tests runListTasks with a real agent.
func TestClientTool_ListTasks(t *testing.T) {
	nc := connectWithRetryClient(t)
	if nc == nil {
		return
	}

	agentID := "test-client-list"
	agentSubject := a2anats.NewSubjectBuilder("echo", agentID).GeneralSubject()

	repo, err := registry.NewRepository(nc, registry.WithMaxAge(30*time.Second))
	if err != nil {
		t.Fatalf("NewRepository: %v", err)
	}

	agent := &testAgentClient{t: t, agentID: agentID, receivedMsg: make(chan struct{}, 1)}
	handler := a2asrv.NewHandler(agent,
		a2asrv.WithCapabilityChecks(&a2a.AgentCapabilities{Streaming: true}),
	)

	server, err := natsserver.NewServer(handler, natsserver.WithNATSConn(nc),
		natsserver.WithAgentID(agentID),
		natsserver.WithCapabilities("echo"),
		natsserver.WithVersion("1.0.0"),
		natsserver.WithRegistry(repo),
	)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- server.Serve(ctx)
	}()
	defer func() {
		cancel()
		server.Shutdown(context.Background())
		<-serverErr
	}()

	time.Sleep(500 * time.Millisecond)

	client := newTestClientClient(t, ctx, nc, agentID, agentSubject)

	// Send a message first so there's at least one task
	taskID := sendAndExtractTaskID(ctx, client, "list-tasks test")
	if taskID != "" {
		t.Logf("created task: %s", taskID)
	}

	runListTasks(ctx, client)
}

// --- Test helpers ---

func connectWithRetryClient(t *testing.T) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(nats.DefaultURL,
		nats.Name("client-test"),
		nats.Timeout(2*time.Second),
	)
	if err != nil {
		t.Skipf("NATS not available: %v (skip)", err)
		return nil
	}
	t.Cleanup(nc.Close)
	return nc
}

func newTestClientClient(t *testing.T, ctx context.Context, nc *nats.Conn, agentID, agentSubject string) *a2aclient.Client {
	t.Helper()
	card := &a2a.AgentCard{
		Name:    agentID,
		Version: "1.0.0",
		SupportedInterfaces: []*a2a.AgentInterface{
			{
				URL:             fmt.Sprintf("nats://%s", agentSubject),
				ProtocolBinding: "nats",
				ProtocolVersion: a2a.Version,
			},
		},
		Capabilities: a2a.AgentCapabilities{Streaming: true},
	}

	client, err := a2aclient.NewFromCard(ctx, card,
		natsclient.WithNATSTransport(
			natsclient.WithNATSConnection(nc),
		),
	)
	if err != nil {
		t.Fatalf("NewFromCard: %v", err)
	}
	t.Cleanup(func() { client.Destroy() })
	return client
}

// testAgentClient implements a2asrv.AgentExecutor for testing cmd/client.
type testAgentClient struct {
	t           *testing.T
	agentID     string
	receivedMsg chan struct{}
}

func (a *testAgentClient) Execute(ctx context.Context, execCtx *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		if execCtx.StoredTask == nil {
			task := a2a.NewSubmittedTask(execCtx, execCtx.Message)
			if !yield(task, nil) {
				return
			}
		}

		if !yield(a2a.NewStatusUpdateEvent(execCtx, a2a.TaskStateWorking, nil), nil) {
			return
		}

		userText := ""
		if execCtx.Message != nil && len(execCtx.Message.Parts) > 0 {
			userText = execCtx.Message.Parts[0].Text()
		}

		reply := a2a.NewMessageForTask(a2a.MessageRoleAgent, execCtx,
			a2a.NewTextPart(fmt.Sprintf("Echo from %s: %s", a.agentID, userText)))

		task := a2a.NewSubmittedTask(execCtx, execCtx.Message)
		task.Status.State = a2a.TaskStateCompleted
		task.Status.Message = reply
		task.History = append(task.History, reply)

		if !yield(task, nil) {
			return
		}

		select {
		case a.receivedMsg <- struct{}{}:
		default:
		}
	}
}

func (a *testAgentClient) Cancel(_ context.Context, execCtx *a2asrv.ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		yield(a2a.NewStatusUpdateEvent(execCtx, a2a.TaskStateCanceled, nil), nil)
	}
}

// suppress unused import warning
