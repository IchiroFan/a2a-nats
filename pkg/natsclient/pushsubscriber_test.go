package natsclient

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/IchiroFan/a2a-nats/pkg/a2anats"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/nats-io/nats.go"
)

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// testConn attempts to connect to NATS, skipping if unavailable.
func testConn(t *testing.T) *nats.Conn {
	t.Helper()
	url := os.Getenv("NATS_TEST_URL")
	if url == "" {
		url = nats.DefaultURL
	}
	nc, err := nats.Connect(url,
		nats.Name("pushsubscriber-test"),
		nats.Timeout(2*time.Second),
	)
	if err != nil {
		t.Skipf("NATS server not available at %s: %v", url, err)
	}
	t.Cleanup(nc.Close)
	return nc
}

// publishEvent publishes an a2a.Event as JSON to the given subject.
func publishEvent(t *testing.T, nc *nats.Conn, subject string, event a2a.Event) {
	t.Helper()
	data, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	if err := nc.Publish(subject, data); err != nil {
		t.Fatalf("publish event: %v", err)
	}
	nc.Flush()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestNewPushSubscriber_RequiresAgentID(t *testing.T) {
	_, err := NewPushSubscriber()
	if err == nil {
		t.Fatal("expected error for missing agent ID, got nil")
	}
}

func TestNewPushSubscriber_RequiresConnection(t *testing.T) {
	_, err := NewPushSubscriber(
		WithPushAgentID("test-agent"),
	)
	if err == nil {
		t.Fatal("expected error for missing connection, got nil")
	}
	if err.Error() != "natsclient: no NATS connection or URL configured; use WithNATSConn or WithPushNATSURL" {
		t.Fatalf("unexpected error message: %v", err)
	}
}

func TestNewPushSubscriber_WithConn(t *testing.T) {
	nc := testConn(t)

	sub, err := NewPushSubscriberWithConn(nc, nil,
		WithPushAgentID("test-agent"),
	)
	if err != nil {
		t.Fatalf("NewPushSubscriberWithConn: %v", err)
	}
	defer sub.Close()

	if sub.nc != nc {
		t.Fatal("expected nc to be set")
	}
	if sub.ownsConn {
		t.Fatal("expected ownsConn=false for external connection")
	}

	// Verify subject is correctly built from agent ID.
	expected := a2anats.NewSubjectBuilder("notify", "test-agent").NotificationSubject()
	if sub.Subject() != expected {
		t.Fatalf("expected subject %q, got %q", expected, sub.Subject())
	}
}

func TestSubscribe_Unsubscribe(t *testing.T) {
	nc := testConn(t)

	agentID := "sub-unsub-test"
	sub, err := NewPushSubscriberWithConn(nc, nil,
		WithPushAgentID(agentID),
	)
	if err != nil {
		t.Fatalf("NewPushSubscriberWithConn: %v", err)
	}
	defer sub.Close()

	if err := sub.Subscribe(); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if sub.sub == nil {
		t.Fatal("expected sub to be non-nil after Subscribe")
	}

	// Second Subscribe should be a no-op.
	if err := sub.Subscribe(); err != nil {
		t.Fatalf("second Subscribe: %v", err)
	}

	// Close should unsubscribe the NATS subscription.
	if err := sub.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if sub.sub != nil {
		t.Fatal("expected sub to be nil after Close")
	}

	// Second Close should be a no-op.
	if err := sub.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}
func TestDrainNotifications_ReceivesTask(t *testing.T) {
	nc := testConn(t)
	agentID := "drain-task-test"
	subject := a2anats.NewSubjectBuilder("notify", agentID).NotificationSubject()

	sub, err := NewPushSubscriberWithConn(nc, nil,
		WithPushAgentID(agentID),
	)
	if err != nil {
		t.Fatalf("NewPushSubscriberWithConn: %v", err)
	}
	defer sub.Close()

	// Subscribe first so NATS delivers messages to us.
	if err := sub.Subscribe(); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Publish a Task event after subscribing.
	task := &a2a.Task{
		ID: "test-task-1",
		Status: a2a.TaskStatus{
			State: a2a.TaskStateCompleted,
		},
	}
	publishEvent(t, nc, subject, task)

	// Drain should pick it up.
	received := make(chan a2a.Event, 1)
	err = sub.DrainNotifications(func(event a2a.Event) error {
		received <- event
		return nil
	})
	if err != nil {
		t.Fatalf("DrainNotifications: %v", err)
	}

	select {
	case e := <-received:
		got, ok := e.(*a2a.Task)
		if !ok {
			t.Fatalf("expected *a2a.Task, got %T", e)
		}
		if got.ID != "test-task-1" {
			t.Fatalf("expected task ID test-task-1, got %s", got.ID)
		}
		if got.Status.State != a2a.TaskStateCompleted {
			t.Fatalf("expected state completed, got %s", got.Status.State)
		}
	default:
		t.Fatal("expected to receive an event")
	}
}

func TestDrainNotifications_ReceivesStatusUpdate(t *testing.T) {
	nc := testConn(t)
	agentID := "drain-status-test"
	subject := a2anats.NewSubjectBuilder("notify", agentID).NotificationSubject()

	sub, err := NewPushSubscriberWithConn(nc, nil,
		WithPushAgentID(agentID),
	)
	if err != nil {
		t.Fatalf("NewPushSubscriberWithConn: %v", err)
	}
	defer sub.Close()

	// Subscribe first.
	if err := sub.Subscribe(); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Publish a status update event.
	ev := &a2a.TaskStatusUpdateEvent{
		TaskID: "test-task-status-1",
		Status: a2a.TaskStatus{
			State: a2a.TaskStateWorking,
		},
	}
	publishEvent(t, nc, subject, ev)

	received := make(chan a2a.Event, 1)
	_ = sub.DrainNotifications(func(e a2a.Event) error {
		received <- e
		return nil
	})

	select {
	case e := <-received:
		got, ok := e.(*a2a.TaskStatusUpdateEvent)
		if !ok {
			t.Fatalf("expected *a2a.TaskStatusUpdateEvent, got %T", e)
		}
		if got.TaskID != "test-task-status-1" {
			t.Fatalf("expected TaskID test-task-status-1, got %s", got.TaskID)
		}
	default:
		t.Fatal("expected to receive an event")
	}
}

func TestDrainNotifications_ErrorHandlerCalled(t *testing.T) {
	nc := testConn(t)
	agentID := "drain-error-test"
	subject := a2anats.NewSubjectBuilder("notify", agentID).NotificationSubject()

	errCh := make(chan error, 2)
	sub, err := NewPushSubscriberWithConn(nc, func(err error) {
		errCh <- err
	},
		WithPushAgentID(agentID),
	)
	if err != nil {
		t.Fatalf("NewPushSubscriberWithConn: %v", err)
	}
	defer sub.Close()

	// Subscribe first.
	if err := sub.Subscribe(); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Publish invalid JSON.
	if err := nc.Publish(subject, []byte("{invalid")); err != nil {
		t.Fatalf("publish invalid: %v", err)
	}
	nc.Flush()

	// Publish a valid event after the invalid one.
	task := &a2a.Task{
		ID: "test-task-after-error",
		Status: a2a.TaskStatus{
			State: a2a.TaskStateCompleted,
		},
	}
	publishEvent(t, nc, subject, task)

	received := make(chan a2a.Event, 1)
	_ = sub.DrainNotifications(func(e a2a.Event) error {
		received <- e
		return nil
	})

	// Should have received the error for the invalid JSON.
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected non-nil error")
		}
	default:
		t.Fatal("expected error handler to be called")
	}

	// Should have received the valid event despite the error.
	select {
	case e := <-received:
		got, ok := e.(*a2a.Task)
		if !ok {
			t.Fatalf("expected *a2a.Task, got %T", e)
		}
		if got.ID != "test-task-after-error" {
			t.Fatalf("unexpected task ID: %s", got.ID)
		}
	default:
		t.Fatal("expected to receive valid event after error")
	}
}

func TestDrainNotifications_HandlerError(t *testing.T) {
	nc := testConn(t)
	agentID := "drain-handler-error-test"
	subject := a2anats.NewSubjectBuilder("notify", agentID).NotificationSubject()

	errCh := make(chan error, 1)
	sub, err := NewPushSubscriberWithConn(nc, func(err error) {
		errCh <- err
	},
		WithPushAgentID(agentID),
	)
	if err != nil {
		t.Fatalf("NewPushSubscriberWithConn: %v", err)
	}
	defer sub.Close()

	// Subscribe first.
	if err := sub.Subscribe(); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	task := &a2a.Task{
		ID: "test-task-handler-err",
		Status: a2a.TaskStatus{
			State: a2a.TaskStateCompleted,
		},
	}
	publishEvent(t, nc, subject, task)

	// Handler returns an error.
	_ = sub.DrainNotifications(func(e a2a.Event) error {
		return fmt.Errorf("handler error")
	})

	select {
	case err := <-errCh:
		if err == nil || err.Error() != "natsclient: push event handler: handler error" {
			t.Fatalf("unexpected error: %v", err)
		}
	default:
		t.Fatal("expected error handler to be called for handler error")
	}
}

func TestSubject(t *testing.T) {
	nc := testConn(t)

	sub, err := NewPushSubscriberWithConn(nc, nil,
		WithPushAgentID("subject-test"),
	)
	if err != nil {
		t.Fatalf("NewPushSubscriberWithConn: %v", err)
	}
	defer sub.Close()

	expected := a2anats.NewSubjectBuilder("notify", "subject-test").NotificationSubject()
	if got := sub.Subject(); got != expected {
		t.Fatalf("expected subject %q, got %q", expected, got)
	}
}

func TestMultipleDrains(t *testing.T) {
	nc := testConn(t)
	agentID := "multi-drain-test"
	subject := a2anats.NewSubjectBuilder("notify", agentID).NotificationSubject()

	sub, err := NewPushSubscriberWithConn(nc, nil,
		WithPushAgentID(agentID),
	)
	if err != nil {
		t.Fatalf("NewPushSubscriberWithConn: %v", err)
	}
	defer sub.Close()

	// First drain: subscribe then publish.
	if err := sub.Subscribe(); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	task1 := &a2a.Task{ID: "task-1", Status: a2a.TaskStatus{State: a2a.TaskStateCompleted}}
	publishEvent(t, nc, subject, task1)

	count := 0
	_ = sub.DrainNotifications(func(e a2a.Event) error {
		count++
		return nil
	})
	if count != 1 {
		t.Fatalf("expected 1 event in first drain, got %d", count)
	}

	// Second drain: publish another event and drain again.
	task2 := &a2a.Task{ID: "task-2", Status: a2a.TaskStatus{State: a2a.TaskStateCompleted}}
	publishEvent(t, nc, subject, task2)

	count = 0
	_ = sub.DrainNotifications(func(e a2a.Event) error {
		count++
		return nil
	})
	if count != 1 {
		t.Fatalf("expected 1 event in second drain, got %d", count)
	}
}
