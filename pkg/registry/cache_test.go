package registry

import (
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
)

func TestLocalRegistry_GetSetDelete(t *testing.T) {
	lr := NewLocalRegistry()

	// Get non-existent
	_, ok := lr.Get("nonexistent")
	if ok {
		t.Error("Get() should return false for non-existent agent")
	}

	// Set
	entry := &CachedEntry{
		Card:      &a2a.AgentCard{Name: "test-agent"},
		Revision:  1,
		Instances: []InstanceInfo{{InstanceID: "i-abc", StartedAt: time.Now()}},
	}
	lr.Set("test-agent", entry)

	// Get
	got, ok := lr.Get("test-agent")
	if !ok {
		t.Fatal("Get() should return true for existing agent")
	}
	if got.Card.Name != "test-agent" {
		t.Errorf("Card.Name = %q, want %q", got.Card.Name, "test-agent")
	}
	if got.Revision != 1 {
		t.Errorf("Revision = %d, want %d", got.Revision, 1)
	}
	if len(got.Instances) != 1 {
		t.Errorf("Instances count = %d, want %d", len(got.Instances), 1)
	}

	// Delete
	lr.Delete("test-agent")
	_, ok = lr.Get("test-agent")
	if ok {
		t.Error("Get() should return false after Delete()")
	}
}

func TestLocalRegistry_List(t *testing.T) {
	lr := NewLocalRegistry()
	if len(lr.List()) != 0 {
		t.Error("List() should be empty initially")
	}

	lr.Set("agent-1", &CachedEntry{Card: &a2a.AgentCard{Name: "agent-1"}})
	lr.Set("agent-2", &CachedEntry{Card: &a2a.AgentCard{Name: "agent-2"}})

	entries := lr.List()
	if len(entries) != 2 {
		t.Errorf("List() count = %d, want %d", len(entries), 2)
	}
}

func TestLocalRegistry_RefreshFromUpdates(t *testing.T) {
	lr := NewLocalRegistry()

	// Initial fetch (empty cache → populate)
	agents := []*AgentEntry{
		{
			AgentID:  "agent-1",
			Revision: 1,
			Card:     &a2a.AgentCard{Name: "agent-1-v1"},
			Instances: []InstanceInfo{
				{InstanceID: "i-001"},
			},
		},
	}
	lr.RefreshFromUpdates(agents)

	entry, ok := lr.Get("agent-1")
	if !ok {
		t.Fatal("agent-1 should exist after refresh")
	}
	if entry.Revision != 1 {
		t.Errorf("Revision = %d, want %d", entry.Revision, 1)
	}

	// Update with new revision
	agents[0].Revision = 2
	agents[0].Card = &a2a.AgentCard{Name: "agent-1-v2"}
	lr.RefreshFromUpdates(agents)

	entry, _ = lr.Get("agent-1")
	if entry.Revision != 2 {
		t.Errorf("Revision after update = %d, want %d", entry.Revision, 2)
	}
	if entry.Card.Name != "agent-1-v2" {
		t.Errorf("Card.Name after update = %q, want %q", entry.Card.Name, "agent-1-v2")
	}

	// Remove agent (simulate offline)
	lr.RefreshFromUpdates([]*AgentEntry{})
	_, ok = lr.Get("agent-1")
	if ok {
		t.Error("agent-1 should be removed after empty refresh")
	}
}

func TestLocalRegistry_PickRandomInstance(t *testing.T) {
	lr := NewLocalRegistry()

	// No instances
	_, ok := lr.PickRandomInstance("nonexistent")
	if ok {
		t.Error("PickRandomInstance should return false for non-existent agent")
	}

	// With instance
	lr.Set("agent-1", &CachedEntry{
		Instances: []InstanceInfo{
			{InstanceID: "i-001"},
		},
	})
	inst, ok := lr.PickRandomInstance("agent-1")
	if !ok {
		t.Fatal("PickRandomInstance should return true")
	}
	if inst.InstanceID != "i-001" {
		t.Errorf("InstanceID = %q, want %q", inst.InstanceID, "i-001")
	}
}

func TestLocalRegistry_AgentCard(t *testing.T) {
	lr := NewLocalRegistry()

	_, ok := lr.AgentCard("nonexistent")
	if ok {
		t.Error("AgentCard should return false for non-existent agent")
	}

	lr.Set("agent-1", &CachedEntry{
		Card: &a2a.AgentCard{Name: "test-agent"},
	})

	card, ok := lr.AgentCard("agent-1")
	if !ok {
		t.Fatal("AgentCard should return true")
	}
	if card.Name != "test-agent" {
		t.Errorf("Card.Name = %q, want %q", card.Name, "test-agent")
	}
}
