package registry

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
)

// LocalRegistry maintains a local cache of discovered Agent entries.
// Used by the Client to avoid fetching on every request.
type LocalRegistry struct {
	mu     sync.RWMutex
	agents map[string]*CachedEntry // agentId -> entry (with instance list)
}

// NewLocalRegistry creates a new LocalRegistry.
func NewLocalRegistry() *LocalRegistry {
	return &LocalRegistry{
		agents: make(map[string]*CachedEntry),
	}
}

// Get returns the cached entry for the given agentID.
func (lr *LocalRegistry) Get(agentID string) (*CachedEntry, bool) {
	lr.mu.RLock()
	defer lr.mu.RUnlock()
	e, ok := lr.agents[agentID]
	if !ok {
		return nil, false
	}
	return e, true
}

// Set updates the cached entry for the given agentID.
func (lr *LocalRegistry) Set(agentID string, entry *CachedEntry) {
	lr.mu.Lock()
	defer lr.mu.Unlock()
	lr.agents[agentID] = entry
}

// Delete removes the cached entry for the given agentID.
func (lr *LocalRegistry) Delete(agentID string) {
	lr.mu.Lock()
	defer lr.mu.Unlock()
	delete(lr.agents, agentID)
}

// List returns all cached entries.
func (lr *LocalRegistry) List() []*CachedEntry {
	lr.mu.RLock()
	defer lr.mu.RUnlock()
	result := make([]*CachedEntry, 0, len(lr.agents))
	for _, e := range lr.agents {
		result = append(result, e)
	}
	return result
}

// RefreshFromUpdates compares a list of AgentEntry from the repository
// against the local cache and applies incremental updates.
//
// Cache update strategy:
//  1. Startup: Consumer Fetch full, initialize local cache.
//  2. Periodic: Fetch full, compare with local cache, incremental update.
//  3. Missing heartbeat -> instance offline, removed from cache.
//  4. New heartbeat -> new instance online, added to cache.
//  5. Revision change -> mark card as needing refresh (full pull via general entry).
//  6. All instances offline -> entire Agent offline.
func (lr *LocalRegistry) RefreshFromUpdates(agents []*AgentEntry) {
	lr.mu.Lock()
	defer lr.mu.Unlock()

	// Build a set of current agentIDs from the fetch
	current := make(map[string]*AgentEntry, len(agents))
	for _, a := range agents {
		current[a.AgentID] = a
	}

	// Update existing and add new
	for agentID, entry := range current {
		existing, exists := lr.agents[agentID]
		if !exists {
			// New agent
			lr.agents[agentID] = &CachedEntry{
				Card:      entry.Card,
				Revision:  entry.Revision,
				Instances: entry.Instances,
				UpdatedAt: time.Now(),
			}
			continue
		}
		// Existing agent — check revision
		if entry.Revision != existing.Revision {
			existing.Revision = entry.Revision
			existing.Card = entry.Card
		}
		existing.Instances = entry.Instances
		existing.UpdatedAt = time.Now()
	}

	// Remove agents that are no longer present in the fetch
	for agentID := range lr.agents {
		if _, ok := current[agentID]; !ok {
			delete(lr.agents, agentID)
		}
	}
}

// PickRandomInstance picks a random instance for the given agent.
// For single-instance (Phase 1), returns the only instance.
func (lr *LocalRegistry) PickRandomInstance(agentID string) (*InstanceInfo, bool) {
	lr.mu.RLock()
	defer lr.mu.RUnlock()
	entry, ok := lr.agents[agentID]
	if !ok || len(entry.Instances) == 0 {
		return nil, false
	}
	return &entry.Instances[0], true
}

// AgentCard fetches the card for the given agent from cache.
func (lr *LocalRegistry) AgentCard(agentID string) (*a2a.AgentCard, bool) {
	lr.mu.RLock()
	defer lr.mu.RUnlock()
	entry, ok := lr.agents[agentID]
	if !ok {
		return nil, false
	}
	return entry.Card, true
}

// StartPeriodicRefresh starts a background goroutine that periodically fetches
// heartbeats from the repository and updates the local cache.
//
// It performs an initial fetch immediately, then refreshes at the given interval.
// The goroutine stops when ctx is cancelled.
//
// Cache update strategy:
//  1. Startup: Consumer Fetch full, initialize local cache.
//  2. Periodic: Fetch full, compare with local cache, incremental update.
//  3. Missing heartbeat -> instance offline, removed from cache.
//  4. New heartbeat -> new instance online, added to cache.
//  5. Revision change -> mark card as needing refresh.
//  6. All instances offline -> entire Agent offline.
func (lr *LocalRegistry) StartPeriodicRefresh(ctx context.Context, repo *Repository, interval time.Duration) {
	go func() {
		// Initial fetch
		lr.refreshFromRepo(ctx, repo)

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				lr.refreshFromRepo(ctx, repo)
			}
		}
	}()
}

// refreshFromRepo fetches all agents from the repository and updates the cache.
func (lr *LocalRegistry) refreshFromRepo(ctx context.Context, repo *Repository) {
	agents, err := repo.List(ctx)
	if err != nil {
		slog.Warn("periodic cache refresh failed", "error", err)
		return
	}
	lr.RefreshFromUpdates(agents)
	slog.Debug("local cache refreshed", "agentCount", len(agents))
}
