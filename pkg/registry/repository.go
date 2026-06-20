package registry

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/IchiroFan/a2a-nats/pkg/a2anats"
	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/nats-io/nats.go"
)

// Repository is the core Agent registry, using JetStream Stream for heartbeat storage.
type Repository struct {
	conn   *nats.Conn
	js     nats.JetStreamContext
	stream string
	codec  Codec
	opts   *RepositoryOptions

	mu        sync.RWMutex
	cache     map[string]*CachedEntry
	lastEntry *InstanceEntry // last registered entry for Refresh
}

var (
	ErrStreamNotFound = errors.New("A2A_REGISTRY stream not found")
	ErrAgentNotFound  = errors.New("agent not found")
)

// NewRepository creates a new Repository instance.
// It will attempt to ensure the A2A_REGISTRY Stream exists.
func NewRepository(conn *nats.Conn, opts ...RepositoryOption) (*Repository, error) {
	o := defaultRepositoryOptions()
	for _, opt := range opts {
		opt(o)
	}

	js, err := conn.JetStream()
	if err != nil {
		return nil, fmt.Errorf("jetstream context: %w", err)
	}

	r := &Repository{
		conn:   conn,
		js:     js,
		stream: o.StreamName,
		codec:  o.Codec,
		opts:   o,
		cache:  make(map[string]*CachedEntry),
	}

	// Ensure the Stream exists (best effort, may already exist)
	if err := r.ensureStream(); err != nil {
		return nil, fmt.Errorf("ensure stream: %w", err)
	}

	return r, nil
}

// ensureStream creates the A2A_REGISTRY Stream if it doesn't exist.
func (r *Repository) ensureStream() error {
	_, err := r.js.StreamInfo(r.stream)
	if err != nil {
		// JetStream not enabled or permissions issue on this server
		if isJetStreamUnavailable(err) {
			return fmt.Errorf("JetStream not available on NATS server: %w\n\n"+
				"HINT: The NATS server you connected to does not support JetStream.\n"+
				"      NGS (Synadia Cloud) Free Tier does NOT include JetStream.\n\n"+
				"Start a local NATS server with JetStream enabled:\n"+
				"  make nats-up\n"+
				"  docker compose up -d\n\n"+
				"Or ensure your NATS credentials have JetStream permissions:\n"+
				"  publish:   $JS.API.>\n"+
				"  subscribe: $JS.API.>\n"+
				"  subscribe: _INBOX.>", err)
		}

		// Stream doesn't exist, create it
		_, err = r.js.AddStream(&nats.StreamConfig{
			Name:              r.stream,
			MaxAge:            r.opts.MaxAge,
			MaxMsgsPerSubject: 1,
			Subjects:          []string{"a2a.*.*.hb.>"},
		})
		if err != nil {
			if isJetStreamUnavailable(err) {
				return fmt.Errorf("JetStream not available on NATS server: %w\n\n"+
					"HINT: See previous hint about running a local NATS server.", err)
			}
			return fmt.Errorf("add stream %s: %w", r.stream, err)
		}
	}
	return nil
}

// isJetStreamUnavailable checks if an error indicates JetStream is unavailable
// due to missing JetStream support or NATS permissions.
// The old nats.JetStreamContext API may report permission violations as timeouts
// (since the publish is denied before reaching the JetStream API handler).
// When using NGS Free Tier (no JetStream), the error is context.DeadlineExceeded
// because the JetStream context wraps API calls with a timed context.
func isJetStreamUnavailable(err error) bool {
	if err == nil {
		return false
	}
	// Explicit server denial
	if errors.Is(err, nats.ErrJetStreamNotEnabled) {
		return true
	}
	// Old nats.JetStreamContext API: API requests use an internal context.WithTimeout.
	// When the server denies the $JS.API.> publish, no reply arrives,
	// and the context deadline is exceeded — returning context.DeadlineExceeded.
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	// Old API also sometimes surfaces as plain nats.ErrTimeout
	if errors.Is(err, nats.ErrTimeout) {
		return true
	}
	// Async permission errors logged via ErrorHandler are surfaced as string errors
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "permissions violation") ||
		strings.Contains(msg, "permission denied")
}


// Register publishes heartbeat entries for each capability.
func (r *Repository) Register(ctx context.Context, entry *InstanceEntry) error {
	r.mu.Lock()
	r.lastEntry = entry
	r.mu.Unlock()
	return r.publishHeartbeats(ctx, entry)
}

// publishHeartbeats publishes heartbeat entries for each capability.
func (r *Repository) publishHeartbeats(ctx context.Context, entry *InstanceEntry) error {
	data, err := r.codec.Marshal(entry)
	if err != nil {
		return fmt.Errorf("marshal instance entry: %w", err)
	}
	for _, skill := range entry.Skills {
		subject := fmt.Sprintf("a2a.%s.%s.hb.%s", skill, entry.AgentID, entry.InstanceID)
		if _, err := r.js.Publish(subject, data); err != nil {
			return fmt.Errorf("publish heartbeat for %s: %w", subject, err)
		}
	}
	return nil
}


// Deregister publishes a final heartbeat entry to signal shutdown,
// then the stream's MaxAge will expire it automatically.
func (r *Repository) Deregister(ctx context.Context, agentID, instanceID string) error {
	// For single-instance deregister, we just let the heartbeat expire.
	// In multi-instance scenarios, we remove the specific instance data.
	return nil
}

// List returns all registered Agents by fetching current heartbeats.
func (r *Repository) List(ctx context.Context) ([]*AgentEntry, error) {
	entries, err := r.fetchHeartbeats(ctx)
	if err != nil {
		return nil, err
	}
	return r.aggregateByAgent(entries), nil
}

// ListInstances returns all online instances for a given Agent.
func (r *Repository) ListInstances(ctx context.Context, agentID string) ([]*InstanceInfo, error) {
	entries, err := r.List(ctx)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if entry.AgentID == agentID {
			ptrs := make([]*InstanceInfo, len(entry.Instances))
			for i := range entry.Instances {
				ptrs[i] = &entry.Instances[i]
			}
			return ptrs, nil
		}
	}
	return nil, ErrAgentNotFound
}

// Search finds Agents by filter criteria.
func (r *Repository) Search(ctx context.Context, filter AgentFilter) ([]*AgentEntry, error) {
	all, err := r.List(ctx)
	if err != nil {
		return nil, err
	}

	if filter.Capability == "" && filter.Version == "" && filter.AgentID == "" && len(filter.Tags) == 0 {
		return all, nil
	}

	var result []*AgentEntry
	for _, a := range all {
		if filter.Capability != "" {
			hasCap := false
			for _, c := range a.Capabilities {
				if c == filter.Capability {
					hasCap = true
					break
				}
			}
			if !hasCap {
				continue
			}
		}
		if filter.Version != "" && a.Version != filter.Version {
			continue
		}
		if filter.AgentID != "" && a.AgentID != filter.AgentID {
			continue
		}
		if len(filter.Tags) > 0 {
			if a.Card == nil {
				continue
			}
			// Check Agent tags (simplified: match any tag)
			tagMatch := false
			for _, reqTag := range filter.Tags {
				for _, skill := range a.Card.Skills {
					if skill.ID == reqTag {
						tagMatch = true
						break
					}
				}
				if tagMatch {
					break
				}
			}
			if !tagMatch {
				continue
			}
		}
		result = append(result, a)
	}
	return result, nil
}

// GetAgentCard fetches a specific Agent's card via Consumer Fetch.
func (r *Repository) GetAgentCard(ctx context.Context, agentID string) (*a2a.AgentCard, error) {
	entries, err := r.List(ctx)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.AgentID == agentID {
			return e.Card, nil
		}
	}
	return nil, ErrAgentNotFound
}

// Heartbeats creates a pull subscription for heartbeats under the given capability.
func (r *Repository) Heartbeats(ctx context.Context, capability string) (*nats.Subscription, error) {
	wildcard := a2anats.HeartbeatWildcard(capability)
	sub, err := r.js.PullSubscribe(wildcard, "", nats.BindStream(r.stream))
	if err != nil {
		return nil, fmt.Errorf("pull subscribe heartbeat: %w", err)
	}
	return sub, nil
}

// Refresh re-publishes heartbeat entries for all registered capabilities.
// Used by the Server's heartbeat loop to keep the instance alive.
func (r *Repository) Refresh(ctx context.Context) error {
	r.mu.RLock()
	entry := r.lastEntry
	r.mu.RUnlock()
	if entry == nil {
		return nil // no registered entry, nothing to refresh
	}
	return r.publishHeartbeats(ctx, entry)
}

// fetchHeartbeats performs a Consumer Fetch to get all current heartbeats.
func (r *Repository) fetchHeartbeats(ctx context.Context) ([]*InstanceEntry, error) {
	sub, err := r.js.PullSubscribe("a2a.*.*.hb.>", "",
		nats.BindStream(r.stream),
	)
	if err != nil {
		return nil, fmt.Errorf("pull subscribe: %w", err)
	}
	defer sub.Unsubscribe()

	msgs, err := sub.Fetch(100, nats.MaxWait(5*time.Second))
	if err != nil {
		// No messages is not an error — empty registry is valid
		if errors.Is(err, nats.ErrTimeout) {
			return nil, nil
		}
		return nil, fmt.Errorf("fetch heartbeats: %w", err)
	}

	var entries []*InstanceEntry
	for _, msg := range msgs {
		var entry InstanceEntry
		if err := r.codec.Unmarshal(msg.Data, &entry); err != nil {
			continue // skip unparseable entries
		}
		entry.HBSubject = msg.Subject // capture subject for capability extraction
		entries = append(entries, &entry)
		msg.Ack()
	}
	return entries, nil
}

// aggregateByAgent groups InstanceEntries by AgentID, merging capabilities and
// deduplicating instances (a multi-capability agent publishes one heartbeat per
// capability, but they all share the same instanceID).
func (r *Repository) aggregateByAgent(entries []*InstanceEntry) []*AgentEntry {
	agentMap := make(map[string]*AgentEntry)
	// Track seen instanceIDs per agent to deduplicate
	seenInstances := make(map[string]map[string]bool) // agentID -> instanceID -> true

	for _, e := range entries {
		existing, ok := agentMap[e.AgentID]
		if !ok {
			caps := make([]string, len(e.Skills))
			copy(caps, e.Skills)
			existing = &AgentEntry{
				AgentID:      e.AgentID,
				Card:         e.Card,
				Revision:     e.Revision,
				Capabilities: caps,
				Version:      e.Version,
				Status:       "online",
				Instances:    []InstanceInfo{},
			}
			agentMap[e.AgentID] = existing
			seenInstances[e.AgentID] = make(map[string]bool)
		} else {
			// Merge capabilities from different heartbeats of the same agent
			for _, skill := range e.Skills {
				found := false
				for _, cap := range existing.Capabilities {
					if cap == skill {
						found = true
						break
					}
				}
				if !found {
					existing.Capabilities = append(existing.Capabilities, skill)
				}
			}
			// Update revision if newer
			if e.Revision > existing.Revision {
				existing.Revision = e.Revision
				if e.Card != nil {
					existing.Card = e.Card
				}
			}
		}

		// Deduplicate instances by InstanceID
		if seenInstances[e.AgentID][e.InstanceID] {
			continue
		}
		seenInstances[e.AgentID][e.InstanceID] = true

		capability := parseCapFromSubject(e.HBSubject)
		existing.Instances = append(existing.Instances, InstanceInfo{
			InstanceID: e.InstanceID,
			Subject:    fmt.Sprintf("a2a.%s.%s.instances.%s", capability, e.AgentID, e.InstanceID),
			StartedAt:  e.StartedAt,
		})
	}

	result := make([]*AgentEntry, 0, len(agentMap))
	for _, a := range agentMap {
		result = append(result, a)
	}
	return result
}

// parseCapFromSubject extracts the capability from a heartbeat subject.
// Subject format: a2a.<cap>.<agentId>.hb.<instanceId>
func parseCapFromSubject(subject string) string {
	if subject == "" {
		return "unknown"
	}
	parts := strings.Split(subject, ".")
	if len(parts) >= 4 && parts[0] == "a2a" {
		return parts[1]
	}
	return "unknown"
}

// getCache returns the current local cache snapshot.
func (r *Repository) getCache() map[string]*CachedEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	c := make(map[string]*CachedEntry, len(r.cache))
	for k, v := range r.cache {
		c[k] = v
	}
	return c
}

// ParseAgentIDFromHBSubject extracts the agentId from a heartbeat subject.
func ParseAgentIDFromHBSubject(subject string) string {
	// a2a.<cap>.<agentId>.hb.<instanceId>
	parts := strings.Split(subject, ".")
	if len(parts) >= 4 && parts[0] == "a2a" {
		return parts[2]
	}
	return ""
}
