# a2a-nats — A2A Protocol over NATS Transport

[![Go Reference](https://pkg.go.dev/badge/github.com/IchiroFan/a2a-nats.svg)](https://pkg.go.dev/github.com/IchiroFan/a2a-nats)
[![Go Version](https://img.shields.io/badge/Go-1.26+-00ADD8?logo=go)](https://go.dev)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

> **A2A (Agent-to-Agent) protocol transport layer built on NATS messaging.**
> Enables asynchronous agent communication, dynamic discovery, and reliable
> collaboration entirely through NATS infrastructure — no HTTP or gRPC needed.

---

## Overview

**a2a-nats** implements the **NATS Transport Binding** for the
[A2A protocol](https://a2a-protocol.org). It replaces the standard HTTP-based
transport with NATS messaging primitives:

| A2A Requirement       | NATS Primitive                        |
|-----------------------|---------------------------------------|
| Asynchronous messaging| Pub/Sub + Request/Reply               |
| Agent discovery       | JetStream Stream + Consumer Fetch     |
| Long-running tasks    | Inbox-based streaming via msg.Reply   |
| Push notifications    | NATS Pub/Sub on `a2a.notify.<id>`     |
| Horizontal scale      | Queue Groups for load-balanced routing|
| Health monitoring     | Stream MaxAge for automatic expiry    |

## Architecture

```mermaid
flowchart TB
    subgraph APP["📱 A2A Application Layer"]
        direction LR
        A1["Task · Message · Part · Artifact · AgentCard · AgentSkill"]
    end

    subgraph OPS["⚙️ A2A Operation Layer"]
        direction LR
        O1["SendMessage · GetTask · SubscribeToTask · CancelTask"]
    end

    subgraph TRANS["🔌 NATS Transport Layer"]
        direction LR
        T1["Client (pkg/natsclient)<br/>a2aclient.Transport implementation"]
        T2["Server (pkg/natsserver)<br/>a2asrv.RequestHandler sidecar"]
        T3["Repository (pkg/registry)<br/>Heart-beat · Discovery · Monitoring"]
    end

    subgraph NATS["📨 NATS Messaging Layer"]
        direction LR
        N1["Pub/Sub"]
        N2["Request/Reply"]
        N3["JetStream Stream"]
    end

    APP --> OPS --> TRANS --> NATS
```

The transport sits between the A2A SDK (`a2a-go`) and the NATS server,
translating A2A operations into NATS Request/Reply messages.

**Key components:**

- **Client side** (`pkg/natsclient`) — implements `a2aclient.Transport`,
  sends A2A operations as NATS requests, receives streaming events via
  NATS inboxes.
- **Server side** (`pkg/natsserver`) — sidecar-style server that
  subscribes to NATS subjects, decodes requests, dispatches to an
  `a2asrv.RequestHandler`, and sends replies back.
- **Agent Repository** (`pkg/registry`) — heart-beat based registration
  and discovery via JetStream Stream (auto-expiry via MaxAge).
- **Push Notification** — NATS Pub/Sub on `a2a.notify.<agentId>` for
  lightweight task state notifications.

## Project Status

This project is in **active development** (phase 2 of the roadmap). All
MVP features are implemented:

- ✅ Protocol envelope (transport-level metadata)
- ✅ JSON codec
- ✅ Protobuf codec (`ProtobufCodec` in `pkg/codec`)
- ✅ NATS subject builder & parser (general, instance, heartbeat, task, notification subjects)
- ✅ Transport client — all A2A operations (sync + streaming)
- ✅ Server — message dispatch with Queue Group + instance direct subjects
- ✅ Inbox-based streaming for `SendStreamingMessage` / `SubscribeToTask`
- ✅ Instance affinity via `X-Task-Instance` header
- ✅ `A2A_REGISTRY` JetStream Stream (MaxAge=90s, MaxMsgsPerSubject=1)
- ✅ Heart-beat registration & periodic refresh (every 25s)
- ✅ Client-side Consumer Fetch discovery
- ✅ Local registry cache with periodic refresh
- ✅ Push Notification (Pub/Sub on `a2a.notify.<agentId>`)
- ✅ `NatsPushSender` — server-side push notification sender
- ✅ `PushSubscriber` — client-side push notification subscriber with
     `DrainNotifications` aggregation
- ✅ `NewNATSConn` — convenient NATS connection creation
- ✅ `NewTransportFactory` / `WithNATSTransport` — a2aclient integration
- ✅ `natsrepo` — convenience wrapper with connection lifecycle management
- ✅ NATS connection options unified in `ClientOptions` / `ServerOptions`
- ✅ Multi-instance heart-beat isolation (each instance publishes independently)
- ✅ Revision-based Agent Card change detection

See [docs/nats-transport-design.md](docs/nats-transport-design.md) for
the full design document and roadmap.

## Package Structure

```
a2a-nats/
├── pkg/
│   ├── natsclient/         — NATS Transport client (a2aclient.Transport impl)
│   │   ├── transport.go    — Transport struct, all A2A operations
│   │   ├── options.go      — Client options (NATS URL, creds, timeouts…)
│   │   ├── natsconn.go     — NewNATSConn() convenience constructor
│   │   └── pushsubscriber.go — PushSubscriber for push notifications
│   │
│   ├── natsserver/         — NATS Transport server (sidecar)
│   │   ├── handler.go      — Server: message dispatch to a2asrv.RequestHandler
│   │   ├── options.go      — Server options
│   │   └── pushsender.go   — NatsPushSender for publishing notifications
│   │
│   ├── natsrepo/           — Repository convenience wrapper (connection lifecycle)
│   │   └── repository.go   — Embeds registry.Repository, manages NATS conn
│   │
│   ├── registry/           — Agent Repository (heart-beat registration & discovery)
│   │   ├── repository.go   — JetStream Stream-backed heart-beat system
│   │   ├── cache.go        — Local registry cache (CachedEntry, periodic refresh)
│   │   └── types.go        — Types: InstanceEntry, AgentEntry, AgentFilter, etc.
│   │
│   ├── envelope/           — Protocol envelope (transport-level metadata)
│   │   └── envelope.go     — EnvelopeMeta, ResponseMeta, EventMeta
│   │
│   ├── codec/              — Codec interface + JSON & Protobuf implementations
│   │   ├── codec.go        — Codec interface definition
│   │   ├── json.go         — JSON codec
│   │   ├── protobuf.go     — Protobuf codec
│   │   ├── json_test.go    — JSON codec tests
│   │   └── protobuf_test.go — Protobuf codec tests
│   │
│   └── a2anats/            — Internal constants & subject tools
│
├── cmd/
│   ├── agent/              — Agent server example
│   └── client/             — Client example
│
└── docs/
    ├── a2a-overview.md     — A2A protocol overview
    └── nats-transport-design.md — Full design document (this file)
```

## Quick Start

### Prerequisites

- Go 1.26 or later
- A running [NATS server](https://nats.io/download/) with JetStream enabled

### Starting a NATS Server (for development)

```bash
nats-server -js
```

### 1. Agent Server

Create an agent that registers itself and listens for A2A requests:

```go
package main

import (
    "context"
    "log"
    "time"

    "github.com/a2aproject/a2a-go/v2/a2asrv"
    "github.com/IchiroFan/a2a-nats/pkg/natsrepo"
    "github.com/IchiroFan/a2a-nats/pkg/natsserver"
)

func main() {
    // 1. Create repository (connects to NATS, ensures A2A_REGISTRY stream)
    repo, err := natsrepo.New(&natsrepo.Config{
        NATSURL:           "nats://localhost:4222",
        StreamName:        "A2A_REGISTRY",
        MaxAge:            90 * time.Second,
        HeartbeatInterval: 25 * time.Second,
    })
    if err != nil {
        log.Fatalf("natsrepo.New: %v", err)
    }
    defer repo.Close()

    // 2. Create A2A request handler (your agent logic)
    handler := a2asrv.NewHandler(myExecutor)

    // 3. Create NATS transport server (auto-connects to NATS)
    server, err := natsserver.NewServer(handler,
        natsserver.WithAgentID("customer-support"),
        natsserver.WithInstanceID("cs-01"),         // optional, auto-generated if omitted
        natsserver.WithVersion("v0.1.1"),
        natsserver.WithCapabilities("mail", "calendar"),
        natsserver.WithNATSURL("nats://localhost:4222"),
        natsserver.WithRegistry(repo.Repository),
    )
    if err != nil {
        log.Fatalf("natsserver.NewServer: %v", err)
    }
    defer server.Shutdown(context.Background())

    // 4. Serve (blocking)
    if err := server.Serve(context.Background()); err != nil {
        log.Fatalf("Serve: %v", err)
    }
}
```

### 2. A2A Client

Discover an agent and send a message:

```go
package main

import (
    "context"
    "log"

    "github.com/a2aproject/a2a-go/v2/a2a"
    "github.com/a2aproject/a2a-go/v2/a2aclient"
    "github.com/IchiroFan/a2a-nats/pkg/natsclient"
    "github.com/IchiroFan/a2a-nats/pkg/natsrepo"
)

func main() {
    ctx := context.Background()

    // 1. Create repository for agent discovery
    repo, err := natsrepo.New(&natsrepo.Config{
        NATSURL: "nats://localhost:4222",
    })
    if err != nil {
        log.Fatalf("natsrepo.New: %v", err)
    }
    defer repo.Close()

    // 2. Search for mail agents
    agents, err := repo.Search(ctx, natsrepo.AgentFilter{
        Capability: "mail",
    })
    if err != nil || len(agents) == 0 {
        log.Fatalf("no mail agents found: %v", err)
    }

    // 3. Create A2A client from Agent Card (uses NATS transport)
    card := agents[0].Card
    client, err := a2aclient.NewFromCard(ctx, card,
        a2aclient.WithNATSTransport(nil,
            natsclient.WithRegistry(repo.Repository),
        ),
    )
    if err != nil {
        log.Fatalf("NewFromCard: %v", err)
    }

    // 4. Send a message
    result, err := client.SendMessage(ctx, &a2a.SendMessageRequest{
        Message: a2a.Message{
            Role:  a2a.RoleUser,
            Parts: []a2a.Part{{Text: "Hello Agent!"}},
        },
    })
    if err != nil {
        log.Fatalf("SendMessage: %v", err)
    }
    log.Printf("Task created: %s", result.Task.ID)
}
```

### 3. Streaming (SendStreamingMessage)

```go
transport := natsclient.NewTransport(repo.Conn(),
    natsclient.WithRegistry(repo.Repository),
)
defer transport.Destroy()

for event, err := range transport.SendStreamingMessage(ctx, req) {
    if err != nil {
        log.Fatalf("stream error: %v", err)
    }
    switch e := event.(type) {
    case *a2a.TaskStatusUpdateEvent:
        log.Printf("Status: %s", e.Status.State)
    case *a2a.Message:
        log.Printf("Reply: %s", e.Parts[0].Text())
    case *a2a.Task:
        log.Printf("Done: %s", e.Status.State)
    }
}
```

### 4. Push Notifications (Subscriber)

```go
sub, err := natsclient.NewPushSubscriber(
    natsclient.WithPushAgentID("my-client"),
    natsclient.WithPushNATSURL("nats://localhost:4222"),
)
if err != nil {
    log.Fatalf("NewPushSubscriber: %v", err)
}
defer sub.Close()

// Subscribe with a handler
sub.Subscribe(func(msg *nats.Msg) {
    log.Printf("Notification received on %s", msg.Subject)
})

// Or drain notifications aggregated by task
events, err := sub.DrainNotifications(ctx, 5*time.Second)
```

## NATS Topic Design

Subjects follow a hierarchical scheme: `a2a.<capability>.<agentId>[...]`

| Subject Pattern | Mode | Purpose |
|----------------|------|---------|
| `a2a.<cap>.<agentId>` | Request/Reply + Queue Group | General entry point (load-balanced) |
| `a2a.<cap>.<agentId>.instances.<instanceId>` | Request/Reply | Instance direct addressing |
| `a2a.<cap>.<agentId>.tasks.<taskId>` | Pub/Sub (reserved) | Task event subject |
| `a2a.<cap>.<agentId>.hb.<instanceId>` | Pub/Sub (Stream) | Instance heart-beat |
| `a2a.notify.<agentId>` | Pub/Sub | Push notification topic |

**Wildcard patterns:**

| Pattern | Scope |
|---------|-------|
| `a2a.mail.*` | All agents with `mail` capability |
| `a2a.mail.customer-support.instances.*` | All instances of one agent |
| `a2a.*.*.hb.>` | All heart-beats across all agents & capabilities |
| `a2a.>` | All agent-related subjects |

The `SubjectBuilder` in `pkg/a2anats` provides type-safe construction:

```go
sb := a2anats.NewSubjectBuilder("mail", "customer-support")
sb.GeneralSubject()                    // a2a.mail.customer-support
sb.WithInstanceID("i-abc").InstanceSubject()  // a2a.mail.customer-support.instances.i-abc
sb.HeartbeatSubject()                  // a2a.mail.customer-support.hb.i-abc
a2anats.NotificationSubject("my-id")   // a2a.notify.my-id
```

## Agent Discovery (Repository)

The Agent Repository uses a **JetStream Stream** (`A2A_REGISTRY`) to store
heart-beat messages. Each agent instance publishes one message per capability
every 25 seconds. The stream is configured with `MaxAge=90s` and
`MaxMsgsPerSubject=1`, so:

- A heart-beat that stops being refreshed automatically expires after 90s
- Clients detect offline instances by comparing Consumer Fetch results
  against their local cache
- Multiple clients each use independent Ephemeral Consumers — no interference

```go
// Server side: heart-beat is published automatically by natsserver.Server
// Client side: discover online instances
instances, _ := repo.ListInstances(ctx, "customer-support")
for _, inst := range instances {
    fmt.Printf("Instance %s (started %s)\n", inst.InstanceID, inst.StartedAt)
}

// Heart-beat subscription for real-time monitoring
sub, _ := repo.Heartbeats(ctx, "mail")
msgs, _ := sub.Fetch(100, nats.MaxWait(30*time.Second))
for _, msg := range msgs {
    // parse heart-beat, detect changes
    msg.Ack()
}
```

## Envelope (Transport-Level Metadata)

A2A operation semantics are carried in the message body. The NATS Transport
layer adds headers for routing and correlation only:

**Request headers:**
- `Nats-Msg-Id` — unique message ID (UUID)
- `Nats-Content-Type` — body encoding (default `application/a2a+json`)
- `Nats-Task-Id` — associated Task ID (optional)
- `Nats-Correlation-Id` — correlation ID for tracing
- `Nats-Operation` — A2A operation identifier (e.g. `tasks/send`)

**Response headers:**
- `Nats-Msg-Id`, `Nats-Correlation-Id`
- `Nats-Error` — transport-level error (not A2A error)

**Streaming event headers:**
- `Nats-Msg-Id`, `Nats-Correlation-Id`
- `Nats-Stream-Done: true` — stream termination marker
- `X-Task-Instance` — source instance ID for affinity binding

## Configuration

### Client Options

| Option | Default | Description |
|--------|---------|-------------|
| `WithNATSURL("nats://...")` | — | NATS server URL |
| `WithNATSCreds(path)` | — | NATS credentials file |
| `WithNATSUserInfo(user, pass)` | — | Username/password auth |
| `WithNATSConnection(conn)` | — | Use existing NATS connection |
| `WithNATSName(name)` | — | NATS connection name |
| `WithRequestTimeout(d)` | 30s | Timeout for sync requests |
| `WithStreamTimeout(d)` | 5min | Timeout for stream operations |
| `WithCodec(c)` | JSON | Codec for envelope marshaling |
| `WithRegistry(repo)` | — | Repository for agent discovery |
| `WithLocalRegistry(lr)` | — | Local registry cache |

### Server Options

| Option | Default | Description |
|--------|---------|-------------|
| `WithAgentID(id)` | **required** | Agent identifier |
| `WithInstanceID(id)` | auto | Instance identifier |
| `WithVersion(ver)` | — | Agent version |
| `WithCapabilities(caps...)` | — | Agent capabilities |
| `WithHeartbeatInterval(d)` | 25s | Heart-beat publish interval |
| `WithNATSURL(url)` | — | NATS server URL |
| `WithNATSConn(conn)` | — | Use existing NATS connection |
| `WithRegistry(repo)` | — | Repository for registration |
| `WithCodec(c)` | JSON | Codec for marshaling |

## Security

| Layer | Mechanism |
|-------|-----------|
| Transport | NATS TLS (TLS 1.3+) |
| Authentication | NATS JWT / Auth Callback |
| Authorization | Subject-level permissions |

Each agent instance should be constrained to:
- `pub: a2a.*.*.hb.<instanceId>` — publish own heart-beats
- `pub: _INBOX.>` — reply to inboxes
- `sub: a2a.<cap>.<agentId>` — Queue Group subscription
- `sub: a2a.<cap>.<agentId>.instances.<instanceId>` — own direct subject

Clients should be constrained to:
- `pub: a2a.<cap>.<agentId>` — send requests
- `sub: _INBOX.>` — receive streaming events
- `sub: a2a.*.*.hb.>` — discover agents
- `sub: a2a.notify.<agentId>` — receive push notifications

## Dependencies

- [github.com/a2aproject/a2a-go/v2](https://github.com/a2aproject/a2a-go) — A2A Go SDK
- [github.com/nats-io/nats.go](https://github.com/nats-io/nats.go) — NATS Go client
- [github.com/google/uuid](https://github.com/google/uuid) — UUID generation

## Design Document

For the complete design including topic hierarchy details, envelope format,
operation-to-NATS mapping, streaming protocols, agent lifecycle management,
and roadmap, see:

➡️ **[docs/nats-transport-design.md](docs/nats-transport-design.md)**

## License

Copyright © 2026 IchiroFan <fanh@pcl.ac.cn>

Licensed under the Apache License, Version 2.0.
