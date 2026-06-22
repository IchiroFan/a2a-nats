# A2A over NATS Transport 设计方案

> 项目：a2a-nats
> 日期：2026年6月
> 状态：设计阶段 v1.0

---

## 目录

1. [设计目标与约束](#1-设计目标与约束)
2. [总体架构](#2-总体架构)
3. [NATS 主题（Topic）设计](#3-nats-主题topic设计)
4. [协议信封（Envelope）](#4-协议信封envelope)
5. [A2A 操作到 NATS 模式的映射](#5-a2a-操作到-nats-模式的映射)
6. [Agent 生命周期管理（Agent Repository）](#6-agent-生命周期管理agent-repository)
7. [Push Notification（NATS Pub/Sub 通知）](#7-push-notificationnats-pubsub-通知)
8. [接口设计](#8-接口设计)
9. [安全模型](#9-安全模型)
10. [API 参考](#10-api-参考)
11. [实现路线图](#11-实现路线图)

---

## 1. 设计目标与约束

### 1.1 核心目标

在 NATS 消息系统之上构建 A2A 协议的传输层，实现 Agent 之间的异步通信、动态发现和可靠协作。

### 1.2 约束条件

|   | 约束 | 说明 |
|---|------|------|
| 1 | 每个 A2A Server 有唯一的 **Agent ID** | 用于寻址和标识，所有寻址操作基于此 ID |
| 2 | 主题采用分层架构 | 格式：`a2a.<capability>.<agentId>`，支持通配符广播 |
| 3 | 操作语义通过 NATS 机制实现 | Topic 中不出现操作名（如 `sendMessage`），操作类型在信封中标识 |
| 4 | 存在 Agent Repository 层 | 通过 NATS 注册、发现、搜索 Agent Card |
| 5 | 健康监测 | 能感知 Agent 异常，通知客户端清除失效的 Agent Card |

### 1.3 系统角色

```mermaid
graph TB
    subgraph "Client 进程"
        AC[A2A Client Application]
        NT[NATS Transport<br/>客户端库]
        RC[Local Cache<br/>Agent Card 缓存]
    end

    subgraph "NATS 基础设施"
        N[NATS Server<br/>JetStream Streams]
        REG[A2A_REGISTRY Stream<br/>MaxAge=90s, 心跳存储]
    end

    subgraph "Server 进程（Sidecar 模式）"
        NTS[NATS Transport Server<br/>消息代理/侧车]
        AS[A2A Server<br/>A2A RequestHandler]
        RS[Agent Repository<br/>嵌入式]
    end

    AC -->|A2A API 调用| NT
    NT -->|NATS Request/Reply| N
    N -->|请求投递| NTS
    NTS -->|转发 A2A 请求| AS
    AS -->|A2A 响应| NTS
    NTS -->|NATS Reply| N
    N -->|响应返回| NT
    NT -->|返回结果| AC

    RS -->|Publish 心跳| REG
    NT -->|Consumer Fetch| REG
    RC -->|缓存更新| NT

    AS -->|注册/刷新 Agent Card| RS
```

**数据流说明**：
1. **Client 端**：A2A Client Application 通过标准的 A2A SDK 调用 `a2aclient.Client` 方法，底层委托给 `NATS Transport` 客户端库。该库实现 `a2aclient.Transport` 接口，将 A2A 操作编码为 NATS Request/Reply 消息。
2. **Server 端**：`NATS Transport Server` 作为侧车（Sidecar）代理，订阅 NATS 主题并接收请求，解码后转发给 A2A Server（实现 `a2asrv.RequestHandler`），再将响应封装为 NATS Reply。
3. **Agent Repository**：嵌入在 Server 进程中，管理 Agent Card 的心跳发布和生命周期。Client 端的 Repository 组件（嵌入在 NATS Transport 库中）通过 Consumer Fetch 从 `A2A_REGISTRY` Stream 获取在线实例列表，维护本地缓存。
---

## 2. 总体架构

### 2.1 分层架构

```
┌──────────────────────────────────────────────────────────┐
│                  A2A 应用层                               │
│  Task, Message, Part, Artifact, AgentCard, AgentSkill    │
├──────────────────────────────────────────────────────────┤
│               A2A 操作层 (协议无关)                        │
│  SendMessage, GetTask, SubscribeToTask, ...              │
├──────────┬───────────────────────────────────────────────┤
│  NATS    │  Agent Repository                             │
│ Transport│  ┌──────────────────────────────────────┐     │
│  Layer   │  │ Registration │ Discovery │ Monitoring│     │
│          │  └──────────────────────────────────────┘     │
├──────────┴───────────────────────────────────────────────┤
│                   NATS 消息层                             │
│  Pub/Sub │ Request/Reply │ JetStream (Stream + KV)     │
└──────────────────────────────────────────────────────────┘
```

### 2.2 组件关系

```mermaid
classDiagram
    class NATSTransportClient {
        +SendMessage(req) iter.Seq2[Event, error]
        +GetTask(req) Task
        +ListTasks(req) ListTasksResponse
        +CancelTask(req) Task
        +SendStreamingMessage(req) iter.Seq2[Event, error]
        +SubscribeToTask(req) iter.Seq2[Event, error]
        +CreateTaskPushConfig(req) PushConfig
        +GetTaskPushConfig(req) PushConfig
        +ListTaskPushConfigs(req) ListTaskPushConfigResponse
        +DeleteTaskPushConfig(req) error
        +GetExtendedAgentCard(req) AgentCard
        +Destroy()
        -conn *nats.Conn
        -js nats.JetStreamContext
        -codec Codec
        -opts ClientOptions
        -defaultSubject string
        -capability string
        -agentID string
    }

    class NATSTransportServer {
        +Serve() error
        +Shutdown() error
        +Conn() *nats.Conn
        +InstanceID() string
        -handler RequestHandler
        -conn *nats.Conn
        -subscriptions []*nats.Subscription
        -repo *Repository
        -agentID string
        -instanceID string
        -capabilities []string
        -version string
        -opts ServerOptions
        -ownsConn bool
        -heartbeatCancel context.CancelFunc
    }

    class AgentRepository {
        +Register(ctx, entry) error
        +Deregister(ctx, agentID, instanceID) error
        +List(ctx) []AgentEntry
        +ListInstances(ctx, agentID) []InstanceInfo
        +Search(ctx, filter) []AgentEntry
        +Heartbeats(ctx, capability) Subscription
        +Refresh(ctx) error
        +GetAgentCard(ctx, agentID) AgentCard
        -js nats.JetStreamContext
        -stream string
        -codec Codec
        -cache map[string]*CachedEntry
        -opts RepositoryOptions
    }

    class PushSubscriber {
        +Subject() string
        +Subscribe(handler) error
        +Unsubscribe() error
        +DrainNotifications(ctx) []Event
        +Close() error
        -nc *nats.Conn
        -sub *nats.Subscription
    }

    class NatsPushSender {
        +SendPush(agentID, msg) error
        +Close() error
        -nc *nats.Conn
        -ownsConn bool
    }

    class RepositoryWrapper {
        <<natsrepo>>
        +Close() error
        +Embedded: *AgentRepository
        -nc *nats.Conn
        -ownsConn bool
    }

    class Codec {
        <<interface>>
        +Marshal(v any) ([]byte, error)
        +Unmarshal(data []byte, v any) error
        +ContentType() string
    }

    class EnvelopeMeta {
        <<struct>>
        +MsgID string
        +ContentType string
        +TaskID string
        +CorrelationID string
        +Headers map[string]string
    }

    class ResponseMeta {
        <<struct>>
        +MsgID string
        +CorrelationID string
        +ContentType string
        +Error string
        +Headers map[string]string
    }

    class EventMeta {
        <<struct>>
        +MsgID string
        +CorrelationID string
        +ContentType string
    }

    NATSTransportClient --> Codec : 使用
    NATSTransportClient --> EnvelopeMeta : 构建
    NATSTransportServer --> EnvelopeMeta : 解析
    NATSTransportServer --> ResponseMeta : 构建
    AgentRepository --> Codec : 使用
    NATSTransportClient --> AgentRepository : 发现 Agent
    NATSTransportServer --> AgentRepository : 管理心跳
    NATSTransportServer --> NatsPushSender : 发送通知
    NATSTransportClient --> PushSubscriber : 接收通知
    RepositoryWrapper --> AgentRepository : 包装
```
---

## 3. NATS 主题（Topic）设计
### 3.2 Agent 业务主题

#### 3.2.1 通用入口（无状态路由）

**格式**：`a2a.<capability>.<agentId>`

| 段 | 含义 | 约束 | 示例 |
|----|------|------|------|
| `a2a` | 协议标识 | 固定前缀 | `a2a` |
| `<capability>` | Agent 能力/技能标识 | 小写字母 + 短横线 | `mail`, `calendar`, `code-review` |
| `<agentId>` | 唯一 Agent 标识 | UUID 或唯一名称 | `a1b2c3d4`, `customer-support` |


#### 3.2.2 实例级直接寻址（有状态路由）

**格式**：`a2a.<capability>.<agentId>.instances.<instanceId>`

| 段 | 含义 | 约束 | 示例 |
|----|------|------|------|
| `instances` | 实例命名空间标记 | 固定关键字 | `instances` |
| `<instanceId>` | 实例唯一标识 | `<agentName>-<shortUUID>` | `customer-support-a1b2c3`, `mail-agent-01-xyz789` |

**instanceId 生成规则**：
- 每个 Agent Server 进程启动时生成唯一 instanceId
- 格式：`<agentName>-<shortUUID>`（例如 `customer-support-a1b2c3`）
- 同一 Agent 的多个实例共享相同的 `<agentId>`，通过 `<instanceId>` 区分

**完整示例**：
```
a2a.mail.customer-support                      ← 通用入口（Queue Group）
a2a.mail.customer-support.instances.i-abc123   ← 实例 A 直连
a2a.mail.customer-support.instances.i-def456   ← 实例 B 直连
a2a.calendar.assistant-prod
a2a.code-review.diff-bot-01
```

### 3.3 通配符匹配模式

NATS 支持两种通配符：`*`（匹配单级 token）、`>`（匹配剩余所有 token）。

| 模式 | 匹配范围 | 应用场景 |
|------|----------|----------|
| `a2a.mail.customer-support` | 精确 Agent（通用入口） | 无状态请求（走 Queue Group） |
| `a2a.mail.customer-support.instances.*` | 目标 Agent 的所有实例 | 实例级广播或批量查询 |
| `a2a.mail.customer-support.instances.i-abc123` | 精确实例 | 有状态会话直连 |
| `a2a.mail.customer-support.hb.i-abc123` | 精确实例的心跳 | 健康监测 |
| `a2a.mail.*.hb.>` | 某能力下所有 Agent 实例的心跳 | Client 发现在线实例 |
| `a2a.mail.*` | 所有的邮件 Agent | 按能力寻址 |
| `a2a.>` | 所有 Agent 相关主题（全量广播） | 广播消息 |
| `a2a.notify.>` | 所有 Push Notification 通知主题 | 通配订阅所有 Agent 通知 |
### 3.4 多实例 Agent

一个 Agent 可有多个实例（水平扩展），每个实例在每个能力对应的主题上订阅：

```mermaid
graph LR
    subgraph "Agent: customer-support（通用入口）"
        QG[Queue Group: q-customer-support]
    end

    subgraph "实例 A: i-abc123"
        S1a[a2a.mail.customer-support]
        S1i[a2a.mail.customer-support.instances.i-abc123]
    end

    subgraph "实例 B: i-def456"
        S2a[a2a.mail.customer-support]
        S2i[a2a.mail.customer-support.instances.i-def456]
    end

    QG --- S1a
    QG --- S2a
```

**订阅规则**：
- 所有实例订阅相同的通用入口 Subject（`a2a.<cap>.<agentId>`），使用相同的 Queue Group 名称（基于 `agentId`）
- 每个实例额外订阅自己的实例级 Subject（`...instances.<instanceId>`），用于有状态会话直连
- NATS 的 Queue Group 机制确保通用入口上的请求负载均衡到不同实例

### 3.5 系统主题一览
| 主题                                           | 模式                          | 用途                         |
| -------------------------------------------- | --------------------------- | -------------------------- |
| `a2a.<cap>.<agentId>`                        | Request/Reply + Queue Group | Agent 通用业务入口               |
| `a2a.<cap>.<agentId>.instances.<instanceId>` | Request/Reply               | 实例级直接寻址                    |
| `a2a.<cap>.<agentId>.tasks.<taskId>`         | Pub/Sub（预留）                 | 保留的 Task 事件推送主题（当前未使用，SubscribeToTask 改用 Request/Reply + Inbox 流） |
| `a2a.<cap>.<agentId>.hb.<instanceId>`        | Pub/Sub (Stream)            | 实例心跳（每能力一条，Stream MaxAge 管理） |
| `a2a.notify.<agentId>`                   | Pub/Sub                     | Push Notification 通知主题（按 AgentID 唯一） |

标准 A2A Agent Card 的 `AgentInterface.URL` 字段用于指定 Agent 的通信端点。对于 NATS Transport，URL 字段承载 **Topic 寻址信息**，采用双模式路由设计：

#### 通用入口（必选）

```
nats://<subject>
```

其中 `<subject>` 是通用入口 Subject（如 `a2a.mail.customer-support`），用于无状态请求的 Queue Group 负载均衡。

```json
{
  "supportedInterfaces": [
    {
      "url": "nats://a2a.mail.customer-support",
      "protocolBinding": "NATS",
      "protocolVersion": "1.0"
    }
  ]
}
```

## 4. 协议信封（Envelope）

### 4.1 设计原则

NATS 传输层信封仅携带传输级元信息，不感知 A2A 协议业务语义。A2A 操作类型由消息体承载，由 A2A 绑定层解析。

### 4.2 请求信封

**NATS Headers**（请求，传输级）：

| Header | 必需 | 说明 | 示例 |
|--------|------|------|------|
| `Nats-Msg-Id` | 是 | 消息唯一 ID（UUID） | `msg-a1b2c3d4` |
| `Nats-Content-Type` | 否 | 消息体编码格式，默认 `application/a2a+json` | `application/a2a+json` |
| `Nats-Task-Id` | 否 | 关联 Task ID（仅 Task 操作） | `task-001` |
| `Nats-Correlation-Id` | 否 | 关联请求 ID（追踪用） | `req-001` |
| `Nats-Operation` | 否 | A2A 操作标识（如 `tasks/send`） | `tasks/send` |
| `X-Task-Instance` | 否 | 处理实例 ID（流式操作绑定） | `i-abc123` |
**消息体**：A2A 请求包装结构（由 A2A 绑定层定义），包含操作标识和方法参数：

### 4.3 流式信封

对于流式响应，Agent 向客户端指定的 Inbox 发布事件消息：

**NATS Headers**（流式事件）：

| Header | 必需 | 说明 | 示例 |
|--------|------|------|------|
| `Nats-Msg-Id` | 是 | 事件消息 ID | `evt-001` |
| `Nats-Correlation-Id` | 是 | 关联的请求 ID | `req-a1b2c3d4` |
| `Nats-Content-Type` | 否 | 消息体编码，默认 `application/json` | `application/json` |
| `Nats-Stream-Done` | 否 | 流结束标记（值为 `true` 时表示流结束） | `true` |
| `X-Task-Instance` | 否 | 事件来源实例 ID | `i-abc123` |

**消息体**：A2A StreamResponse 对象（由 A2A 绑定层序列化）。

### 4.4 响应信封

**NATS Headers**：

| Header | 必需 | 说明 | 示例 |
|--------|------|------|------|
| `Nats-Msg-Id` | 是 | 响应消息 ID | `resp-001` |
| `Nats-Correlation-Id` | 是 | 关联的请求 ID | `req-a1b2c3d4` |
| `Nats-Content-Type` | 否 | 消息体编码，默认 `application/json` | `application/json` |
| `Nats-Error` | 否 | 传输级错误信息（非 A2A 错误） | `timeout` |
| `X-Task-Instance` | 否 | 处理实例 ID（流式操作绑定） | `i-abc123` |

**消息体**：序列化后的 A2A 响应或错误详情。

```go
// ========== 传输级信封（pkg/envelope/）==========

// EnvelopeMeta 传输级元信息（不含 A2A 业务语义）
type EnvelopeMeta struct {
    MsgID         string            // 消息唯一 ID
    ContentType   string            // 消息体编码
    TaskID        string            // 关联 Task ID（可选）
    CorrelationID string            // 关联请求 ID（可选）
    Headers       map[string]string // 扩展头
}

// ResponseMeta 响应传输级元信息
type ResponseMeta struct {
	MsgID         string            // 消息唯一 ID
	CorrelationID string            // 关联请求 ID
	ContentType   string            // 消息体编码格式
	Error         string            // 传输级错误（非 A2A 错误）
	Headers       map[string]string // 扩展头
}

// EventMeta 流事件传输级元信息
type EventMeta struct {
    MsgID         string            // 事件消息 ID
    CorrelationID string            // 关联请求 ID
    ContentType   string            // 消息体编码格式
}
```

> **注意**：请求/响应体的 JSON 结构（如 `method`/`params`/`result`/`error`）由 **A2A 绑定层**（`pkg/a2abinding/`）定义和解析，NATS Transport 层仅将消息体作为 `[]byte` 透传。

## 5. A2A 操作到 NATS 模式的映射

### 5.1 映射总表

```mermaid
graph TB
    subgraph "NATS 模式"
        RR[NATS Request/Reply]
        SUB[NATS Subscription/Pub]
        JS[NATS JetStream]
    end

    subgraph "A2A 操作"
        SM[SendMessage]
        SSM[SendStreamingMessage]
        GT[GetTask / ListTasks]
        CT[CancelTask]
        ST[SubscribeToTask]
        PC[Push Config CRUD]
        EC[GetExtendedAgentCard]
    end

    SM -->|同步请求| RR
    SSM -->|同步请求 + 流事件| RR
    GT -->|同步请求| RR
    CT -->|同步请求| RR
    ST -->|请求 + Inbox 流| RR
    PC -->|同步请求| RR
    EC -->|同步请求| RR
```

| A2A 操作 | NATS 模式 | 请求目标主题 | 说明 |
|----------|-----------|-------------|------|
| **SendMessage** | Request/Reply | `a2a.<cap>.<agentId>`（通用入口） | 无状态请求，Queue Group 负载均衡 |
| **SendStreamingMessage** | Request/Reply + Pub/Sub | `a2a.<cap>.<agentId>`（初始请求）+ `_INBOX.*`（事件） | 初始请求走通用入口；响应 Header 返回 `X-Task-Instance`，后续流式客户端的其他操作通过实例直连 Subject 绑定到同一实例 |
| **GetTask** | Request/Reply | `a2a.<cap>.<agentId>` | 查询指定 Task，任一实例可响应 |
| **ListTasks** | Request/Reply | `a2a.<cap>.<agentId>` | 列出 Task |
| **CancelTask** | Request/Reply | `a2a.<cap>.<agentId>` | 取消 Task，建议直接路由到处理实例 |
| **SubscribeToTask** | Request/Reply + Inbox 流 | `a2a.<cap>.<agentId>`（请求入口）+ `_INBOX.*`（事件） | 通过通用入口发送请求，服务端通过 a2asrv framework 的 `Resubscribe` 获取事件流，通过 reply inbox 返回。与 SendStreamingMessage 使用相同的流模式 |
| **CreatePushConfig** | Request/Reply | `a2a.<cap>.<agentId>` | 转发到 A2A Server，由 A2A 层处理通知配置持久化 |
| **GetTaskPushConfig** | Request/Reply | `a2a.<cap>.<agentId>` | 转发到 A2A Server 查询通知配置 |
| **ListTaskPushConfigs** | Request/Reply | `a2a.<cap>.<agentId>` | 转发到 A2A Server 列出通知配置 |
| **DeleteTaskPushConfig** | Request/Reply | `a2a.<cap>.<agentId>` | 转发到 A2A Server 删除通知配置 |
| **GetExtendedAgentCard** | Request/Reply | `a2a.<cap>.<agentId>` | 通用入口 |

> **重要**：SendMessage 和 SendStreamingMessage 的初始请求都走通用入口（Queue Group）。SendStreamingMessage 的连续流事件通过 Inbox 从处理实例直达客户端，不受 Queue Group 影响。

### 5.2 同步操作流程（SendMessage 示例）

```mermaid
sequenceDiagram
    participant C as A2A Client
    participant N as NATS
    participant A as A2A Server (Agent)

    C->>C: 从 Repository 获取 Agent Card（含通用入口 URL）
    C->>C: 构造目标主题：a2a.mail.customer-support

    C->>N: Publish Request (Headers: Operation=SendMessage)
    Note over C,N: Queue Group → 任选一个实例

    N->>A: Deliver to Agent 的订阅（Queue Group）
    A->>A: 解析信封，识别为 SendMessage
    A->>A: 创建 Task，执行 Agent Logic
    A->>N: Publish Reply (Task 状态)

    N->>C: 接收 Response
    C->>C: 解析 Task，完成一次消息发送
```

### 5.3 流式操作流程（SendStreamingMessage 示例）

```mermaid
sequenceDiagram
    participant C as A2A Client
    participant N as NATS
    participant A as Instance A (响应实例)
    participant B as Instance B (其他实例)

    C->>N: 创建 Inbox 订阅（临时 Subject）
    Note over C,N: _INBOX.abc123
    C->>C: 构造目标主题：a2a.mail.customer-support（通用入口）
    C->>N: Publish Request (Headers)<br/>Stream-Inbox: _INBOX.abc123

    Note over N: Queue Group → 选 Instance A
    N->>A: Deliver to Instance A
    A->>A: 创建 Task，开始执行
    A->>N: Reply (含 Header: X-Task-Instance: i-abc123)
    N->>C: 接收初始响应，提取 X-Task-Instance

    Note over C: 客户端记录实例绑定<br/>后续流式操作使用实例直连

    loop 任务执行中
        A->>N: Publish to _INBOX.abc123<br/>Event: StatusUpdate
        N->>C: 接收事件
        C->>C: yield event to iter.Seq2
    end

    A->>N: Publish to _INBOX.abc123<br/>Event: TaskCompleted (Final)
    N->>C: 接收最终事件
    C->>C: 流结束，关闭 Inbox

    Note over C,A: 如果 Instance A 崩溃 →<br/>客户端通过 SubscribeToTask 恢复<br/>或使用通用入口重新发送请求
```

**Go SDK 集成方式**：
```go
// SendStreamingMessage 返回 Go 1.23+ 迭代器
for event, err := range transport.SendStreamingMessage(ctx, req) {
    switch e := event.(type) {
    case *a2a.TaskStatusUpdateEvent:
        log.Printf("进度: %s", e.Status.State)
    case *a2a.TaskArtifactUpdateEvent:
        log.Printf("Artifact: %s", e.Artifact.Name)
    case *a2a.Message:
        log.Printf("回复: %s", e.Parts[0].Text())
    case *a2a.Task:
        log.Printf("完成: %s", e.Status.State)
    }
}
```

### 5.4 SubscribeToTask 流程

SubscribeToTask 使用与 SendStreamingMessage **相同的 Request/Reply + Inbox 流模式**，而非 Push/Pub-Sub。

**变更说明**：早期版本采用纯 Push/Pub-Sub 模型（订阅 `a2a.<cap>.<agentId>.tasks.<taskId>` 等待事件推送）。但服务端的 `handleSubscribeToTask` 是一个 request-reply 处理器——它响应 agent entry subject 上的请求，通过 a2asrv framework 的 `h.execManager.Resubscribe(ctx, req.ID)` 获取事件流，然后通过 reply inbox 返回事件。

这种设计的原因：
1. **服务端复用 a2asrv framework 的标准实现**：`defaultRequestHandler.SubscribeToTask` 调用 `Resubscribe` 从 task store 获取事件流，Agent executor 不需要实现 SubscribeToTask（如 a2a-go cluster mode 示例所示）
2. **无需额外的 task 事件推送机制**：如果采用纯推送模式，服务端需要在 task 执行的每个状态变更时额外向 `tasks.<taskId>` 发布事件——而 request-reply 模式直接复用已有的 inbox 流机制
3. **与 SendStreamingMessage 一致的流式协议**：包括 HeaderStreamDone 结束标记、X-Task-Instance 实例亲和性、终端状态自动结束等

```mermaid
sequenceDiagram
    participant C as A2A Client
    participant N as NATS
    participant A as A2A Server (处理 Task 的实例)

    C->>N: 创建 Inbox 订阅（临时 Subject）
    Note over C,N: _INBOX.abc123
    C->>C: 构造目标主题：a2a.echo.echo-agent（通用入口）
    C->>N: Publish Request (Headers)<br/>Nats-Operation: tasks/subscribeToTask<br/>Reply: _INBOX.abc123
    Note over C,N: Request Body: SubscribeToTaskRequest{id: "task-001"}

    Note over N: Queue Group → 选处理实例
    N->>A: Deliver to Agent 实例
    A->>A: handleSubscribeToTask 解析请求
    A->>A: a2asrv.RequestHandler.SubscribeToTask<br/>→ h.execManager.Resubscribe(ctx, taskID)
    A->>A: 获取 Task 的事件流（从 task store / execution manager）

    loop Task 事件流
        A->>N: Publish to _INBOX.abc123<br/>Event: 第一个事件（Task/StatusUpdate/Message）
        N->>C: 接收事件
        C->>C: yield event to iter.Seq2
    end

    A->>N: Publish to _INBOX.abc123<br/>HeaderStreamDone: true（流结束标记）
    N->>C: 收到结束标记，关闭 Inbox
    Note over C,A: SubscribeToTask 完成
```

**关键设计要点**：
- 请求发送到 agent entry subject（通用入口，走 Queue Group），而非 tasks subject
- 请求 Header 包含 `Nats-Operation: tasks/subscribeToTask`
- 请求 Body 是 `SubscribeToTaskRequest`（包含 `taskId`）

**与 SendStreamingMessage 的区别**：
| 维度 | SendStreamingMessage | SubscribeToTask |
|------|---------------------|-----------------|
| **用途** | 创建新 Task 并流式接收事件 | 订阅已有 Task 的后续事件 |
| **服务端处理** | `handleSendMessage` → 执行 Agent logic | `handleSubscribeToTask` → `Resubscribe` 获取已有事件流 |
| **对 Agent executor** | 需要实现 `Execute` | 不需要特殊实现（由 framework 处理） |
| **典型场景** | 首次发送消息给 Agent | 断线重连后恢复事件订阅 |

### 5.5 主题路由策略

Client 根据会话状态选择不同的路由策略：

| 场景 | 目标主题 | 路由机制 | 说明 |
|------|----------|---------|------|
| 首次请求（无状态） | `a2a.mail.customer-support` | Queue Group | 任意实例处理 |
| 流式初始请求 | `a2a.mail.customer-support` | Queue Group | 初始绑定到某个实例 |
| 流式后续操作（GetTask/CancelTask） | `a2a.mail.customer-support.instances.i-abc123` | 实例直连 | 精确路由到原处理实例 |
| Task 事件订阅 | `a2a.mail.customer-support`（通用入口）+ `_INBOX.*`（事件） | Request/Reply + Inbox 流 | 通过通用入口发送 SubscribeToTask 请求，服务端通过 inbox 流返回事件 |
| 故障重试 | `a2a.mail.customer-support` | Queue Group | 回退到通用入口 |
| 实例级广播 | `a2a.mail.customer-support.instances.*` | 广播所有实例 | 管理/监控操作 |
- 同一 Agent 的多个实例使用相同 Queue Group 名称（基于 Agent ID）
- 不同 Agent 使用不同的 Queue Group
- 流式初始请求通过 Queue Group 建立的"实例亲和性"由响应 Header `X-Task-Instance` 传递到客户端
- 客户端在收到 `X-Task-Instance` 后，将该 Task 后续操作切换到实例直连 Subject
## 6. Agent 生命周期管理（Agent Repository）

### 6.1 设计目标

Agent Repository 管理 Agent 的完整生命周期，提供以下核心功能：

1. **注册**：Agent Server 启动时每个实例通过心跳发布自身存在
2. **存储**：持久化 Agent Card（通过 NATS JetStream Stream），利用 MaxAge 自动管理生命周期
3. **发现**：Client 通过 Consumer Fetch 查询/搜索 Agent 及其所有在线实例
4. **健康监测**：利用 Stream MaxAge 自动过期检测异常离线实例，保证最终一致性
5. **Consumer 隔离**：每个 Client 使用独立的 Ephemeral Consumer，互不干扰
6. **实例级隔离**：一个实例的崩溃不影响同 Agent 下其他实例的健康状态

### 6.2 存储模型

使用 **NATS JetStream Stream** 作为后端存储，通过心跳发布实现注册：

```
Stream: A2A_REGISTRY
配置：Replicas=3, MaxMsgsPerSubject=1, MaxAge=90s
│
├── 心跳主题（每能力每条）
│   └── a2a.<capability>.<agentId>.hb.<instanceId>
│       → InstanceCard JSON
│       MaxMsgsPerSubject=1（仅保留最新心跳）
│       MaxAge=90s（过期自动清理）
│       value: {
│         "agentId": "customer-support",
│         "instanceId": "i-abc123",
│         "card": AgentCard,           // Agent Card 快照
│         "skills": ["mail", "calendar"],
│         "version": "v0_1_1",
│         "startedAt": "2026-06-15T10:00:00Z",
│         "cardRevision": 1
│       }
```

#### 6.2.1 与 KV Store 方案的对比

| 维度 | 旧方案（KV Store） | 新方案（Stream） |
|------|-------------------|-----------------|
| 后端 | `nats.KeyValue` (KV Bucket) | `nats.JetStreamContext` (Stream) |
| 注册方式 | `KV Put` + TTL 刷新 | `Publish` 到心跳主题 |
| 实例标识 | `agents/<agentId>/<instanceId>` 作为 Key | `a2a.<cap>.<agentId>.hb.<instanceId>` 作为 Subject |
| 去重 | 无（多次 KV Put 覆盖） | `MaxMsgsPerSubject=1` 自动去重 |
| 生命周期 | TTL=75s + LimitMarkerTTL=5min | MaxAge=90s 统一管理 |
| 发现 | `ListKeys` + `Get` | `Consumer Fetch` (Ephemeral, DeliverAll) |
| 健康监测 | Watcher 监听 Purge 事件 | 客户端 Fetch 对比检测 |
| 事件流 | `a2a.registry.event` 主题 | 无需独立事件流 |
| 客户端隔离 | Watcher 共享 | 独立 Ephemeral Consumer |

#### 6.2.2 Agent Card 版本 (Revision) 机制

Agent Card 的内容变更（如热加载新 Skill）通过 `revision` 字段传播：

| 机制 | 说明 |
|------|------|
| **`cardRevision`** | Agent Card 的版本号，Agent 启动时为 1，每次内容变更时递增 |
| **心跳包含 Revision** | 每次心跳发布携带当前 `cardRevision`，客户端 Fetch 时感知变化 |
| **客户端策略** | 本地缓存记录 `revision`，本地版本落后时通过通用入口全量拉取 |

### 6.3 注册与心跳发布

#### 6.3.1 首次注册流程

```mermaid
sequenceDiagram
    participant AS as Agent Server<br/>Instance A
    participant JS as JetStream Stream<br/>(A2A_REGISTRY, MaxAge=90s)
    participant C as A2A Client

    AS->>AS: 生成唯一 instanceId<br/>格式: <agentName>-<shortUUID>
    AS->>AS: 加载 Agent Card，设置 cardRevision=1

    Note over AS: === 注册 = 首次心跳 ===

    par 每能力发布心跳
        AS->>JS: Publish("a2a.mail.customer-support.hb.i-abc123", InstanceCard)
        Note over JS: MaxMsgsPerSubject=1，自动覆盖旧心跳
        AS->>JS: Publish("a2a.calendar.customer-support.hb.i-abc123", InstanceCard)
    end

    par 订阅业务主题
        AS->>AS: Subscribe("a2a.mail.customer-support")  # Queue Group
        AS->>AS: Subscribe("a2a.mail.customer-support.instances.i-abc123")  # 直连
    end

    Note over AS: 实例正式上线，可处理请求
```

#### 6.3.2 心跳刷新循环

```mermaid
sequenceDiagram
    participant IA as Instance A
    participant IB as Instance B
    participant JS as JetStream Stream (MaxAge=90s)

    Note over IA: 注册完成，进入心跳循环

    par Instance A 心跳（每 25s）
        IA->>JS: Publish("a2a.mail.customer-support.hb.i-abc123", InstanceCard)
        Note over JS: 实例 A 的心跳 MaxAge 重置为 90s
    and Instance B 心跳（每 25s）
        IB->>JS: Publish("a2a.mail.customer-support.hb.i-def456", InstanceCard)
        Note over JS: 实例 B 的心跳 MaxAge 重置为 90s（不影响 A）
    end

    Note over IA,IB: 每个实例独立发布，互不影响
```

**心跳设计的关键点**：
- 每个实例**每能力发布一条独立心跳**（双能力 = 2 条/实例）
- 刷新间隔（25s）远小于 MaxAge（90s），容忍 3 次心跳丢失
- `MaxMsgsPerSubject=1` 确保每个 subject 只保留最新心跳
- 实例 A 的崩溃不影响实例 B 的心跳
- 多 Client 各自创建独立 Ephemeral Consumer，互不干扰

### 6.4 优雅注销

```mermaid
sequenceDiagram
    participant AS as Agent Server<br/>Instance A
    participant JS as JetStream Stream

    Note over AS: 优雅关闭流程
    AS->>AS: 收到 SIGTERM / Shutdown 信号
    AS->>AS: 停止接受新请求（取消订阅）

    par 每能力发布心跳（标记下线）
        AS->>JS: Publish("a2a.mail.customer-support.hb.i-abc123", InstanceCard)
    end

    AS->>AS: 关闭 NATS 连接
    Note over JS: 心跳在 MaxAge=90s 后自动过期
    Note over AS: 实例正式下线
```

优雅注销后无需显式 `Delete` 操作。Stream 的 MaxAge 机制会自动清理心跳。客户端在下次 Fetch 时检测到心跳消失即可判定实例已离线。

实际的"标记下线"可以通过心跳内容中的特殊状态实现（如 `status: "shutting_down"`），但 Transport 层不依赖于此——MaxAge 过期本身即可准确反映实例状态。

### 6.5 健康监测

#### 6.5.1 MaxAge 健康监测原理

健康监测利用 JetStream Stream 的 **MaxAge（最大存活时间）** 机制，每个实例通过独立的心跳主题实现：

```
原理：
┌────────────────────────────────────────────────────────┐
│  实例启动 → Publish 心跳到 a2a.<cap>.<agentId>.hb.<instanceId>  │
│                    ↓                                       │
│          该心跳 MaxAge=90s 开始计时（独立于其他实例）            │
│                    ↓                                       │
│  实例每 25s 刷新 → Publish 心跳到同一 Subject                  │
│                    ↓                                       │
│          MaxMsgsPerSubject=1 覆盖旧心跳，MaxAge 重置为 90s      │
│                    ↓                                       │
│  实例崩溃 → 无刷新 → 心跳 MaxAge 耗尽                        │
│                    ↓                                       │
│  Stream 自动清理心跳 → Client 下次 Fetch 检测不到该心跳         │
│                    ↓                                       │
│  Client 对比本地缓存 → 标记该实例离线                         │
└────────────────────────────────────────────────────────┘
```

**参数**：

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `MaxAge` | 90s | Stream 中心跳的最大存活时间 |
| `HeartbeatInterval` | 25s | 实例发布心跳的间隔（< MaxAge/3） |
| `FetchInterval` | 30s | Client 端 Consumer Fetch 间隔 |

#### 6.5.2 异常离线检测

```mermaid
sequenceDiagram
    participant IA as Instance A<br/>(即将崩溃)
    participant IB as Instance B<br/>(存活)
    participant JS as JetStream Stream<br/>(MaxAge=90s)
    participant C as A2A Client

    Note over IA: Instance A 进程崩溃

    Note over JS: Instance A 的 heartbeat MaxAge 倒计时开始...
    Note over JS: Instance B 继续每 25s 发布心跳

    Note over C: 客户端周期性 Fetch
    C->>JS: Fetch(100)
    JS-->>C: [Instance B 心跳, ...]
    Note over C: 检测到 Instance A 消失 → 视为离线
    C->>C: 从本地缓存移除 Instance A
    Note over C: Agent "customer-support" 仍在线（实例 B）<br/>后续通过 Queue Group 路由到实例 B

    Note over C: 如果所有实例心跳都消失 → 整个 Agent 视为离线
```

**离线判定策略**：

```
Client 周期性 Fetch → 获取当前所有心跳
  → 与本地缓存对比
    → 心跳不再出现 → 实例离线（MaxAge 过期）
    → 某 agentId 下所有实例离线 → Agent 级离线
    → 心跳中出现新 instanceId → 新实例上线
    → 心跳中 cardRevision 变化 → Agent Card 已更新
```

**优势**：Client 无需部署独立的 Watcher 服务，无需事件流主题，完全通过 Stream 的 Consumer 隔离机制实现。低延迟（Fetch 间隔可配置，默认 30s），零额外组件。

#### 6.5.3 异常恢复

当实例重新上线时：

```mermaid
sequenceDiagram
    participant IA as Instance A（重新上线）
    participant JS as JetStream Stream

    IA->>IA: 实例进程重启 / 网络恢复
    IA->>IA: 生成新 instanceId（旧实例已过期）
    IA->>IA: 执行心跳发布流程（见 6.3 节）

    IA->>JS: Publish("a2a.mail.customer-support.hb.i-new-xyz", InstanceCard)
    Note over JS: MaxAge=90s 重新开始计时

    Note over C: 下次 Fetch 检测到新心跳 → 实例上线
    Note over C: 更新本地缓存，添加新实例
```

### 6.6 客户端发现与缓存

#### 6.6.1 Consumer Fetch 发现

```go
// 创建 Ephemeral Consumer，从 DeliverAll 开始消费
sub, _ := js.PullSubscribe("a2a.mail.*.hb.>", "",
    nats.Bind("A2A_REGISTRY", ""),
)

// 周期性 Fetch 获取全量心跳
msgs, _ := sub.Fetch(100, nats.MaxWait(5*time.Second))
for _, msg := range msgs {
    var card InstanceCard
    json.Unmarshal(msg.Data, &card)
    // 解析 Subject 提取 capability, agentId, instanceId
    // 按 agentId 聚合 → 构建在线实例列表
    msg.Ack()
}

// 获取指定 Agent 的所有在线实例
instances, _ := repo.ListInstances(ctx, "customer-support")
for _, inst := range instances {
    fmt.Printf("  Instance: %s, Started: %s
",
        inst.InstanceID, inst.StartedAt)
}

// 按能力搜索
mailAgents, _ := repo.Search(ctx, AgentFilter{
    Capability: "mail",
})
```

#### 6.6.2 客户端检测与本地缓存

```mermaid
sequenceDiagram
    participant C as A2A Client
    participant JS as JetStream Stream (MaxAge=90s)

    Note over C: 启动时创建 Ephemeral Consumer

    C->>JS: PullSubscribe("a2a.mail.*.hb.>", Ephemeral, DeliverAll)

    loop 每 30s（客户端 Fetch 间隔）
        C->>JS: Fetch(100)
        JS-->>C: [心跳列表]
        C->>C: 与本地缓存对比
        Note over C: 缺失的心跳 → 实例离线<br/>新的心跳 → 新实例上线<br/>revision 变化 → Card 更新
        C->>C: 更新本地缓存
    end

    Note over C: 所有心跳消失 → 整个 Agent 离线
```

```go
type LocalRegistry struct {
    mu     sync.RWMutex
    agents map[string]*CachedEntry  // agentId → 条目（含实例列表）
}

type CachedEntry struct {
    Card      *AgentCard            // Agent Card（共享给所有实例）
    Revision  int64                 // Agent Card 版本号
    Instances []InstanceInfo        // 在线实例列表
    UpdatedAt time.Time
}

type InstanceInfo struct {
    InstanceID string    `json:"instanceId"`
    Subject    string    `json:"subject"`    // 实例直连 Subject
    StartedAt  time.Time `json:"startedAt"`
}

// 客户端缓存更新策略
// 1. 启动时：创建 Consumer + Fetch 全量，初始化本地缓存
// 2. 定时（每 30s）：Fetch 全量，与本地缓存对比，增量更新
// 3. 心跳消失 → 实例离线，从缓存移除
// 4. 新心跳出现 → 新实例上线，添加到缓存
// 5. revision 变化 → 标记 Card 需刷新（通过通用入口拉取完整 Card）
// 6. 请求 Agent 不在缓存中 → 回退到 Consumer Fetch 直接查询
// 7. 实例直连超时 → 从缓存中标记该实例为"可疑"，回退到通用入口 Queue Group
```

**检测逻辑**：

```
Client 每次 Fetch:
  1. 取当前全量心跳
  2. 按 agentId 分组聚合
  3. 与本地缓存对比：
     - 心跳存在且 revision 不变 → 正常
     - 心跳存在但 revision 变化 → Card 已更新，标记需刷新
     - 心跳消失 → 实例离线，从缓存移除
     - 新心跳出现 → 新实例上线，添加到缓存
  4. 某 agentId 下所有实例离线 → 整个 Agent 离线
```

### 6.7 Repository 架构

```

┌──────────────────────────────────────────────────────┐
│                    Repository                          │
│  ┌────────────────────────────────────────────────┐  │
│  │  JetStream Stream (A2A_REGISTRY)               │  │
│  │  ┌────────────────────────────────────────┐    │  │
│  │  │ a2a.<cap>.<agentId>.hb.<instanceId>     │    │  │
│  │  │ (MaxMsgsPerSubject=1, MaxAge=90s)       │    │  │
│  │  └────────────────────────────────────────┘    │  │
│  └────────────────────────────────────────────────┘  │
│                                                       │
│  ┌────────────────────────────────────────────────┐  │
│  │  Ephemeral Consumer (Client 端)                 │  │
│  │  PullSubscribe + Fetch → 发现在线实例           │  │
│  │  每个 Client 独立的 Consumer，互不干扰          │  │
│  └────────────────────────────────────────────────┘  │
│                                                       │
│  ┌────────────────────────────────────────────────┐  │
│  │  本地缓存 (Client 端)                          │  │
│  │  map[agentId]*CachedEntry                      │  │
│  │  CachedEntry {                                 │  │
│  │    Card    *AgentCard                          │  │
│  │    Revision int64       ← 版本号               │  │
│  │    Instances []InstanceInfo  ← 实例列表         │  │
│  │    Skills  []string                            │  │
│  │  }                                             │  │
│  │  更新策略：定时 Fetch + 对比检测                │  │
│  └────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────┘
```

**架构特性**：

| 特性 | 说明 |
|------|------|
| **嵌入式** | Repository 作为库嵌入 Client 和 Server 进程，无独立部署 |
| **Stream 驱动** | 通过 JetStream Stream 存储心跳，MaxAge 自动管理生命周期 |
| **Consumer 隔离** | 每个 Client 创建独立 Ephemeral Consumer，互不干扰 |
| **心跳健康** | 每能力独立心跳，实例崩溃不影响同 Agent 下其他实例 |
| **自动过期** | MaxAge=90s 过期自动清理心跳，无需 Watcher/EventStream |
| **本地缓存** | Client 端维护 Agent Card + 实例列表缓存，避免每次请求 Fetch |
| **最终一致性** | Fetch 间隔 + 缓存更新保证客户端缓存最终与实际一致 |
| **Revision 检测** | 客户端通过版本号感知 Agent Card 变更 |

### 6.8 通信 Subject 构建规则

Client 根据能力 + agentId 按固定规则构建通信 Subject，**不依赖心跳内容**：

```go
// 通用入口（Queue Group）
func GeneralSubject(capability, agentID string) string {
    return fmt.Sprintf("a2a.%s.%s", capability, agentID)
}

// 实例直连
func InstanceSubject(capability, agentID, instanceID string) string {
    return fmt.Sprintf("a2a.%s.%s.instances.%s", capability, agentID, instanceID)
}

// Task 事件
func TaskEventSubject(capability, agentID, taskID string) string {
    return fmt.Sprintf("a2a.%s.%s.tasks.%s", capability, agentID, taskID)
}

// 心跳主题（用于发布）
func HeartbeatSubject(capability, agentID, instanceID string) string {
    return fmt.Sprintf("a2a.%s.%s.hb.%s", capability, agentID, instanceID)
}
```

**发现通配符**：Client 通过 `a2a.<capability>.*.hb.>` 订阅所有 Agent 在某能力下的心跳，不会误匹配通信主题。每个 Client 创建独立 Ephemeral Consumer。
---

## 7. Push Notification（NATS Pub/Sub 通知）

### 7.1 设计目标与使用场景

A2A Push Notification 是**基于 NATS Pub/Sub 的通知机制**，适用于不需要维护持久化流式连接的客户端：

- **轻量级通知**：客户端只需订阅一个主题即可接收所有相关 Task 的状态变更
- **无需持久化连接**：不同于 SendStreamingMessage 的 Inbox 机制，Push Notification 基于标准 NATS Pub/Sub
- **按 AgentID 隔离**：每个客户端订阅自己的 `a2a.notify.<agentId>` 主题，仅收到属于自己的通知
- **NATS Transport 层职责有限**：仅负责转发 Push Config CRUD 请求和提供通知主题基础设施，不感知通知内容

### 7.2 通知主题

主题格式：`a2a.notify.<agentId>`

- `<agentId>` 是接收通知的客户端 Agent ID，每个客户端拥有唯一的通知主题
- 客户端通过自己的 AgentID 订阅，确保仅收到属于自己的通知
- 主题使用 NATS 原生 Pub/Sub，无需持久化或 Consumer 管理

```go
// 通知主题构建
func NotificationSubject(agentID string) string {
    return fmt.Sprintf("a2a.notify.%s", agentID)
}
```

### 7.3 通知消息格式

通知消息使用标准 A2A 协议信封（Envelope），状态变更负载通过 NATS 消息体传递：

```json
{
  "specVersion": "1.0",
  "messageId": "notif-001",
  "source": "server://a2a-server",
  "type": "task_state_update",
  "created": "2026-06-18T12:00:00Z",
  "payload": {
    "taskId": "task-001",
    "taskState": {
      "state": "TASK_STATE_COMPLETED",
      ...
    }
  }
}
```

### 7.4 CRUD 操作转发

Push Config 的创建、查询、列出、删除操作通过 NATS Request/Reply 转发到 A2A Server：

- NATS Transport 客户端发送 Request 到 `a2a.<cap>.<agentId>` 通用入口
- NATS Transport Server 接收后转发给 A2A RequestHandler
- A2A Server 的 `a2asrv.WithPushNotifications(store)` 处理持久化
- NATS Transport 层**不感知 Push Config 内容**，仅负责消息透传

```go
// NATS Transport Server — Push Config 操作直接转发到 A2A RequestHandler
func (s *Server) handleCreatePushConfig(msg *nats.Msg) {
    // 1. 解析信封（仅传输级元数据）
    // 2. 将原始请求字节转发到 A2A RequestHandler
    // 3. A2A handler 内部处理 Push Config 持久化
    resp, err := s.handler.HandleRawRequest(ctx, msg.Data)
    s.respond(msg, resp)
}

// A2A Server 通过 NATS Pub/Sub 发布通知消息
// 当 Task 状态变更时，A2A Server 向通知主题发布消息：
// Subject: a2a.notify.<targetAgentId>
// Payload: 标准 A2A 信封格式的 JSON

// 客户端订阅通知主题
// nc.Subscribe("a2a.notify.my-agent-id", func(msg *nats.Msg) {
//     var notif PushNotification
//     json.Unmarshal(msg.Data, &notif)
//     // 处理 Task 状态变更通知
// })
```

### 7.5 与 Task 事件订阅的关系

| 维度 | SubscribeToTask | Push Notification |
|------|----------------|-------------------|
| **主题** | `a2a.<cap>.<agentId>.tasks.<taskId>` | `a2a.notify.<agentId>` |
| **模式** | Pub/Sub | Pub/Sub |
| **范围** | 单个 Task 的实时流式事件 | 所有相关 Task 的状态变更通知 |
| **适用场景** | 有状态交互式跟踪 | 轻量级状态变更通知 |
| **消息量** | 高（每个中间状态都推送） | 低（仅状态变更摘要） |
| **持久化** | 可选（通过 JetStream） | 无（NATS 原生 Pub/Sub） |
---

## 8. 接口设计

### 8.1 Go 包结构

```
a2a-nats/
├── pkg/
│   ├── natsclient/         — NATS Transport 客户端实现
│   │   ├── transport.go    — 实现 a2aclient.Transport 接口
│   │   ├── options.go      — 客户端配置选项（含 NATS 连接参数）
│   │   ├── natsconn.go     — NewNATSConn() 便捷创建 NATS 连接
│   │   └── pushsubscriber.go — PushSubscriber 推送通知订阅
│   │
│   ├── natsserver/         — NATS Transport 服务端实现
│   │   ├── handler.go      — NATS 消息处理器（Server）
│   │   ├── options.go      — 服务端配置选项（含 NATS 连接参数）
│   │   └── pushsender.go   — NatsPushSender 推送通知发送
│   │
│   ├── natsrepo/           — 便捷包装：连接生命周期管理的 Repository
│   │   └── repository.go   — 包装 registry.Repository，自动管理 NATS 连接
│   │
│   ├── registry/           — Agent Repository（核心）
│   │   ├── repository.go   — Stream 驱动的心跳注册与发现
│   │   ├── cache.go        — 本地缓存（CachedEntry + 实例信息 + Revision）
│   │   └── types.go        — 类型定义与配置选项
│   │
│   ├── envelope/           — 协议信封
│   │   ├── envelope.go     — 信封类型与解析（含 EnvelopeMeta/ResponseMeta/EventMeta）
│   │   └── envelope_test.go
│   │
│   ├── codec/              — 编解码
│   │   ├── codec.go        — Codec 接口定义
│   │   ├── json.go         — JSON 编解码器
│   │   └── json_test.go
│   │
│   └── a2anats/            — 内部常量与工具
│       ├── constants.go    — 主题模板、Header 常量
│       ├── subject.go      — 主题构建/解析工具（SubjectBuilder）
│       └── subject_test.go
│
├── cmd/
│   ├── agent/              — Agent Server 示例
│   │   └── main.go
│   └── client/             — Client 示例
│       └── main.go
│
└── docs/
    ├── a2a-overview.md
    └── nats-transport-design.md   ← 本文档
```

### 8.2 核心接口定义

```go
// ========== 客户端传输 (pkg/natsclient/transport.go) ==========

// Transport 实现 a2aclient.Transport 接口，使用 NATS 作为底层传输
type Transport struct {
	conn          *nats.Conn
	connOwned     bool
	connMu        sync.Mutex
	js            nats.JetStreamContext
	codec         codec.Codec
	opts          *ClientOptions
	defaultSubject string  // pre-resolved subject from AgentCard URL
	capability    string  // capability part from parsed subject
	agentID       string  // agent ID part from parsed subject
}

// NewTransport 创建 NATS 传输客户端（使用已建立的连接）
func NewTransport(conn *nats.Conn, opts ...Option) *Transport

// NewTransportFactory 创建 TransportFactory，与 a2aclient 集成
func NewTransportFactory(opts ...Option) a2aclient.TransportFactory

// WithNATSTransport 便捷函数：向 a2aclient 注入 NATS Transport
func WithNATSTransport(nc *nats.Conn, opts ...Option) a2aclient.ClientOption

// 实现 a2aclient.Transport 的全部方法：
func (t *Transport) SendMessage(ctx context.Context,
    req *a2a.SendMessageRequest) (a2a.SendMessageResult, error)

func (t *Transport) SendStreamingMessage(ctx context.Context,
    req *a2a.SendMessageRequest) iter.Seq2[a2a.Event, error]

func (t *Transport) GetTask(ctx context.Context,
    req *a2a.GetTaskRequest) (*a2a.Task, error)

func (t *Transport) ListTasks(ctx context.Context,
    req *a2a.ListTasksRequest) (*a2a.ListTasksResponse, error)

func (t *Transport) SubscribeToTask(ctx context.Context,
    req *a2a.SubscribeToTaskRequest) iter.Seq2[a2a.Event, error]

func (t *Transport) GetTaskPushConfig(ctx context.Context, ...) ...
func (t *Transport) CreateTaskPushConfig(ctx context.Context, ...) ...
func (t *Transport) ListTaskPushConfigs(ctx context.Context, ...) ...
func (t *Transport) DeleteTaskPushConfig(ctx context.Context, ...) ...
func (t *Transport) GetExtendedAgentCard(ctx context.Context, ...) ...

// Destroy 释放 Transport 持有的资源（如果连接由 Transport 创建则关闭）
func (t *Transport) Destroy()


// ========== PushSubscriber (pkg/natsclient/pushsubscriber.go) ==========

// PushSubscriber 订阅 NATS 推送通知并按 Task 聚合事件
// 订阅主题: a2a.notify.<agentId>
type PushSubscriber struct {
	nc       *nats.Conn
	ownsConn bool
	sub      *nats.Subscription
	opts     *pushSubscriberOptions
}

// NewPushSubscriber 创建推送订阅器（自动创建 NATS 连接）
func NewPushSubscriber(opts ...PushSubscriberOption) (*PushSubscriber, error)

// NewPushSubscriberWithConn 使用已有 NATS 连接创建推送订阅器
func NewPushSubscriberWithConn(conn *nats.Conn,
    opts ...PushSubscriberOption) (*PushSubscriber, error)

// Subject 返回 PushSubscriber 订阅的 NATS 主题
func (s *PushSubscriber) Subject() string

// Subscribe 订阅通知主题，handler 接收原始 NATS 消息
func (s *PushSubscriber) Subscribe(handler func(msg *nats.Msg)) error

// Unsubscribe 取消订阅
func (s *PushSubscriber) Unsubscribe() error

// DrainNotifications 消费通知，按 Task 聚合为事件列表返回
func (s *PushSubscriber) DrainNotifications(ctx context.Context,
    timeout time.Duration) ([]a2a.Event, error)

// Close 关闭订阅和 NATS 连接（如果由 PushSubscriber 创建）
func (s *PushSubscriber) Close() error


// ========== NATS 连接便捷函数 (pkg/natsclient/natsconn.go) ==========

// NewNATSConn 从 natsclient.Option 创建 NATS 连接
// 支持 WithNATSURL/WithNATSCreds/WithNATSUserInfo/WithNATSName/WithNATSErrorHandler
func NewNATSConn(opts ...Option) (*nats.Conn, error)


// ========== 服务端 (pkg/natsserver/handler.go) ==========

// Server 在 NATS 之上运行 A2A RequestHandler
type Server struct {
	conn         *nats.Conn
	handler      a2asrv.RequestHandler
	agentID      string
	instanceID   string                   // 当前实例 ID（自动生成或指定）
	capabilities []string
	version      string
	repo         *registry.Repository
	opts         *ServerOptions
	subscriptions []*nats.Subscription
	heartbeatCancel context.CancelFunc
	ownsConn       bool
}

// NewServer 创建 NATS 传输服务端（连接通过选项指定或自动创建）
func NewServer(handler a2asrv.RequestHandler,
    opts ...ServerOption) (*Server, error)

// Serve 开始监听 NATS 消息（阻塞）
func (s *Server) Serve(ctx context.Context) error

// Shutdown 优雅关闭
func (s *Server) Shutdown(ctx context.Context) error

// Conn 返回底层 NATS 连接
func (s *Server) Conn() *nats.Conn

// InstanceID 返回当前实例 ID
func (s *Server) InstanceID() string


// ========== Push 通知发送 (pkg/natsserver/pushsender.go) ==========

// NatsPushSender 通过 NATS Pub/Sub 发送推送通知
type NatsPushSender struct {
	nc       *nats.Conn
	ownsConn bool
}

// NewPushSender 创建推送通知发送器（自动创建 NATS 连接）
func NewPushSender(config *PushSenderConfig) (*NatsPushSender, error)

// NewPushSenderFromConn 使用已有连接创建推送通知发送器
func NewPushSenderFromConn(nc *nats.Conn) *NatsPushSender

// SendPush 向指定 AgentID 发送推送通知
func (s *NatsPushSender) SendPush(agentID string, msg []byte) error

// Close 关闭 NATS 连接（如果由 NatsPushSender 创建）
func (s *NatsPushSender) Close() error

// PushSenderConfig 推送发送器配置
type PushSenderConfig struct {
	NATSURL   string
	NATSCreds string
	NATSUser  string
	NATSPass  string
}


// ========== Agent Repository (pkg/registry/repository.go) ==========

// Repository 是 Agent 注册与发现的核心接口
// 利用 JetStream Stream 存储心跳，MaxAge 自动管理生命周期
type Repository struct {
	conn   *nats.Conn
	js     nats.JetStreamContext
	stream string                     // Stream 名称（默认 "A2A_REGISTRY"）
	codec  Codec
	opts   *RepositoryOptions
	cache  map[string]*CachedEntry   // 本地缓存（agentId → CachedEntry）
}

// NewRepository 创建 Repository 实例（需要已有 NATS 连接）
func NewRepository(conn *nats.Conn, opts ...RepositoryOption) (*Repository, error)

// Register 发布实例心跳（每能力一条）
func (r *Repository) Register(ctx context.Context,
    entry *InstanceEntry) error

// Deregister 注销实例（优雅关闭时调用）
func (r *Repository) Deregister(ctx context.Context,
    agentID, instanceID string) error

// List 返回所有已注册 Agent（通过 Consumer Fetch 发现）
func (r *Repository) List(ctx context.Context) ([]*AgentEntry, error)

// ListInstances 返回指定 Agent 的所有在线实例
func (r *Repository) ListInstances(ctx context.Context,
    agentID string) ([]*InstanceInfo, error)

// Search 按条件搜索 Agent
func (r *Repository) Search(ctx context.Context,
    filter AgentFilter) ([]*AgentEntry, error)

// GetAgentCard 获取指定 Agent 的完整 Card
func (r *Repository) GetAgentCard(ctx context.Context,
    agentID string) (*a2a.AgentCard, error)

// Heartbeats 返回心跳 Consumer，用于 Client 端 Fetch 发现在线实例
func (r *Repository) Heartbeats(ctx context.Context,
    capability string) (nats.Subscription, error)

// Refresh 刷新当前实例的心跳（每能力发布一条）
func (r *Repository) Refresh(ctx context.Context) error


// ========== natsrepo 便捷包装 (pkg/natsrepo/repository.go) ==========

// Repository 包装 registry.Repository 并管理 NATS 连接生命周期
type Repository struct {
	*registry.Repository              // 嵌入所有 Repository 方法
	nc       *nats.Conn
	ownsConn bool
}

// New 创建 Repository，内部创建并管理 NATS 连接
// 调用 Close() 释放连接
func New(config *Config) (*Repository, error)

// NewFromConn 使用已有连接创建 Repository
// 调用者保留连接所有权，Close() 为 no-op
func NewFromConn(nc *nats.Conn, opts ...registry.RepositoryOption) (*Repository, error)

// Close 关闭 NATS 连接（仅当由 New 创建时）
func (r *Repository) Close() error

// Config natsrepo 配置
type Config struct {
	NATSURL           string
	NATSCreds         string
	NATSUser          string
	NATSPass          string
	StreamName        string
	MaxAge            time.Duration
	HeartbeatInterval time.Duration
}


// ========== 类型定义 ==========

// InstanceEntry 表示实例心跳条目（发布到 Stream）
type InstanceEntry struct {
	InstanceID string         `json:"instanceId"`
	AgentID    string         `json:"agentId"`
	Card       *a2a.AgentCard `json:"card"`
	Skills     []string       `json:"skills"`
	Version    string         `json:"version"`
	StartedAt  time.Time      `json:"startedAt"`
	Revision   int64          `json:"revision"`    // Agent Card 版本
	HBSubject  string         `json:"-"`           // 内部：心跳来源 NATS Subject
}

// AgentEntry 表示 Agent 聚合条目（含所有实例）
type AgentEntry struct {
	AgentID      string          `json:"agentId"`
	Card         *a2a.AgentCard  `json:"card"`
	Revision     int64           `json:"revision"`
	Instances    []InstanceInfo  `json:"instances"`
	Capabilities []string        `json:"capabilities"`
	Version      string          `json:"version"`
	Status       string          `json:"status"`  // online | partial | offline
}

// InstanceInfo 实例信息摘要
type InstanceInfo struct {
	InstanceID string    `json:"instanceId"`
	Subject    string    `json:"subject"`    // 实例直连 Subject
	StartedAt  time.Time `json:"startedAt"`
}

// AgentFilter 搜索过滤条件
type AgentFilter struct {
	Capability string   // 按能力过滤
	Version    string   // 按版本过滤
	AgentID    string   // 按 Agent ID 过滤
	Tags       []string // 按标签过滤
}

// CachedEntry 本地缓存条目
type CachedEntry struct {
	Card      *a2a.AgentCard
	Revision  int64
	Instances []InstanceInfo
	UpdatedAt time.Time
}


// ========== 协议信封 (pkg/envelope/envelope.go) ==========

// EnvelopeMeta 请求传输级元信息（不含 A2A 业务语义）
type EnvelopeMeta struct {
	MsgID         string            // 消息唯一 ID
	ContentType   string            // 消息体编码格式
	TaskID        string            // 关联 Task ID（可选）
	CorrelationID string            // 关联请求 ID（可选）
	Headers       map[string]string // 扩展头
}

// ResponseMeta 响应传输级元信息
type ResponseMeta struct {
	MsgID         string            // 消息唯一 ID
	CorrelationID string            // 关联请求 ID
	ContentType   string            // 消息体编码格式
	Error         string            // 传输级错误（非 A2A 错误）
	Headers       map[string]string // 扩展头
}

// EventMeta 流事件传输级元信息
type EventMeta struct {
	MsgID         string            // 事件消息 ID
	CorrelationID string            // 关联请求 ID
	ContentType   string            // 消息体编码格式
}

// NewRequestMeta 从 NATS Headers 解析请求信封
func NewRequestMeta(headers map[string]string) *EnvelopeMeta

// NewResponseMeta 从 NATS Headers 解析响应信封
func NewResponseMeta(headers map[string]string) *ResponseMeta

// NewEventMeta 从 NATS Headers 解析事件信封
func NewEventMeta(headers map[string]string) *EventMeta

// ToHeaders 系列方法：将信封转换为 NATS Header map


// ========== 编解码器 (pkg/codec/codec.go) ==========

// Codec 定义了序列化/反序列化接口
type Codec interface {
	Marshal(v any) ([]byte, error)
	Unmarshal(data []byte, v any) error
	ContentType() string
}


// ========== 主题工具 (pkg/a2anats/subject.go) ==========

// SubjectBuilder 构建和解析 NATS 主题
type SubjectBuilder struct {
	agentID    string
	instanceID string
	capability string
}

// NewSubjectBuilder 创建 SubjectBuilder
func NewSubjectBuilder(capability, agentID string) *SubjectBuilder

// WithInstanceID 设置实例 ID（用于构建实例级和心跳主题）
func (b *SubjectBuilder) WithInstanceID(instanceID string) *SubjectBuilder

// GeneralSubject 构建通用入口 Subject
// a2a.<capability>.<agentId>
func (b *SubjectBuilder) GeneralSubject() string

// InstanceSubject 构建实例直连 Subject
// a2a.<capability>.<agentId>.instances.<instanceId>
func (b *SubjectBuilder) InstanceSubject() string

// HeartbeatSubject 构建心跳 Subject
// a2a.<capability>.<agentId>.hb.<instanceId>
func (b *SubjectBuilder) HeartbeatSubject() string

// TaskEventSubject 构建 Task 事件主题（独立函数）
// a2a.<capability>.<agentId>.tasks.<taskId>
func TaskEventSubject(capability, agentID, taskID string) string

// NotificationSubject 构建 Push Notification 通知主题（独立函数）
// a2a.notify.<agentId>
func NotificationSubject(agentID string) string

// ParseAgentSubject 解析 Agent 主题，提取各组件
func ParseAgentSubject(subject string) (capability, agentID string, err error)

// MatchCapability 检查主题是否匹配指定能力
func MatchCapability(subject, capability string) bool

// SubjectForCapability 返回匹配指定能力的通配符主题
func SubjectForCapability(capability string) string  // a2a.<capability>.*

// HeartbeatWildcard 返回指定 Agent 在所有能力下的心跳通配符
func HeartbeatWildcard(agentID string) string  // a2a.*.<agentID>.hb.>

// AllHeartbeatsWildcard 返回所有 Agent 所有能力的心跳通配符
func AllHeartbeatsWildcard() string  // a2a.*.*.hb.>
```

### 8.3 配置选项

```go
// ========== 客户端配置 (pkg/natsclient/options.go) ==========

type ClientOptions struct {
	Codec          codec.Codec
	RequestTimeout time.Duration  // 默认 30s
	StreamTimeout  time.Duration  // 默认 5min
	Registry       *registry.Repository   // 可选，用于服务发现
	LocalRegistry  *registry.LocalRegistry // 可选，本地缓存

	// NATS 连接配置（用于 lazy init）
	NATSURL   string
	NATSCreds string
	NATSUser  string
	NATSPass  string
	NATSConn  *nats.Conn        // 已有连接（优先使用）
	NATSName  string            // 连接名称
	NATSErrorHandler func(err error, subject, queue string) // 异步错误处理
}

func WithCodec(c codec.Codec) Option
func WithRequestTimeout(d time.Duration) Option
func WithStreamTimeout(d time.Duration) Option
func WithRegistry(repo *registry.Repository) Option
func WithLocalRegistry(lr *registry.LocalRegistry) Option
func WithNATSURL(url string) Option
func WithNATSCreds(path string) Option
func WithNATSUserInfo(user, pass string) Option
func WithNATSConnection(conn *nats.Conn) Option
func WithNATSName(name string) Option
func WithNATSErrorHandler(h func(err error, subject, queue string)) Option


// ========== 服务端配置 (pkg/natsserver/options.go) ==========

type ServerOptions struct {
	AgentID            string
	InstanceID         string          // 可选，不指定则自动生成
	Version            string
	Capabilities       []string
	HeartbeatInterval  time.Duration   // 默认 25s（心跳发布间隔）
	Codec              codec.Codec
	Registry           *registry.Repository

	// NATS 连接配置（可选）
	NATSURL   string
	NATSCreds string
	NATSUser  string
	NATSPass  string
	NATSConn  *nats.Conn    // 已有连接（优先使用）
}

func WithAgentID(id string) ServerOption
func WithInstanceID(id string) ServerOption
func WithVersion(ver string) ServerOption
func WithCapabilities(caps ...string) ServerOption
func WithHeartbeatInterval(d time.Duration) ServerOption
func WithCodec(c codec.Codec) ServerOption
func WithRegistry(repo *registry.Repository) ServerOption
func WithNATSURL(url string) ServerOption
func WithNATSCredentials(path string) ServerOption
func WithNATSUserInfo(user, pass string) ServerOption
func WithNATSConn(conn *nats.Conn) ServerOption


// ========== PushSubscriber 配置 (pkg/natsclient/pushsubscriber.go) ==========

type pushSubscriberOptions struct {
	agentID      string
	errHandler   func(error)
	drainTimeout time.Duration
	natsURL      string
	natsCreds    string
	natsUser     string
	natsPass     string
	natsConn     *nats.Conn
}

func WithPushAgentID(id string) PushSubscriberOption
func WithPushErrorHandler(h func(error)) PushSubscriberOption
func WithPushDrainTimeout(d time.Duration) PushSubscriberOption
func WithPushNATSURL(url string) PushSubscriberOption
func WithPushNATSCreds(path string) PushSubscriberOption
func WithPushNATSUserInfo(user, pass string) PushSubscriberOption
func WithNATSConn(conn *nats.Conn) PushSubscriberOption


// ========== Repository 配置 (pkg/registry/types.go) ==========

type RepositoryOptions struct {
	StreamName        string        // 默认 "A2A_REGISTRY"
	MaxAge            time.Duration // 默认 90s（心跳最大存活时间）
	HeartbeatInterval time.Duration // 默认 25s（实例心跳间隔）
	Codec             Codec
}

func WithStreamName(name string) RepositoryOption
func WithMaxAge(d time.Duration) RepositoryOption
func WithHeartbeatInterval(d time.Duration) RepositoryOption
func WithCodec(c Codec) RepositoryOption
```

---

## 9. 安全模型

### 9.1 NATS 安全

| 层级 | 机制 | 说明 |
|------|------|------|
| 传输层 | NATS TLS | 所有连接强制 TLS 1.3 |
| 认证 | NATS JWT/Auth Callback | Agent/Client 使用独立凭证 |
| 授权 | NATS 权限声明 | 限制每个身份可 pub/sub 的 Subject 范围 |

### 9.2 Subject 级权限控制

# Agent Server 实例权限
```
pub:   a2a.*.*.hb.<instanceId>      # 发布心跳（每能力一条）
pub:   a2a.*.*.tasks.>              # 发布 Task 事件（归属 Agent 域下）
pub:   _INBOX.>                     # 向 Inbox 回复
sub:   a2a.<cap>.<agentId>          # 通用入口（Queue Group）
sub:   a2a.<cap>.<agentId>.instances.<instanceId>  # 自己的实例直连 Subject
```

# Client 权限
```
pub:   a2a.<cap>.<agentId>                          # 通用入口
pub:   a2a.<cap>.<agentId>.instances.<instanceId>   # 实例直连
sub:   _INBOX.>                   # 接收 Inbox 事件
sub:   a2a.*.*.hb.>               # 发现 Agent 心跳
sub:   a2a.*.*.tasks.>            # 订阅 Task 事件（归属 Agent 域下）
sub:   a2a.notify.<agentId>       # 订阅自己的 Push Notification 通知主题
sub:   $JS.A2A_REGISTRY.CONSUMER.> # JetStream Consumer 访问（仅 Ephemeral）
```

# JetStream Stream 管理权限（Repository 服务/运维用）
```
pub/sub: $JS.A2A_REGISTRY.>      # Stream 管理（创建、监控）
pub:   a2a.*.*.hb.>               # 全局心跳管理（可选，仅监控工具）
```
### 9.3 A2A 安全

标准 A2A 安全机制（`SecuritySchemes` 等）在 NATS Transport 中以如下方式映射：

| A2A 安全机制 | NATS 映射 |
|-------------|-----------|
 | `SecuritySchemes` | NATS JWT Claim 中的 AppMetadata |
| Agent Card 签名 (JWS) | Agent Card 作为 Stream 消息体存储，保留签名 |

---

## 10. API 参考

### 10.1 快速开始

**服务端（Agent）**：

```go
package main

import (
    "github.com/a2aproject/a2a-go/v2/a2asrv"
    "github.com/IchiroFan/a2a-nats/pkg/natsserver"
    "github.com/IchiroFan/a2a-nats/pkg/natsrepo"
)

func main() {
    // 1. 创建 Repository（连接 + Stream 一步到位）
    repo, _ := natsrepo.New(&natsrepo.Config{
        NATSURL:           "nats://localhost:4222",
        StreamName:        "A2A_REGISTRY",
        MaxAge:            90 * time.Second,
        HeartbeatInterval: 25 * time.Second,
    })
    defer repo.Close()

    // 2. 创建 A2A 请求处理器
    handler := a2asrv.NewHandler(executor)

    // 3. 创建 NATS Server（连接通过 ServerOption 自动创建）
    server, _ := natsserver.NewServer(handler,
        natsserver.WithAgentID("customer-support"),
        natsserver.WithInstanceID("i-abc123"),     // 可选，不指定则自动生成
        natsserver.WithVersion("v0_1_1"),
        natsserver.WithCapabilities("mail", "calendar"),
        natsserver.WithNATSURL("nats://localhost:4222"),
        natsserver.WithRegistry(repo.Repository),
    )
    defer server.Shutdown(context.Background())

    // 4. 启动（阻塞）
    server.Serve(context.Background())
}
```

**客户端**：

```go
package main

import (
    "github.com/a2aproject/a2a-go/v2/a2a"
    "github.com/a2aproject/a2a-go/v2/a2aclient"
    "github.com/IchiroFan/a2a-nats/pkg/natsclient"
    "github.com/IchiroFan/a2a-nats/pkg/natsrepo"
)

func main() {
    // 1. 创建 Repository（连接 + Stream 一步到位）
    repo, _ := natsrepo.New(&natsrepo.Config{
        NATSURL: "nats://localhost:4222",
    })
    defer repo.Close()

    // 2. 搜索 Agent（通过 Consumer Fetch）
    agents, _ := repo.Search(context.Background(), natsrepo.AgentFilter{
        Capability: "mail",
    })

    // 3. 从 Agent Card 创建 A2A Client
    card := agents[0].Card
    client, _ := a2aclient.NewFromCard(ctx, card,
        a2aclient.WithNATSTransport(nil,   // nil 连接 → 从 AgentCard URL 解析
            natsclient.WithRegistry(repo.Repository),
        ),
    )

    // 4. 使用 a2aclient 发送消息
    result, _ := client.SendMessage(ctx, &a2a.SendMessageRequest{
        Message: a2a.Message{
            Role:  a2a.RoleUser,
            Parts: []a2a.Part{{Text: "Hello Agent!"}},
        },
    })

    // 5. 使用 Transport 直接操作（流式）
    transport := natsclient.NewTransport(repo.Conn(),
        natsclient.WithRegistry(repo.Repository),
    )
    defer transport.Destroy()
    for event, err := range transport.SendStreamingMessage(ctx, req) {
        // 处理事件流
    }
}
```
```go
// 列出所有在线 Agent 及其实例
agents, _ := repo.List(ctx)
for _, a := range agents {
    fmt.Printf("%s | %s | %d instances | %s | %v\n",
        a.AgentID, a.Status, len(a.Instances), a.Version, a.Capabilities)
}

// 定期监控 Agent 状态（通过 Consumer Fetch）
sub, _ := repo.Heartbeats(ctx, "mail")
go func() {
    for {
        msgs, _ := sub.Fetch(100, nats.MaxWait(30*time.Second))
        for _, msg := range msgs {
            // 解析心跳，检测实例上线/下线/Card 更新
            msg.Ack()
        }
    }
}()

// Agent Server 侧手动触发心跳刷新
server.Refresh(ctx)
```

---

## 11. 实现路线图

### 阶段一：基础通信（MVP）— 单实例

**目标**：实现 NATS Transport 核心通信通道，支持同步和流式通信，单实例模式。

- [x] 协议信封（Envelope）定义与实现
- [x] 编解码器（JSON）
- [x] NATS 主题构建与解析工具（含通用入口 + 实例级 Subject + 心跳 Subject）
- [x] `Transport` 客户端实现（同步操作：SendMessage, GetTask, ListTasks, CancelTask）
- [x] `Server` 服务端实现（基础消息分发，Queue Group 订阅通用入口 + 实例直连 Subject）
- [x] **A2A_REGISTRY Stream 创建配置**（MaxAge=90s, MaxMsgsPerSubject=1）
- [x] **Agent 注册与心跳发布**（每能力 Publish 心跳到 Stream）
- [x] **Client 端 Consumer Fetch 发现在线实例**
- [x] Inbox 机制 + SendStreamingMessage 基础流式通信（通过 msg.Reply）
- [x] SubscribeToTask 事件订阅（通过 Request/Reply + Inbox 流式返回事件）
- [x] X-Task-Instance Header 实现实例亲和性绑定

**验证标准**：
```
✅ Client → NATS Request → Agent Server → NATS Reply → Client 通信闭环
✅ Agent 心跳发布后 Client 可通过 Consumer Fetch 查询到（含实例列表）
✅ 单 Agent 单 Client 的消息发送与接收
✅ Client 通过 SendStreamingMessage 接收实时 Task 事件
✅ SendStreamingMessage 响应中携带 X-Task-Instance Header
✅ 流中断时明确错误信息
✅ 客户端缓存含实例列表，定时 Fetch 更新
```

### 阶段二：多实例 + 健康监测

**目标**：实现完整的多实例支持、基于心跳 MaxAge 的健康监测。

- [x] 心跳循环（每 25s 每能力发布一条心跳到 Stream）
- [x] Client 端定时 Fetch 对比检测（心跳消失 → 实例离线，新心跳 → 实例上线）
- [x] 多能力心跳（Agent 每能力发布独立心跳）
- [x] Push Notification CRUD 转发到 A2A Server（NATS Transport 仅代理传递）
- [x] 本地缓存实例信息扩展（CachedEntry.Instances, Revision）
- [x] **NatsPushSender 服务端推送通知发送**（pkg/natsserver/pushsender.go）
- [x] **PushSubscriber 客户端推送通知订阅**（pkg/natsclient/pushsubscriber.go）
- [x] **PushSubscriber.DrainNotifications 按 Task 聚合事件消费**
- [x] **NewNATSConn 便捷创建 NATS 连接**（pkg/natsclient/natsconn.go）
- [x] **NewTransportFactory / WithNATSTransport 与 a2aclient 集成**
- [x] **natsrepo 便捷包装：连接生命周期管理的 Repository**
- [x] **NATS 连接参数内聚到 ClientOptions / ServerOptions**（支持 URL/Creds/UserInfo）

**验证标准**：
```
✅ Push Notification CRUD 转发到 A2A Server，NATS Transport 仅代理传递
✅ 一个实例崩溃后不影响其他实例的健康状态（心跳互不影响）
✅ 所有实例心跳消失后 Client 正确将 Agent 标记为离线
✅ Push Notification 通过 NATS Pub/Sub 投递，客户端订阅 `a2a.notify.<agentId>`
✅ 客户端缓存通过定时 Fetch 增量更新
```

### 阶段四：搜索与高级发现

**目标**：完善 Agent Repository 的搜索能力。

- [ ] 按能力（Skill）搜索（通过心跳 Subject 特征匹配）
- [ ] 按版本搜索
- [ ] 按状态过滤
- [ ] 高级查询（标签过滤）
- [ ] Agent Card Revision 检测与传播

**验证标准**：
```
✅ Search({Capability: "mail"}) 返回所有在线邮件 Agent 及其实例数
✅ Search({Version: "v0_1_1"}) 返回指定版本的 Agent
✅ 多能力 Agent 在各自能力的搜索结果中出现
✅ Agent Card Revision 变更后客户端缓存正确刷新
```

### 阶段五：生产化

**目标**：性能优化、安全加固、可观测性。

- [x] Protobuf 编解码器
- [ ] NATS 权限模型集成（实例级 Subject 粒度的权限控制 + JetStream Consumer 权限）
- [ ] 负载测试与性能调优（1000+ Agent 注册发现，10000+ msg/s）
- [ ] 文档与示例

**验证标准**：
```
✅ 1000+ Agent 注册与发现
✅ 消息吞吐量 > 10000 msg/s
✅ NATS 权限正确限制每个实例只可 pub/sub 自己的 Subject 和心跳
```
---

## 附录 A：主题设计示例

| Agent | Capability | Version | Agent ID | 通用入口（Queue Group） | 实例直连 |
|-------|-----------|---------|----------|------------------------|----------|
| 邮件助手（单实例） | mail | v0.1.1 | mail-agent-01 | `a2a.mail.mail-agent-01` | `a2a.mail.mail-agent-01.instances.<instanceId>` |
| 日历助手（单实例） | calendar | v1.0.0 | cal-prod-02 | `a2a.calendar.cal-prod-02` | `a2a.calendar.cal-prod-02.instances.<instanceId>` |
| 客服助手（3 实例） | customer-support | v0_1_1 | cs-prod | `a2a.customer-support.cs-prod` | `a2a.customer-support.cs-prod.instances.i-abc`<br/>`a2a.customer-support.cs-prod.instances.i-def`<br/>`a2a.customer-support.cs-prod.instances.i-ghi` |
| 全能助手（多能力、2 实例） | mail, calendar, search | v0.5.0 | all-in-one-01 | `a2a.mail.all-in-one-01`<br/>`a2a.calendar.all-in-one-01`<br/>`a2a.search.all-in-one-01` | `a2a.mail.all-in-one-01.instances.i-xyz`<br/>`a2a.calendar.all-in-one-01.instances.i-xyz`<br/>... |

## 附录 B：文档修订记录

| 版本 | 日期 | 修订内容 |
|------|------|----------|
| v1.0 | 2026-06-15 | 初始版本：单实例设计，`agents/<agentId>` 存储模型 |
| **v2.0** | **2026-06-15** | **多实例重构：**<br/>1. KV 存储改为 `agents/<agentId>/<instanceId>` 实例级条目<br/>2. Topic 增加 `instances.<instanceId>` 实例直连命名空间<br/>3. Agent Card URL 增加 `extensions.natsInstanceURLs` 双模式路由<br/>4. TaskState 增加 CAS + 心跳机制，支持实例崩溃后 Task 接管<br/>5. Push Config 迁移到共享 KV Store (`pushconfigs/<taskId>`) <br/>6. 健康监测从 Agents 级改为实例级 TTL 聚合<br/>7. 客户端缓存扩展为 `CachedEntry.Instances + Revision`<br/>8. 新增 Agent Card Revision 版本检测<br/>9. 新增 JetStream 背压策略（MaxMsgsPerSubject, DiscardNew）<br/>10. 路线图重新划分为 5 个阶段 |
| **v2.1** | **2026-06-16** | **架构修正（上轮）：**<br/>1. Task 事件主题改为 `a2a.<cap>.<agentId>.tasks.<taskId>`（归属 Agent 域下）<br/>2. 信封去除 A2A 专有类型（OperationType/EventType/StatusType），仅保留传输级元信息<br/>3. Push Notification 改为 A2A 层 WebHook 机制，NATS Transport 不存储 Push Config |
| **v2.2** | **2026-06-16** | **移除 Transport 层的 Task 状态管理：**<br/>1. KV Store 中去掉 `[Task State]` 域（`tasks/<taskId>`），Transport 不存储 Task 状态<br/>2. 删除 §6.8 Task 所有权管理（CAS + 心跳），Task 所有权归应用层负责<br/>3. 删除 `TaskManager` 类型，`Server` 中去掉 `taskManager` 字段<br/>4. `ServerOptions` 中去掉 `TaskHeartbeatInterval`/`TaskHeartbeatTimeout`/`WithTaskHeartbeat`<br/>5. §8 故障恢复去除 CAS 接管引用，恢复逻辑仅保留 Transport 提供的事件订阅机制<br/>6. §8.1/§8.2 增加说明：Task 状态机由 A2A 定义，Transport 仅提供事件投递基础设施<br/>7. 路线图阶段二去除 Task 状态管理条目，聚焦多实例健康监测 |
| **v3.0** | **2026-06-17** | **Stream 注册与心跳发布：**<br/>1. Agent 注册从 KV Store 迁移到 JetStream Stream（`A2A_REGISTRY`, MaxAge=90s, MaxMsgsPerSubject=1）<br/>2. 新增心跳主题 `a2a.<cap>.<agentId>.hb.<instanceId>`（每能力独立发布）<br/>3. 发现方式从 `KV Get/ListKeys` 改为 `Consumer Fetch`（Ephemeral, DeliverAll）<br/>4. 健康监测从 TTL+Watcher 改为 MaxAge+Client 定时 Fetch 对比检测<br/>5. 移除 Watcher/EventStream（`a2a.registry.event`），简化架构<br/>6. 移除 `LoadInfo` 结构体（未实际使用）<br/>7. 接口变更：`Repository.kv` → `js`+`stream`，`WithKVBucket` → `WithStreamName`<br/>8. 权限模型更新：增加心跳 pub/sub，移除 KV Store 权限<br/>9. 信封简化：去掉 `Nats-Stream-Inbox` Header 和 `StreamInbox` 字段（使用 msg.Reply）<br/>10. 移除 A2A 绑定层类型（`A2ARequest`/`A2AResponse`/`A2AError`），Transport 仅透传 `[]byte` |
| **v3.1** | **2026-06-18** | **Push Notification 改为 NATS Pub/Sub 通知：**<br/>1. 移除 HTTP POST WebHook 投递方式，改用 NATS Pub/Sub<br/>2. 新增通知主题 `a2a.notify.<agentId>`，客户端订阅自身 AgentID 接收通知<br/>3. A2A Server 通过 NATS 向通知主题发布消息，不再依赖 HTTP Callback<br/>4. 移除 §10.3 Push Auth (Basic/Bearer) 映射（不再需要 HTTP 认证）<br/>5. §8 事件投递模型：移除 Push Consumer，增加通知主题 Pub/Sub<br/>6. §12 路线图：更新 Push Notification 相关条目 |
| v3.3 | **2026-06-22** | **设计与实现一致性同步：**<br/>1. §2.2 类图更新：Transport/Server/Repository 字段对齐实际代码，新增 PushSubscriber、NatsPushSender、natsrepo<br/>2. §4 信封补充 Nats-Error/Nats-Operation/Nats-Stream-Done/X-Task-Instance Header<br/>3. §8.1 包结构更新：新增 natsrepo、natsconn.go、pushsubscriber.go、pushsender.go，移除不存在文件<br/>4. §8.2 接口定义全面更新：Transport 字段与签名、Server 无 conn 参数签名、SubjectBuilder 方法名、新增 PushSubscriber/NatsPushSender/natsrepo<br/>5. §8.3 配置选项更新：ClientOptions/ServerOptions 增加 NATS 连接参数<br/>6. §10 快速开始示例更新：使用 natsrepo 和 NewServer 无 conn 参数的新 API<br/>7. §11 路线图增加近期完成项 |
AAAA
| 资源 | 链接 |
|------|------|
| A2A 协议规范 | https://a2a-protocol.org/latest/specification/ |
| A2A Go SDK | https://github.com/a2aproject/a2a-go |
| NATS Go 客户端 | https://github.com/nats-io/nats.go |
| NATS JetStream | https://docs.nats.io/nats-concepts/jetstream |
| NATS JetStream KV | https://docs.nats.io/nats-concepts/jetstream/key-value-store |
| NATS Subject 最佳实践 | https://docs.nats.io/nats-concepts/subjects |
| NATS Queue Group | https://docs.nats.io/nats-concepts/queue_groups |
