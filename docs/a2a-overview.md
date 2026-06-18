# A2A (Agent2Agent) 协议与 Go SDK 总结文档

> 用于 **a2a-nats** 项目的技术基础
> 整理日期：2026年6月

---

## 第一部分：A2A 协议概述

### 1.1 什么是 A2A

**Agent2Agent (A2A)** 是 Google 设计、在 Linux Foundation 下开源的应用层协议，旨在实现**不同框架、不同厂商构建的 AI Agent 之间直接通信与协作**。

**核心理念**：让 Agent 作为"对等体"相互协作，而不是作为"工具"被调用。A2A 不要求 Agent 暴露内部状态、记忆或工具实现——保持"黑盒"执行。

### 1.2 设计目标

| 目标 | 说明 |
|------|------|
| **互操作性** | 弥合不同 Agent 系统间的通信鸿沟 |
| **协作** | 支持任务委派、上下文交换、复杂请求协同处理 |
| **发现** | Agent 通过 Agent Card 动态发现彼此能力 |
| **灵活性** | 支持同步请求/响应、流式推送、异步 WebHook 通知 |
| **安全性** | 基于标准 Web 安全实践的企业级安全模式 |
| **异步优先** | 原生支持长时间运行的任务和人机交互场景 |

### 1.3 指导原则

- **简单**：复用现有标准（HTTP、JSON-RPC 2.0、SSE）
- **企业就绪**：认证、授权、安全、隐私、追踪、监控
- **异步优先**：设计用于长时间运行的任务和人工介入
- **模态无关**：支持文本、文件、结构化数据、内嵌 UI 等
- **不透明执行**：Agent 基于声明的能力和交换的信息协作，无需共享内部状态

---

## 第二部分：核心概念与术语

### 2.1 关键角色

| 角色 | 说明 |
|------|------|
| **A2A Client** | 发起请求的应用程序或 Agent |
| **A2A Server (Remote Agent)** | 暴露 A2A 兼容端点的 Agent，处理任务并提供响应 |

### 2.2 核心对象

| 对象 | 说明 |
|------|------|
| **Agent Card** | Agent 的元数据描述：身份、能力、技能、端点、认证要求 — 位于 `/.well-known/agent-card.json` |
| **Task** | A2A 管理的基本工作单元，唯一 ID 标识，有状态生命周期 |
| **Message** | Client 与 Agent 之间的通信轮次，含 `role`（user/agent）和 `Parts` |
| **Part** | Message 或 Artifact 中最小的内容单元（文本、文件引用、结构化数据） |
| **Artifact** | Agent 执行任务产生的输出（文档、图片、结构化数据） |
| **Streaming** | 任务状态变化的实时增量更新 |
| **Push Notification** | 通过 WebHook 异步推送任务更新 |
| **Context** | 可选标识符，用于逻辑分组相关 Task 和 Message |
| **Extension** | 扩展机制，提供核心规范外的额外功能 |

### 2.3 任务状态 (TaskState)

```
TASK_STATE_SUBMITTED → TASK_STATE_WORKING → TASK_STATE_COMPLETED
                                         ↘ → TASK_STATE_FAILED
                                         ↘ → TASK_STATE_CANCELED
                                         ↘ → TASK_STATE_REJECTED
                                         ↘ → TASK_STATE_INPUT_REQUIRED
                                         ↘ → TASK_STATE_AUTH_REQUIRED
```

- **终端状态**：`COMPLETED`, `FAILED`, `CANCELED`, `REJECTED`
- **中断状态**：`INPUT_REQUIRED`（等待更多输入）、`AUTH_REQUIRED`（需要授权）

---

## 第三部分：协议三层架构

```
┌──────────────────────────────────────────────┐
│  Layer 1: 规范数据模型 (Canonical Data Model) │
│  Task, Message, Part, Artifact, AgentCard... │
├──────────────────────────────────────────────┤
│  Layer 2: 抽象操作 (Abstract Operations)      │
│  SendMessage, GetTask, ListTasks, Cancel...  │
├──────────────────────────────────────────────┤
│  Layer 3: 协议绑定 (Protocol Bindings)        │
│  JSON-RPC │ gRPC │ HTTP/REST │ 自定义绑定     │
└──────────────────────────────────────────────┘
```

### 3.1 数据模型 (Layer 1)

规范定义在 `specification/a2a.proto`，所有绑定必须提供功能等价的表示。

**Task**：核心工作单元
```
Task {
  id: TaskID
  contextId: string
  status: TaskStatus { state: TaskState, timestamp, message? }
  artifacts: Artifact[]
  history: Message[]
  metadata: map<string, any>
}
```

**Message**：通信单元
```
Message {
  messageId: string
  taskId?: string       // 关联已存在的任务
  contextId?: string    // 上下文分组
  role: ROLE_USER | ROLE_AGENT
  parts: Part[]
  metadata: map<string, any>
}
```

**Part**：内容单元（四种类型）
- `Text` — 纯文本
- `Raw` — 原始二进制（base64 编码）
- `Data` — 结构化 JSON 数据
- `URL` — 文件 URL 引用

**Agent Card**：Agent 能力声明
```json
{
  "name": "Agent 名称",
  "description": "...",
  "supportedInterfaces": [{ "url": "...", "protocolBinding": "...", "protocolVersion": "..." }],
  "capabilities": { "streaming": true, "pushNotifications": true },
  "securitySchemes": { ... },
  "skills": [{ "id": "...", "name": "...", "description": "...", "tags": [...], "examples": [...] }]
}
```

### 3.2 抽象操作 (Layer 2)

| 操作 | 描述 |
|------|------|
| **SendMessage** | 发送消息给 Agent，返回 Task 或直接响应 Message |
| **SendStreamingMessage** | 发送消息并通过 SSE 接收实时流更新 |
| **GetTask** | 获取 Task 的当前状态和结果 |
| **ListTasks** | 列出 Task，支持过滤和分页 |
| **CancelTask** | 取消正在运行的 Task |
| **SubscribeToTask** | 订阅 Task 的实时更新流 |
| **Push Notification CRUD** | 创建/获取/列出/删除推送通知配置 |
| **GetExtendedAgentCard** | 获取认证后的扩展 Agent Card |

### 3.3 协议绑定 (Layer 3) — 方法映射

| 功能 | JSON-RPC | gRPC | REST |
|------|----------|------|------|
| SendMessage | `SendMessage` | `SendMessage` | `POST /message:send` |
| SendStreamingMessage | `SendStreamingMessage` | `SendStreamingMessage` | `POST /message:stream` |
| GetTask | `GetTask` | `GetTask` | `GET /tasks/{id}` |
| ListTasks | `ListTasks` | `ListTasks` | `GET /tasks` |
| CancelTask | `CancelTask` | `CancelTask` | `POST /tasks/{id}:cancel` |
| SubscribeToTask | `SubscribeToTask` | `SubscribeToTask` | `POST /tasks/{id}:subscribe` |
| CreatePushConfig | `CreateTaskPushNotificationConfig` | `CreateTaskPushNotificationConfig` | `POST /tasks/{id}/pushNotificationConfigs` |

### 3.4 三种更新机制

| 机制 | 延迟 | 复杂度 | 适用场景 |
|------|------|--------|----------|
| **Polling** (GetTask) | 高 | 低 | 简单集成、防火墙限制环境 |
| **Streaming** (SSE) | 低 | 中 | 实时交互、进度监控 |
| **Push Notification** (WebHook) | 中 | 高 | 服务间集成、长时间运行任务 |

---

## 第四部分：Go SDK (a2a-go) 详解

### 4.1 概述

- **仓库**：`github.com/a2aproject/a2a-go/v2`
- **Go 版本**：≥ 1.25.0（v2.x）
- **包结构**：

```
a2a-go/v2/
├── a2a/                    # 核心类型和常量（协议无关）
├── a2aclient/              # 客户端 SDK（传输无关）
│   └── agentcard/          # Agent Card 解析器
├── a2asrv/                 # 服务端 SDK（传输无关）
├── a2agrpc/                # gRPC 协议绑定
├── errordetails/           # 错误详情类型
├── cmd/a2a/                # CLI 工具
└── examples/               # 示例
```

### 4.2 核心类型 (`a2a` 包)

```go
// --- 核心数据类型 ---
type Task struct {
    ID        TaskID
    ContextID string
    Status    TaskStatus
    Artifacts []*Artifact
    History   []Message
    Metadata  map[string]any
}

type Message struct {
    ID        string        // messageId
    TaskID    string
    ContextID string
    Role      MessageRole   // ROLE_USER / ROLE_AGENT
    Parts     []Part
    Metadata  map[string]any
}

type Part struct {
    Content  PartContent    // Text | Raw | Data | URL
    Filename string
    MediaType string
    Metadata map[string]any
}

type Artifact struct {
    ID        ArtifactID
    Name      string
    Parts     []Part
    Metadata  map[string]any
}

// --- 辅助类型 ---
type TaskState int           // 含 Terminal() 方法判断终端状态
type MessageRole int         // ROLE_USER / ROLE_AGENT

// --- 请求/响应类型 ---
type SendMessageRequest struct {
    Message     Message
    Config      SendMessageConfig
    Metadata    map[string]any
}

type SendMessageResult struct {  // union: Task 或 Message
    Task    *Task
    Message *Message
}

type GetTaskRequest struct { ... }
type ListTasksRequest struct { ... }
type CancelTaskRequest struct { ... }
type SubscribeToTaskRequest struct { ... }
type Event struct { ... }       // 流事件 union

// --- Agent 发现 ---
type AgentCard struct {
    Name               string
    Description        string
    URL                string
    Provider           AgentProvider
    Version            string
    DocumentationURL   string
    IconURL            string
    SupportedInterfaces []AgentInterface
    Capabilities       AgentCapabilities
    SecuritySchemes    NamedSecuritySchemes
    Security           SecurityRequirements
    DefaultInputModes  []string
    DefaultOutputModes []string
    Skills             []AgentSkill
    Signatures         []AgentCardSignature
}

type AgentInterface struct {
    URL             string
    ProtocolBinding string    // JSONRPC / GRPC / HTTP+JSON / 自定义
    ProtocolVersion string
    Tenant          string
}
```

### 4.3 客户端 (`a2aclient` 包)

```go
// --- 创建客户端 ---
// 方式一：从 Agent Card 创建
client, err := a2aclient.NewFromCard(ctx, card, opts...)

// 方式二：从端点列表创建
client, err := a2aclient.NewFromEndpoints(ctx, endpoints, opts...)

// 方式三：通过 Factory 创建
factory := a2aclient.NewFactory(opts...)
client, err := factory.CreateFromCard(ctx, card)

// --- 客户端 API ---
client.SendMessage(ctx, req)              // → SendMessageResult, error
client.SendStreamingMessage(ctx, req)     // → iter.Seq2[Event, error] (Go 1.23+)
client.GetTask(ctx, req)                  // → *Task, error
client.ListTasks(ctx, req)                // → *ListTasksResponse, error
client.CancelTask(ctx, req)               // → *Task, error
client.SubscribeToTask(ctx, req)          // → iter.Seq2[Event, error]
client.CreateTaskPushConfig(ctx, req)     // → *PushConfig, error
client.GetTaskPushConfig(ctx, req)        // → *PushConfig, error
client.ListTaskPushConfigs(ctx, req)      // → []*PushConfig, error
client.DeleteTaskPushConfig(ctx, req)     // → error
client.GetExtendedAgentCard(ctx, req)     // → *AgentCard, error

// --- Transport 接口 ---
type Transport interface {
    GetTask(ctx, params, req) (*Task, error)
    ListTasks(ctx, params, req) (*ListTasksResponse, error)
    CancelTask(ctx, params, req) (*Task, error)
    SendMessage(ctx, params, req) (SendMessageResult, error)
    SendStreamingMessage(ctx, params, req) iter.Seq2[Event, error]
    SubscribeToTask(ctx, params, req) iter.Seq2[Event, error]
    GetTaskPushConfig(ctx, params, req) (*PushConfig, error)
    ListTaskPushConfigs(ctx, params, req) ([]*PushConfig, error)
    CreateTaskPushConfig(ctx, params, req) (*PushConfig, error)
    DeleteTaskPushConfig(ctx, params, req) error
    GetExtendedAgentCard(ctx, params, req) (*AgentCard, error)
}

// --- 常用配置选项 ---
a2aclient.WithConfig(config)    // 设置客户端配置
a2aclient.WithCallInterceptors(interceptors)  // 拦截器中间件
a2aclient.WithJSONRPCTransport(client)  // 使用 JSON-RPC 传输
a2aclient.WithRESTTransport(client)     // 使用 REST 传输

// --- Agent Card 解析 ---
// 方式一：默认解析器
card, err := agentcard.DefaultResolver.Resolve(ctx, baseURL)

// 方式二：自定义 HTTP Client
resolver := agentcard.NewResolver(customHTTPClient)
card, err := resolver.Resolve(ctx, baseURL)
```

### 4.4 服务端 (`a2asrv` 包)

```go
// --- AgentExecutor 接口（业务逻辑）---
type AgentExecutor interface {
    Execute(ctx, execCtx *ExecutorContext)  // 核心执行方法
}

// --- 创建请求处理器 ---
requestHandler := a2asrv.NewHandler(executor, opts...)

// --- 常用选项 ---
a2asrv.WithTaskStore(store)              // 任务存储
a2asrv.WithPushNotifications(store, sender) // 推送通知
a2asrv.WithExtendedAgentCard(card)       // 扩展 Agent Card
a2asrv.WithConcurrencyConfig(config)     // 并发控制
a2asrv.WithCapabilityChecks(capabilities) // 能力校验
a2asrv.WithAgentInactivityTimeout(d)     // 超时控制
a2asrv.WithLogger(logger)               // 日志
a2asrv.WithCallInterceptors(interceptors) // 拦截器

// --- 绑定到传输层 ---
// gRPC
grpcHandler := a2agrpc.NewHandler(requestHandler)
server := grpc.NewServer()
grpcHandler.RegisterWith(server)
server.Serve(listener)

// JSON-RPC
jsonrpcHandler := a2asrv.NewJSONRPCHandler(requestHandler)
http.Handle("/rpc", jsonrpcHandler)

// REST
restHandler := a2asrv.NewRESTHandler(requestHandler)
http.Handle("/", restHandler)
```

### 4.5 传输层支持

| 传输 | 包 | 说明 |
|------|----|------|
| **JSON-RPC** | `a2aclient.NewJSONRPCTransport()` | 标准 JSON-RPC 2.0 over HTTP |
| **REST** | `a2aclient.NewRESTTransport()` | HTTP+JSON/REST 风格 |
| **gRPC** | `a2agrpc` | Protocol Buffers over HTTP/2 |

客户端传输通过 `Transport` 接口抽象，默认支持 JSON-RPC 和 REST。gRPC 需要额外配置。

### 4.6 Go SDK 关键设计特点

1. **传输无关**：`Transport` 接口使底层协议实现可插拔
2. **Go 1.23+ 迭代器**：流式方法返回 `iter.Seq2[Event, error]`，支持 `for range`
3. **拦截器中间件**：`CallInterceptor` 支持 Before/After 切面编程
4. **事件驱动**：`Event` 类型是 Task/Message/StatusUpdate/ArtifactUpdate 的联合体
5. **Agent Card 签名验证**：支持 JWS (RFC 7515) 签名验证
6. **服务参数**：通过 `ServiceParams` 传递 A2A-Version、A2A-Extensions 等

---

## 第五部分：A2A over NATS — 设计思路

### 5.1 为什么用 NATS 作为 A2A 传输层？

| A2A 要求 | NATS 优势 |
|----------|----------|
| 异步消息传递 | 原生 Pub/Sub + Request/Reply |
| 长时间运行任务 | JetStream 持久化 + Exactly-Once 语义 |
| 多 Agent 发现 | 分布式队列 + 通配符订阅 |
| 流式更新 | 连续交付 + 拉取/推送模式 |
| 安全通信 | TLS + JWT 认证 + 授权 |
| 松散耦合 | 主题驱动，无需直连 HTTP |

### 5.2 潜在架构方案

**方案 A：NATS 作为传输通道 (Transport 接口实现)**

实现 `a2aclient.Transport` 和对应的 Server 端 Handler，将 A2A 操作映射为 NATS Subject：

```
SendMessage →  NATS Request("a2a.{agentId}.message.send")
GetTask     →  NATS Request("a2a.{agentId}.task.get")
Streaming   →  NATS Subscription("a2a.{agentId}.task.{id}.events")
```

**方案 B：NATS 作为消息总线 (事件驱动架构)**

利用 NATS JetStream 实现跨 Agent 的事件驱动协作：

```
Agent A ──publish──→ NATS JetStream ──push──→ Agent B
                    └── durable pull ──→ Agent C
```

**方案 C：混合架构**

- 控制面：NATS Request/Reply (同步操作如 GetTask、SendMessage)
- 数据面：NATS JetStream Stream (异步事件、Task 状态变更广播)
- 持久化：JetStream Key-Value Store (Task 状态存储)

### 5.3 关键设计考量

1. **编解码**：A2A 数据模型已有 Proto 定义，可直接用 protobuf 编码通过 NATS 发送
2. **服务发现**：Agent Card 可通过 NATS KV Store 注册和发现
3. **流式通信**：利用 NATS 连续交付模型实现 A2A Streaming
4. **推送通知**：利用 JetStream 的 Push Consumer 实现 WebHook 替代
5. **Task 生命周期管理**：Task 状态变更作为事件发布到 JetStream Stream
6. **多租户**：NATS Subject 命名空间天然支持多租户隔离

---

## 附录：参考链接

| 资源 | URL |
|------|-----|
| A2A 协议规范 | https://a2a-protocol.org/latest/specification/ |
| A2A 协议仓库 | https://github.com/a2aproject/A2A |
| A2A Go SDK | https://github.com/a2aproject/a2a-go |
| Go SDK API 文档 | https://pkg.go.dev/github.com/a2aproject/a2a-go/v2 |
| A2A 协议网站 | https://a2a-protocol.org |
| NATS 官网 | https://nats.io |
| NATS Go 客户端 | https://github.com/nats-io/nats.go |

---

> 本文档为 a2a-nats 项目的技术基础文档，后续将基于此设计具体实现方案。
