# NATS JetStream 架构、功能与设计

> 基于 NATS 官方文档 [docs.nats.io/nats-concepts/jetstream](https://docs.nats.io/nats-concepts/jetstream) 学习归纳。
>
> 版本: 2026-06 | 作者: Zhang Heng

---

## 目录

1. [概述](#1-概述)
2. [核心架构](#2-核心架构)
3. [Streams (流)](#3-streams-流)
4. [Consumers (消费者)](#4-consumers-消费者)
5. [持久化与存储](#5-持久化与存储)
6. [JetStream 核心能力](#6-jetstream-核心能力)
7. [Key/Value Store (键值存储)](#7-keyvalue-store-键值存储)
8. [Object Store (对象存储)](#8-object-store-对象存储)
9. [一致性模型](#9-一致性模型)
10. [集群与复制](#10-集群与复制)
11. [流控制与背压](#11-流控制与背压)
12. [Exactly-Once 语义](#12-exactly-once-语义)
13. [配置参考](#13-配置参考)
14. [设计原则总结](#14-设计原则总结)

---

## 1. 概述

JetStream 是 NATS 内置的持久化引擎。与 NATS Core（即发即消、最多一次投递）不同，JetStream 允许 **NATS Server 捕获消息并在后续按需回放给消费者**，实现**发布者与订阅者在时间上的解耦**。

### 1.1 设计目标

| 目标 | 说明 |
|------|------|
| 易于配置和运维 | 操作简单，可观测性强 |
| 安全 | 与 NATS 2.0 安全模型良好协作 |
| 水平可伸缩 | 高摄入率下仍可扩展 |
| 支持多场景 | 队列、流、KV、对象存储 |
| 自愈 | 自动处理故障恢复 |
| 消息可作为流的一部分 | 按需选择哪些消息进入流 |
| 负载无关 | 不关心 payload 类型 |
| 无第三方依赖 | 纯 Go 实现，内置于 nats-server |

### 1.2 架构概览

```mermaid
graph TB
    P[Producer/Publisher] -->|NATS Subject| JS[JetStream 引擎]
    JS -->|存储| SS[Stream Store]
    JS -->|索引| CI[Consumer Index]
    SS -->|消费| C1[Consumer A]
    SS -->|消费| C2[Consumer B]
    C1 -->|Push/Pull| Sub1[Subscriber 1]
    C2 -->|Push/Pull| Sub2[Subscriber 2]

    subgraph NATS Server
        JS
        SS
        CI
    end

    style JS fill:#4a90d9,color:#fff
    style SS fill:#2ecc71,color:#fff
    style CI fill:#e67e22,color:#fff
```

---

## 2. 核心架构

JetStream 的核心抽象模型将**存储配置**与**消费方式**分离：

```mermaid
classDiagram
    class Stream {
        +String name
        +List~String~ subjects
        +StorageType storage
        +RetentionPolicy retention
        +DiscardPolicy discard
        +int maxMsgs
        +int maxBytes
        +Duration maxAge
        +int replicas
        +List~Source~ sources
        +Mirror mirror
        +StoreMessage(msg)
        +GetMessage(seq)
        +DeleteMessage(seq)
        +Purge()
    }

    class Consumer {
        +String name
        +ConsumerType type
        +AckPolicy ackPolicy
        +DeliverPolicy deliverPolicy
        +ReplayPolicy replayPolicy
        +String filterSubject
        +int maxAckPending
        +int maxDeliver
        +Duration ackWait
        +bool durable
        +DeliverMessage()
        +AckMessage(seq)
        +NackMessage(seq)
    }

    class KeyValueStore {
        +String bucket
        +Put(key, value)
        +Get(key) Value
        +Delete(key)
        +Watch(key) WatchChan
        +History(key) []Value
    }

    class ObjectStore {
        +String bucket
        +Put(name, reader) ObjectInfo
        +Get(name) Reader
        +Delete(name)
    }

    Stream "1" --> "*" Consumer : 拥有
    Stream "1" --> "*" KeyValueStore : 可作为KV
    Stream "1" --> "*" ObjectStore : 可作为对象存储
```

### 2.1 数据流

```mermaid
sequenceDiagram
    participant Pub as Publisher
    participant Server as NATS Server<br/>JetStream 引擎
    participant Store as Stream Store<br/>(File/Memory/Raft)
    participant Consumer as Consumer<br/>(Push/Pull)
    participant Sub as Subscriber

    Pub->>Server: 发布消息 (Publish)
    Server->>Store: 持久化消息
    Store-->>Server: 确认存储 (Ack)
    Server-->>Pub: Publish Ack

    Note over Pub,Sub: 消费阶段

    Sub->>Consumer: 订阅 / 拉取
    Consumer->>Store: 读取消息
    Store-->>Consumer: 返回消息
    Consumer->>Sub: 投递消息
    Sub->>Consumer: Ack / Nack
    Consumer-->>Store: 更新投递状态
```

---

## 3. Streams (流)

Stream 是 JetStream 的核心存储单元。每个 Stream 定义了**如何存储消息**以及**保留的限制**。

### 3.1 Stream 核心概念

```mermaid
graph LR
    subgraph "Stream (流)"
        direction TB
        S1[Subject: orders.*]
        S2[Subject: shipping.*]
        M1[消息 #1] --> M2[消息 #2] --> M3[消息 #3] --> M4[...]
    end

    P1[订单服务] -->|orders.created| S1
    P2[物流服务] -->|shipping.status| S2
    
    C1[Consumer A<br/>过滤: orders.*] -->|消费子集| Stream
    C2[Consumer B<br/>过滤: shipping.*] -->|消费子集| Stream

    style Stream fill:#4a90d9,color:#fff,stroke:#2c3e50
```

### 3.2 Stream 配置选项

| 配置项 | 说明 | 可编辑 |
|--------|------|--------|
| `Name` | Stream 名称（全局唯一） | 否 |
| `Storage` | 存储类型: `File` / `Memory` | 否 |
| `Subjects` | 绑定的 NATS Subjects（支持通配符） | 是 |
| `Replicas` | 副本数（最大 5） | 是 |
| `MaxAge` | 消息最大存活时间 | 是 |
| `MaxBytes` | Stream 最大字节数 | 是 |
| `MaxMsgs` | Stream 最大消息数 | 是 |
| `MaxMsgSize` | 单条消息最大大小 | 是 |
| `MaxConsumers` | 最大 Consumer 数 | 否 |
| `Retention` | 保留策略 | 否 |
| `Discard` | 丢弃策略: `DiscardOld` / `DiscardNew` | 是 |
| `Placement` | 放置标签与集群 | 是 |
| `Mirror` | 镜像源 Stream 配置 | 是 |
| `Sources` | 源 Stream 列表 | 是 |
| `AllowRollup` | 允许汇总覆盖 | 是 |
| `RePublish` | 重新发布到其他 Subject | 是 |
| `Compression` | 磁盘压缩 (`s2`) | 是 |

### 3.3 保留策略 (Retention Policy)

```mermaid
stateDiagram-v2
    [*] --> LimitsPolicy
    [*] --> WorkQueuePolicy
    [*] --> InterestPolicy

    state LimitsPolicy {
        [*] --> CheckLimits
        CheckLimits --> 超过MaxMsgs/MaxBytes/MaxAge: 删除旧消息
        CheckLimits --> 未超限: 保留
    }

    state WorkQueuePolicy {
        [*] --> WaitConsume
        WaitConsume --> 消息被OneShot消费: 删除消息
        WaitConsume --> 超过限制: 按Limit删除
    }

    state InterestPolicy {
        [*] --> InterestCheck
        InterestCheck --> 有Consumer订阅: 保留
        InterestCheck --> 无Consumer订阅: 立即删除
        InterestCheck --> 所有Consumer已Ack: 删除消息
    }
```

| 策略 | 行为 | 典型场景 |
|------|------|---------|
| **LimitsPolicy** (默认) | 基于 `MaxMsgs`/`MaxBytes`/`MaxAge` 等限制删除 | 日志存档、事件流 |
| **WorkQueuePolicy** | 每条消息只能被消费一次(仅允许为队列中的每个Subject创建一个Consumer) | 任务队列 |
| **InterestPolicy** | 仅在有 Consumer 订阅时保留消息，全部 Ack 后删除 | 广播 |

### 3.4 丢弃策略 (Discard Policy)

```mermaid
flowchart LR
    A[新消息到达] --> B{Stream 是否超限?}
    B -->|否| C[接受消息]
    B -->|是| D{DiscardPolicy?}
    D -->|DiscardOld| E[删除最旧消息<br/>为新消息腾出空间]
    D -->|DiscardNew| F[拒绝新消息<br/>返回错误]
    E --> C
```

### 3.5 Stream 限制示意图

```mermaid
graph TB
    subgraph "Stream 容量约束"
        AGE[MaxAge: 7d] -->|超出| DELETE[删除过期消息]
        BYTES[MaxBytes: 1GB] -->|超出| DISCARD[按DiscardPolicy处理]
        MSGS[MaxMsgs: 10000] -->|超出| DISCARD
        SIZE[MaxMsgSize: 1MB] -->|超限| REJECT[拒绝消息]
    end
```

### 3.6 Stream Sources 与 Mirror

```mermaid
graph LR
    subgraph "源集群"
        S1[(Stream A)]
    end
    subgraph "目标集群"
        M1[(Mirror of A)]
        M2[(Mirror of A)]
    end

    S1 ==>|Mirror 异步复制| M1
    S1 ==>|Mirror 异步复制| M2

    subgraph "Sources 聚合"
        SA[(Stream Alpha)]
        SB[(Stream Beta)]
        SC[(Stream Gamma)]
        TARGET[(Target Stream<br/>聚合 Alpha+Beta+Gamma)]
    end
    SA -->|source| TARGET
    SB -->|source| TARGET
    SC -->|source| TARGET
```

| 特性 | Mirror | Sources |
|------|--------|---------|
| 源数量 | 1 个 | 多个 |
| 客户端直接写入 | 不允许 | 允许 |
| 用途 | 灾难恢复 / 跨域复制 | 数据聚合 / 分发 |
| Subject 变换 | 支持 | 支持 |

---

## 4. Consumers (消费者)

Consumer 是一个有状态的 **Stream 视图 (View)**，跟踪消息的投递和确认状态。

### 4.1 Consumer 类型体系

```mermaid
classDiagram
    class Consumer {
        <<interface>>
        +deliver()
        +ack(seq)
        +nack(seq)
    }

    class PushConsumer {
        +String deliverSubject
        +String deliverGroup
        +bool flowControl
        +int rateLimit
    }

    class PullConsumer {
        +int maxWaiting
        +int maxRequestBatch
        +Duration maxRequestExpires
    }

    class OrderedConsumer {
        +bool ephemeral
        +noAck()
    }

    class DurableConsumer {
        +String durableName
        +int inactiveThreshold
    }

    class EphemeralConsumer {
        +bool autoCleanup
    }

    Consumer <|-- PushConsumer
    Consumer <|-- PullConsumer
    PushConsumer <|-- OrderedConsumer
    Consumer <|-- DurableConsumer
    Consumer <|-- EphemeralConsumer
```

### 4.2 投递方式: Push vs Pull

```mermaid
flowchart TB
    subgraph Push消费者
        direction LR
        P1[Consumer] -->|推送消息| P2[Subscriber<br/>订阅deliverSubject]
        P1 -->|Queue Group| P3[Subscriber B]
        P1 -.->|心跳<br/>FlowControl| P2
    end

    subgraph Pull消费者
        direction LR
        C1[Subscriber A] -->|Fetch请求| C2[Consumer]
        C2 -->|返回一批消息| C1
        C3[Subscriber B] -->|Fetch请求| C2
    end

    style Push消费者 fill:#e8f4fd
    style Pull消费者 fill:#f0fdf4
```

| 特性 | Push | Pull |
|------|------|------|
| 消息投递 | 主动推送到指定 Subject | 客户端按需拉取 |
| 流控制 | `MaxAckPending` + FlowControl | 客户端控制拉取频率 |
| 水平扩展 | Queue Group 模式 | 共享同一个 Pull Consumer |
| 使用场景 | 快速回放、有序消费 | 有状态处理、精确控制 |
| **推荐用途** | 简单场景 | **新项目推荐** |

### 4.3 确认策略 (Ack Policy)

| 策略 | 行为 |
|------|------|
| `AckExplicit` | **默认**。每条消息必须单独确认 |
| `AckAll` | 确认到指定 seq 号为止的所有消息 |
| `AckNone` | 无需确认，投递即视为成功 |
| `AckFlowControl` | 基于流控制的确认（NATS 2.14+） |

### 4.4 投递策略 (Deliver Policy)

```mermaid
flowchart LR
    A[Consumer创建] --> B{DeliverPolicy?}
    B -->|DeliverAll| C[从最早消息开始]
    B -->|DeliverLast| D[从最新消息开始]
    B -->|DeliverNew| E[仅消费创建后新消息]
    B -->|DeliverByStartSeq| F[从指定序列号开始]
    B -->|DeliverByStartTime| G[从指定时间开始]
    B -->|DeliverLastPerSubject| H[每个Subject的最后消息]
```

### 4.5 Consumer 生命周期

```mermaid
stateDiagram-v2
    [*] --> Creating: Consumer创建

    Creating --> Active: 创建成功
    Creating --> Failed: 配置错误

    Active --> Delivering: 投递消息
    Delivering --> WaitingAck: 等待确认
    WaitingAck --> Delivering: 收到Ack/Nack
    WaitingAck --> Redeliver: Ack超时
    Redeliver --> Delivering: 重新投递

    Active --> Inactive: 无订阅
    Inactive --> Active: 新订阅绑定
    Inactive --> Deleted: InactiveThreshold超时(ephemeral)
    Active --> Deleted: 显式删除
    
    Delivering --> MaxDeliverReached: 超过最大投递次数
    MaxDeliverReached --> [*]: 发出Advisory通知

    Deleted --> [*]
```

### 4.6 有序消费者 (Ordered Consumer)

有序消费者是一种**简便的默认模式**，适合数据分析和检查：

- 始终为 **ephemeral**（临时）类型
- **无确认机制**（检测到 gap 时重建 Consumer）
- 自动流控制
- 单线程分发
- **无负载均衡**

---

## 5. 持久化与存储

### 5.1 存储类型

| 类型 | 机制 | 持久性 | 性能 | 场景 |
|------|------|--------|------|------|
| `File` (默认) | 文件存储 (Go 自定义存储引擎) | 硬盘持久 | 中 | 生产环境 |
| `Memory` | 内存存储 | 进程内 | 高 | 临时缓存、测试 |

### 5.2 磁盘同步

```mermaid
sequenceDiagram
    participant Pub as 发布者
    participant Server as NATS Server
    participant OS as OS文件系统缓存
    participant Disk as 磁盘

    Pub->>Server: 发布消息
    Server->>Server: 写入文件(flush到OS)
    Server-->>Pub: Ack(默认: 未fsync)
    
    Note over Server,Pub: 默认sync_interval=2分钟
    
    loop 每 sync_interval
        Server->>OS: fsync()
        OS->>Disk: 持久化写入
    end

    Note over Pub,Disk: 如果配置 sync_interval: always
    Server->>OS: 每次写入后立即fsync
    OS->>Disk: 持久化
    Server-->>Pub: Ack(fsync后)
```

| 配置 | `sync_interval` | 数据安全风险 | 性能 |
|------|----------------|-------------|------|
| 默认 | 2 分钟 | OS 崩溃时可能丢失最近 2 分钟数据 | 高 |
| 严格 | `always` | OS 崩溃后无数据丢失 | 低 |
| 混合策略 | 默认集群 + 专用高持久集群 | 选择性保护关键数据 | 可调 |

### 5.3 加密

JetStream 支持**静态数据加密 (Encryption at Rest)**。

---

## 6. JetStream 核心能力

### 6.1 消息流与时间解耦

```mermaid
sequenceDiagram
    participant Pub as 发布者
    participant Store as Stream
    participant Con as Consumer
    participant Sub as 订阅者

    Pub->>Store: 消息 #1
    Pub->>Store: 消息 #2
    Pub->>Store: 消息 #3

    Note over Sub: 订阅者此时离线

    Pub->>Store: 消息 #4
    Pub->>Store: 消息 #5

    Note over Sub: 订阅者上线

    Sub->>Con: 创建Consumer
    Con->>Store: 回放所有消息
    Store-->>Sub: 消息 #1~#5 (按原速或即时)
```

### 6.2 回放策略 (Replay Policy)

| 策略 | 行为 |
|------|------|
| `ReplayInstant` | **默认**。以消费者能处理的最快速度投递 |
| `ReplayOriginal` | 以消息发布时的原始速率投递（可用于模拟生产流量） |

### 6.3 去耦合流控制

```mermaid
flowchart LR
    subgraph "发布端流控制"
        Pub1[Publisher] -->|PublishAsync| Ack1[Ack/Nack]
        Pub1 -->|PublishSync| Wait1[等待Ack]
    end

    subgraph "服务端缓冲"
        JS[JetStream] -.->|限流| Pub1
        JS -->|接收消息| Store[(Stream)]
    end

    subgraph "消费端流控制"
        Store -->|MaxAckPending| Push[Push Consumer]
        Store -->|Fetch拉取| Pull[Pull Consumer]
        Push -->|FlowControl| Sub1[Subscriber]
        Pull -->|批量拉取| Sub2[Subscriber]
        Sub2 -->|Ack| Pull
    end
```

**关键设计**：流控制是**独立**的——发布者和消费者互不直接限制，各自与 NATS Server 交互控制。

---

## 7. Key/Value Store (键值存储)

JetStream 持久化层提供 KV Store 能力，将 `key` 与 `value` 存储在 `bucket` 中。

### 7.1 KV Store 架构

```mermaid
graph TB
    KV[KV Bucket] -->|实现方式| Stream[JetStream Stream<br/>含 MaxMsgsPerSubject]

    subgraph "KV 操作"
        PUT["Put(key, value)"] -->|创建/更新| Stream
        GET["Get(key)"] -->|直接获取最新值| Stream
        DELETE["Delete(key)"] -->|插入删除标记| Stream
        WATCH["Watch(key)"] -->|订阅变更事件| Consumer
        HISTORY["History(key)"] -->|获取历史版本| Stream
    end

    subgraph "原子操作"
        CREATE["Create(key, value)"] -->|不存在时创建| Stream
        UPDATE["Update(key, value)"] -->|CAS乐观锁| Stream
    end

    style KV fill:#f39c12,color:#fff
```

### 7.2 特性

- **原子操作**：`Create`（不存在时创建）、`Update`（CAS 乐观锁）
- **悲观锁**：通过创建 key 并持有实现
- **Watch**：订阅 bucket 或单个 key 的变化
- **History**：获取 key 的变更历史记录

---

## 8. Object Store (对象存储)

Object Store 扩展了 KV Store，用于存储**任意大文件**。

### 8.1 分块机制

```mermaid
sequenceDiagram
    participant Client as 客户端
    participant OS as Object Store
    participant Stream as 底层Stream

    Client->>OS: Put(file.bin, 10MB数据)

    loop 分块
        OS->>OS: 切分成 1MB 块
        OS->>Stream: 存储块 #1
        OS->>Stream: 存储块 #2
        OS->>Stream: 存储块 #N
    end

    OS-->>Client: ObjectInfo (元数据)

    Client->>OS: Get(file.bin)
    Stream-->>OS: 读取所有块
    OS->>OS: 重组
    OS-->>Client: 完整数据流
```

### 8.2 特性

- 大文件支持（突破消息大小限制 1MB）
- 自动分块（chunking）
- 元数据管理
- 继承 Stream 的复制与持久化能力

---

## 9. 一致性模型

```mermaid
graph LR
    subgraph "写入一致性"
        Write[发布消息] --> Raft[RAFT 法定写入]
        Raft -->|多数节点确认| Ack[返回Ack]
        Raft -->|线性一致| Linear[Linearizable]
    end

    subgraph "读取一致性"
        Read[读取消息] -->|直接Get| Leader[Leader节点<br/>强一致]
        Read -->|直接Get| Follower[Follower/Mirror<br/>最终一致]
        Read -->|Consumer消费| Serial[可串行化]
    end

    style Write fill:#e8f4fd
    style Read fill:#f0fdf4
```

| 维度 | 保证级别 |
|------|---------|
| **写入** | **Linearizable** (线性一致)。消息通过 RAFT 写入，多数节点确认后返回 |
| **读取** | **Serializable** (可串行化)。消息以全局顺序添加 |
| 单调写 | ✅ 保证 |
| 单调读 | ✅ 保证 |
| 读己写 | ❌ 不保证（follower/mirror 可能服务直接读取请求） |

> 如果需要最强的读取一致性，应向 Stream **Leader** 发送读取请求。

---

## 10. 集群与复制

### 10.1 RAFT 优化算法

JetStream 使用 **NATS 优化的 RAFT 分布式共识算法**，在集群节点间分布持久化服务。

```mermaid
graph TB
    subgraph "3节点集群 (R=3)"
        N1[Node A<br/>Stream Leader] -->|Raft Log| N2[Node B<br/>Follower]
        N1 -->|Raft Log| N3[Node C<br/>Follower]
        N2 -->|投票| N1
        N3 -->|投票| N1
    end

    Client[客户端] -->|读写| N1

    style N1 fill:#2ecc71,color:#fff
    style N2 fill:#3498db,color:#fff
    style N3 fill:#3498db,color:#fff
```

### 10.2 副本因子选择

| Replicas | 容错能力 | 性能 | 推荐 |
|----------|---------|------|------|
| 1 | ❌ 单节点故障即不可用 | ⚡ 最高 | 临时/可重建数据 |
| 2 | ❌ 无显著优势 | — | ❌ 不推荐 |
| **3** | ✅ **丢失1节点仍可用** | ⚡⚡ **最优平衡** | **✅ 推荐生产** |
| 4 | ✅ 效果略好于 R=3（5节点集群中） | 中 | 特殊场景 |
| 5 | ✅ 丢失2节点仍可用 | 低 | 高保险需求 |

### 10.3 跨集群复制

```mermaid
graph TB
    subgraph "北京集群"
        S1[(Stream: orders)]
    end
    subgraph "上海集群"
        S2[(Mirror: orders<br/>DR副本)]
    end
    subgraph "广州边缘"
        S3[(Mirror: orders<br/>边缘缓存)]
    end

    S1 ==>|Mirror 异步| S2
    S1 ==>|Mirror 异步| S3

    C1[消费者] -->|本地读取| S2
    C2[边缘设备] -->|低延迟读取| S3
```

---

## 11. 流控制与背压

### 11.1 发布端流控制

- **同步发布**：等待每个消息的 Ack
- **异步发布**：批量发布，统一等待 Ack
- 服务端通过 Publish Ack 机制实施背压

### 11.2 消费端流控制

```mermaid
flowchart LR
    subgraph "Push Consumer流控"
        Store["(Stream)"] -->|MaxAckPending=N| Consumer
        Consumer -->|投递| Sub[Subscriber]
        Sub -->|隐式Ack| Consumer
        
        NoteBox[("未确认消息超过N时停止投递")]
        Store --> NoteBox --> Sub
    end

    subgraph "Pull Consumer流控"
        Store2["(Stream)"] -->|按需返回| Consumer2[Pull Consumer]
        Sub2[Subscriber] -->|"Fetch(N, timeout)"| Consumer2
        Consumer2 -->|一次性返回N条| Sub2
    end
```

| 机制 | 作用范围 |
|------|---------|
| `MaxAckPending` | 全局 Consumer（所有订阅者总和） |
| `FlowControl` (Push) | 单个订阅（滑动窗口协议） |
| `Fetch` (Pull) | 客户端控制拉取频率 |

---

## 12. Exactly-Once 语义

### 12.1 默认: At-Least-Once

``` mermaid
sequenceDiagram
    participant 发布者
    participant "NATS Server" as Server

    发布者->>Server: 发布消息
    activate Server
    Server->>Server: 持久化消息
    Server-->>发布者: Ack
    deactivate Server

    Note over 发布者,Server: 如果Ack丢失，发布者重试

    发布者->>Server: 再次发布
    activate Server
    Server->>Server: 重复存储 (如无双重检测)
    deactivate Server
```

### 12.2 Exactly-Once: 发布端去重

``` mermaid
sequenceDiagram
    participant 发布者
    participant "NATS Server" as Server

    发布者->>Server: Msg-Id: uuid-123
    activate Server

    Server->>Server: 检查Msg-Id去重窗口

    alt 已存在
        Server->>Server: 返回已有Ack（无需存储）
    else 不存在
        Server->>Server: 存储并记录
    end

    Server-->>发布者: Ack
    deactivate Server
```

### 12.3 Exactly-Once: 消费端双重确认

``` mermaid
sequenceDiagram
    participant Consumer
    participant "NATS Server" as Server

    Consumer->>Server: 接收消息 (确认接收)
    Server->>Server: 标记投递状态
    Consumer->>Server: 处理完成
    Server->>Server: 双重确认机制

    Note over Consumer,Server: 防止Ack丢失后重投
```

---

## 13. 配置参考

### 13.1 Server 配置 (nats-server.conf)

```text
# 启用 JetStream
jetstream {
    # 存储目录 (默认: $DATA_DIR/jetstream)
    store_dir: /data/nats/jetstream

    # 最大内存存储 (bytes)
    max_memory_store: 1073741824  # 1GB

    # 最大文件存储 (bytes)
    max_file_store: 10737418240   # 10GB

    # fsync 间隔 (默认: 2分钟，可设为 "always")
    sync_interval: 2m

    # 域名 (用于跨域 Mirror)
    domain: prod
}

# 集群配置 (用于 JetStream 复制)
cluster {
    name: my-cluster
    listen: 0.0.0.0:6222
    routes: [
        nats://server-a:6222
        nats://server-b:6222
        nats://server-c:6222
    ]
}

# 服务器标签 (用于 Stream Placement)
server_tags: ["cloud:aws", "region:us-east1", "az:a"]

jetstream {
    unique_tag: "az"  # 确保副本分布在不同的 AZ
}
```

### 13.2 Stream 创建 (CLI)

```bash
# 基本 Stream
nats stream add ORDERS \
    --subjects "orders.>" \
    --storage file \
    --replicas 3 \
    --max-msgs 100000 \
    --max-age 7d \
    --max-bytes 1g

# Work Queue Stream
nats stream add TASKS \
    --subjects "tasks.>" \
    --retention work \
    --replicas 3

# Mirror Stream (DR)
nats stream add ORDERS-DR \
    --mirror ORDERS \
    --mirror-direct

# 放置到特定集群
nats stream add ORDERS \
    --cluster aws-us-east1-c1
```

### 13.3 Consumer 创建 (CLI)

```bash
# Pull Consumer (推荐)
nats consumer add ORDERS order-processor \
    --pull \
    --filter "orders.created" \
    --ack explicit \
    --max-deliver 5 \
    --max-pending 1000 \
    --replay instant

# Push Consumer
nats consumer add ORDERS order-replay \
    --push \
    --deliver subject.orders.replay \
    --ack none \
    --deliver all \
    --replay original

# Ordered Consumer (简化)
nats consumer add ORDERS fast-replay \
    --ordered \
    --filter "orders.>"
```

---

## 14. 设计原则总结

### 14.1 JetStream vs Kafka 对比

| 维度 | NATS JetStream | Apache Kafka |
|------|---------------|--------------|
| 架构 | 去中心化 Raft | 控制器 + ISR |
| 存储 | File / Memory | 仅 File |
| 消费模型 | Push / Pull | 仅 Pull |
| 流控制 | 内置 (MaxAckPending + FC) | 需自行实现 |
| Exactly-Once | 通过 Msg-Id 去重 | 事务 API |
| 多租户 | NATS 2.0 账户模型 | 配额 / ACL |
| 第三方依赖 | 无 | ZooKeeper / KRaft |
| 运维复杂度 | 低 | 高 |

### 14.2 核心设计理念

1. **存储与消费分离** — Stream 定义存储，Consumer 定义消费
2. **去中心化共识** — NATS 优化的 RAFT，无单点瓶颈
3. **独立流控制** — 发布端与消费端互不影响
4. **多模型统一** — 消息流 + KV + 对象存储均基于同一引擎
5. **简洁为上** — 配置项少、操作简单、可观测性强

### 14.3 Mermaid 全架构总览

```mermaid
graph TB
    %% 应用层
    App[应用/微服务] -->|发布| Publish[Publish API]
    App -->|消费| Consume[Consume API]
    App -->|KV操作| KV[KV Store API]
    App -->|对象操作| OBJ[Object Store API]

    %% 核心引擎
    subgraph "JetStream Core"
        Publish --> Router[Subject Router]
        Consume --> CM[Consumer Manager]
        KV --> KVImpl[KV Bucket → Stream]
        OBJ --> OBJImpl[Object Store → Stream]

        Router --> SM[Stream Manager]
        SM --> Store[(Stream Store)]
        SM --> Replicator[Replicator / Raft]
        SM --> Mirror[Mirror / Source Manager]
        CM --> Store
    end

    %% 存储层
    subgraph "存储引擎"
        Store --> FileStorage[File Storage]
        Store --> MemStorage[Memory Storage]
        Store --> Encrypt[Encryption at Rest]
    end

    %% 集群层
    subgraph "集群"
        Replicator --> Raft1[Node A Raft]
        Replicator --> Raft2[Node B Raft]
        Replicator --> Raft3[Node C Raft]
    end

    %% 监控
    CM --> Metrics[监控 & Advisory]
    Store --> Metrics

    style JetStream Core fill:#4a90d9,color:#fff
    style 存储引擎 fill:#2ecc71,color:#fff
    style 集群 fill:#e67e22,color:#fff
```

---

> **参考资料**
>
> - NATS JetStream 官方文档: [docs.nats.io/nats-concepts/jetstream](https://docs.nats.io/nats-concepts/jetstream)
> - Streams 详细: [docs.nats.io/nats-concepts/jetstream/streams](https://docs.nats.io/nats-concepts/jetstream/streams)
> - Consumers 详细: [docs.nats.io/nats-concepts/jetstream/consumers](https://docs.nats.io/nats-concepts/jetstream/consumers)
> - NATS by Example: [natsbyexample.com](https://natsbyexample.com)
