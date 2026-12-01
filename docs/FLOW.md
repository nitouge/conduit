# Conduit 流程总览（FLOW）

> 本篇只讲**顺序与边界**：一次调用经过谁、按什么顺序、在哪里分叉。
> 各组件的细节一律外链，避免同一件事写两遍：
> 字节布局与传输 → [TRANSPORT.md](TRANSPORT.md)｜路由/容错/熔断 → [CLUSTER.md](CLUSTER.md)｜
> 注册中心 → [REGISTRY.md](REGISTRY.md)｜SPI → [SPI.md](SPI.md)｜Spring 集成 → [SPRING.md](SPRING.md)｜
> 可观测性 → [OBSERVABILITY.md](OBSERVABILITY.md)｜分层导读 → [LAYERS.md](LAYERS.md)。


## 目录

1. [模块依赖全景](#1-模块依赖全景)
2. [一次调用的端到端时序](#2-一次调用的端到端时序)
3. [客户端决策层：发现 → 路由 → 容错 → 选址 → 熔断](#3-客户端决策层发现--路由--容错--选址--熔断)
4. [同步与异步：一条链，两种展开方式](#4-同步与异步一条链两种展开方式)
5. [协议帧与 type 取值](#5-协议帧与-type-取值)
6. [序列化与 codec 反查](#6-序列化与-codec-反查)
7. [两端 Netty pipeline 与线程模型](#7-两端-netty-pipeline-与线程模型)
8. [请求生命周期：PendingRequests ↔ ServerCallRegistry](#8-请求生命周期pendingrequests--servercallregistry)
9. [治理：路由 → 负载均衡 → 四策略 → 熔断](#9-治理路由--负载均衡--四策略--熔断)
10. [Filter 链与内置治理 Filter](#10-filter-链与内置治理-filter)
11. [注册 / 发现 / 订阅](#11-注册--发现--订阅)
12. [SPI 扩展加载](#12-spi-扩展加载)
13. [Spring 启动与停机](#13-spring-启动与停机)
14. [关键文件索引](#14-关键文件索引)

---

## 1. 模块依赖全景

> 严格分层，下层绝不依赖上层。`cluster` 只依赖 `api/common`——节点列表由 `client` 传入，
> 真正发请求由 `client` 注入的 `RemoteInvoker` 回调完成；`remoting` 不认识任何治理概念。

```mermaid
graph TD
    subgraph 契约层
        api[conduit-api<br/>RpcRequest/RpcResponse/ServiceMeta/RpcContext/ContextSnapshot]
        common[conduit-common<br/>SPI + Filter 链 + ConduitConfig + TraceContext]
    end
    subgraph 协议与序列化
        serialization[conduit-serialization<br/>jdk/json/kryo/protostuff]
        protocol[conduit-protocol<br/>18B 帧 + 编解码 + 握手/取消常量]
    end
    subgraph 注册中心
        registry[conduit-registry<br/>抽象 + local + ServiceMetaCodec]
        regnac[conduit-registry-nacos]
        regzk[conduit-registry-zookeeper]
        regetcd[conduit-registry-etcd]
    end
    remoting[conduit-remoting<br/>Netty 传输 + 连接池 + 重连 + 取消/deadline]
    cluster[conduit-cluster<br/>Router/LB/容错/熔断]
    server[conduit-server]
    client[conduit-client]
    spring[conduit-spring + starter]

    protocol --> serialization
    remoting --> protocol
    remoting --> common
    server --> remoting
    server --> registry
    client --> remoting
    client --> registry
    client --> cluster
    cluster --> common
    registry --> common
    spring --> client
    spring --> server
    regnac --> registry
    regzk --> registry
    regetcd --> registry

    style serialization fill:#e8f5e9
    style protocol fill:#e8f5e9
```

模块清单（`pom.xml` 的 `<modules>`，共 18 个）：`api / common / protocol / serialization /
registry / registry-nacos / registry-zookeeper / registry-etcd / remoting / cluster / server /
client / spring / spring-boot-starter / testkit / example(聚合) / it / benchmark`。
`testkit`、`it`、`benchmark` 只用于测试与压测，不发布。

---

## 2. 一次调用的端到端时序

> `helloService.hello("world")` 从本地方法调用到拿到结果的完整路径。三个要点先记住：
> **`requestId` 在协议头（8 字节 long）不在 `RpcRequest` 里**；**Filter 链在集群容错之外**；
> **链路顺序是 `discover → route → loadbalance`**。

```mermaid
sequenceDiagram
    autonumber
    participant Biz as 业务代码
    participant Proxy as 动态代理<br/>RpcInvocationHandler
    participant CF as 消费侧 Filter 链
    participant Term as 链尾终端<br/>discover→route→cluster
    participant Reg as Registry
    participant RT as Router
    participant Cl as Cluster + LoadBalancer + CircuitBreaker
    participant NC as NettyClient
    participant NSH as NettyServerHandler
    participant Biz2 as 业务线程池<br/>RpcRequestHandler
    participant PF as 提供侧 Filter 链
    participant Impl as 服务实现

    Biz->>Proxy: hello("world")
    Proxy->>Proxy: 组装 RpcRequest(接口/方法/参数类型/参数)<br/>拷入 RpcContext.attachments<br/>applyReference(version/group/tag)<br/>applyDeadline(min(上游, now+timeout))
    Proxy->>CF: chain.invoke(request)
    Note over CF: trace / accesslog / metrics …<br/>链尾才是真正的调用
    CF->>Term: 最后一环
    Term->>Reg: discover(接口全名)（带缓存兜底）
    Reg-->>Term: List<ServiceMeta>
    Term->>RT: route(候选, request)
    RT-->>Term: 过滤后的候选<br/>(version/group/tag 硬过滤, zone 软优先)
    Term->>Cl: invoke(providers, req, lb, invoker, options)
    Cl->>Cl: select 选址 → 熔断闸门 allowRequest
    Cl->>NC: send(req, target, 剩余预算)
    NC->>NC: PendingRequests.register → requestId<br/>pool.acquire → 背压判定 → inFlight.add + 超时任务
    NC->>NC: 写帧：18B 头 + 序列化/压缩 body
    Note over NC,Biz2: TCP 单连接多路复用（同一地址默认 1 条）
    Biz2->>NSH: RpcDecoder 解出 RpcMessage（I/O 线程）
    NSH->>NSH: CANCEL 帧？→ 走取消<br/>deadline 已过期？→ 直接回错误
    NSH->>NSH: ServerCallRegistry.register(channel+requestId)<br/>scheduleDeadline
    NSH->>Biz2: 派发业务线程池（不阻塞 I/O 线程）
    Biz2->>Biz2: attachWorker(当前线程)
    Biz2->>PF: RpcRequestHandler.handle：<br/>先 restoreContext(RpcContext+MDC)
    PF->>Impl: 链尾：取实现 → 查方法缓存（首次反射 getMethod）→ invoke
    Impl-->>PF: 返回值 / 业务异常
    PF-->>Biz2: RpcResponse（异常也包成响应）
    Biz2->>NSH: whenComplete → 回写响应（已取消则按原因决定不回/回错误）
    NSH-->>NC: 同一 requestId 的响应帧
    NC->>NC: 按 requestId 取出 future → complete
    NC-->>Proxy: 唤醒
    Proxy-->>Biz: 返回 data / 抛 RpcException
```

链路里三个容易搞错的边界：

| 边界 | 事实 |
| --- | --- |
| Filter 链 vs Cluster | **Filter 在 Cluster 外层**。`FilterChainBuilder.build(consumerFilters, terminal)`，`terminal()` 里才 `discover → route → cluster.invoke`。所以限流/幂等/追踪 Filter 不参与重试，一次调用只走一遍 |
| 服务端谁先谁后 | 请求先过**提供侧 Filter 链**，链尾才反射调用；`requestId` 与响应回写由传输层负责，业务侧看不见 |
| 直连模式 | `RpcClientProxy.create(iface, ServiceMeta, …)` 时跳过 discover/route/cluster，直接 `sendAsync` 到固定地址 |

---

## 3. 客户端决策层：发现 → 路由 → 容错 → 选址 → 熔断

```mermaid
flowchart TD
    A[proxy.invoke] --> B{直连模式?}
    B -- 是 --> C[直接 send 到固定 ServiceMeta]
    B -- 否 --> D[registry.discover 接口全名<br/>失败则用本地缓存兜底]
    D --> E[Router.route<br/>version/group/tag 硬过滤<br/>zone 软优先]
    E -- 过滤后为空 --> F1[抛 RpcException:<br/>没有匹配的路由实例 + 候选属性]
    E --> G[Cluster.invoke 容错骨架]
    G --> H[LoadBalancer.select 选一个候选]
    H --> I{该节点熔断器 allowRequest?}
    I -->|否 OPEN| J[抛 CircuitOpenException<br/>零成本跳过, 不耗重试预算]
    J --> K{还有候选 且 预算够?}
    I -- 是 --> L[remoteInvoker.invoke → NettyClient.send]
    L --> M{传输成功?}
    M -- 成功 --> N[breaker.onSuccess → 返回响应]
    M -- 失败 --> O[breaker.onFailure]
    O --> K
    K -- 是 --> H
    K -- 否 --> P[抛 RpcException: 已尝试节点...]
    C --> Q[NettyClient.send]
```

要点：

- **路由是硬过滤**：version/group/tag 不匹配就报错（错误里带候选实例的实际属性），不回退全量；
  `zone` 是软优先（没有同机房实例就跨机房）。见 [CLUSTER.md](CLUSTER.md) §2。
- **熔断是节点级**（`host:port`）：打开后不发起远程调用，`failover` 会跳过它且**不消耗重试预算**。
- **传输层失败才触发容错**；业务异常包在正常完成的 `RpcResponse` 里返回，不重试。

---

## 4. 同步与异步：一条链，两种展开方式

> 重要：**异步不再绕过集群容错**。同步与异步共用同一个 `terminal()`，因此异步同样享有
> Router / LoadBalancer / Failover / 熔断。区别只在"怎么等结果"。

```mermaid
flowchart TD
    A[RpcInvocationHandler.invoke] --> B{方法返回 CompletableFuture?}
    B -->|否 同步| C[invokeSync]
    C --> D[chain.invoke → terminal →<br/>discover/route/cluster]
    D --> E["future.get(budget)<br/>budget = min(配置超时, deadline-now)"]
    E --> F[返回 data / 抛 RpcException]
    B -->|是 异步| G[invokeAsync<br/>先 capture 上下文快照]
    G --> H[同一条 terminal 链]
    H --> I[whenCompleteAsync @ CALLBACK_POOL<br/>在快照上下文里 complete 结果 future]
    I --> J[返回 CompletableFuture 给调用方]
```

- **同步**的等待上限是 `RpcAttachments.budgetMillis` = `min(配置超时, deadline - now)`，
  超时消息会区分「本地超时」与「deadline 预算耗尽」；每次重试的传输超时也用剩余预算。
- **异步**在发起线程做 `ContextSnapshot.capture()`，结果在回调池里**于该快照上下文中完成**——
  所以调用方随后注册的 `thenApply/thenAccept` 仍能读到 traceId/spanId。
- 回调跑在独立线程池（`conduit-async-cb`），不会阻塞 Netty I/O 线程。

---

## 5. 协议帧与 type 取值

```text
 0      2      3      4      5      6                    14            18
 +------+------+------+------+------+--------------------+-------------+===========+
 |magic |ver(1)|type  |codec |comp  |   requestId (8)    | length (4)  |  body(N)  |
 |0xCAFE|      | (1)  | (1)  | (1)  |     (long)         | body 字节数  | 序列化+压缩 |
 +------+------+------+------+------+--------------------+-------------+===========+
                                    LENGTH_FIELD_OFFSET=14, LENGTH=4
 整帧长度 = length(body) + HEADER_LENGTH(18) → LengthFieldBasedFrameDecoder(lengthAdjustment=0)
```

| type | 含义 | body |
| --- | --- | --- |
| `1` | 请求 REQUEST | 序列化后的 `RpcRequest` |
| `2` | 响应 RESPONSE | 序列化后的 `RpcResponse`（含业务异常） |
| `3` | 心跳 HEARTBEAT | 空（`length=0`） |
| `4` | 握手 HANDSHAKE | 1 字节 `status`，不走序列化器 |
| `5` | 握手 ACK | 1 字节 `status`，头里 version/codec/compress 即协商结果 |
| `6` | 握手拒绝 | 1 字节拒绝原因 |
| `7` | 取消 CANCEL | 1 字节取消原因（`0` 客户端超时 / `1` 调用方放弃 / `2` deadline 到点） |

| codec | 序列化器 | | compress | 含义 |
| --- | --- | --- | --- | --- |
| `1` | jdk（默认） | | `0` | 不压缩 |
| `2` | json | | `1` | gzip（仅 body ≥ 阈值时才真的压） |
| `3` | kryo（生产推荐） | | | |
| `4` | protostuff | | | |

编解码分支（两端共用同一份 `RpcEncoder`/`RpcDecoder`）：

```mermaid
flowchart LR
    subgraph 出站 RpcEncoder
        E1[写 18B 头] --> E2{控制帧?}
        E2 -- 心跳 --> E3[length=0 结束]
        E2 -- 握手/取消 --> E4[写 1 字节 status, 不序列化]
        E2 -- 业务帧 --> E5[按 codec 取 Serializer<br/>序列化 payload]
        E5 --> E6[可选压缩] --> E7[写 length + body]
    end
    subgraph 入站 RpcDecoder
        D1[切出完整帧] --> D2[校验 magic/version/length]
        D2 --> D3{type?}
        D3 -- 心跳 --> D4[空 body 直接产出]
        D3 -- 握手/取消 --> D5[读 1 字节 status, 不序列化]
        D3 -- 请求/响应 --> D6[解压 + 按 codec 反序列化]
        D6 -- "body 读不懂(未知codec/损坏)" --> D7["整帧跳过 + 标记解码失败<br/>客户端失败该调用 / 服务端回错误响应"]
        D3 -- 结构非法 --> D8[抛 RpcException + 关连接]
    end
```

- 握手在**任何业务帧之前**完成，协商出版本 / codec / 压缩算法；未握手就发业务帧会被断开。
- 控制帧（心跳/握手/取消）**不走序列化器**：协商前还不知道用哪个 codec，走序列化器会死循环。
- 帧格式与校验规则的完整说明见 [TRANSPORT.md](TRANSPORT.md) §2/§3。

---

## 6. 序列化与 codec 反查

- 发送端：`codec` 来自**握手协商结果**（不是每次按名字现查），`RpcEncoder` 用
  `SerializerFactory.getByCodec(msg.getCodec())` 取实现，**绝不 `new` 具体序列化类**。
- 接收端：读出 `codec` → 取同一实现 → 按 `type` 决定反序列化成 `RpcRequest` 还是 `RpcResponse`。
  两端不需要对齐名字，只对齐 id。
- 未知 codec / 未知压缩算法 / 反序列化失败**只丢这一帧**：帧边界由 `length` 给出，解码器整帧跳过、
  把失败原因挂在消息上（`hasDecodeError`），连接与同连接上其它在途请求照常。只有魔数/长度/版本/类型
  这类「帧结构不可信」的违规才断链。
- 换序列化只改配置（`conduit.protocol.serialization=jdk|json|kryo|protostuff`），
  四种实现的取舍与安全边界见 [SERIALIZATION.md](SERIALIZATION.md)。

---

## 7. 两端 Netty pipeline 与线程模型

**客户端**（`NettyClient#initPipeline`，入站自上而下）：

```text
  LengthFieldBasedFrameDecoder     切帧（16MB 上限）
  RpcDecoder                       字节 → RpcMessage
  IdleStateHandler                 读空闲 90s / 写空闲 30s → 触发心跳或判失联
  ClientHeartbeatHandler           发 PING、收 PONG、读空闲判对端失联
  ClientHandshakeHandler           连接建立即发起握手，未完成前不放行业务帧
  NettyClientHandler               按 requestId 唤醒 future；断链批量失败在途请求
  RpcEncoder            [出站▲]    RpcMessage → 字节
  （最前可挂 SslHandler：开启 TLS 时）
```

**服务端**（`NettyServer#initPipeline`）：

```text
  LengthFieldBasedFrameDecoder     切帧
  RpcDecoder                       字节 → RpcMessage
  IdleStateHandler                 读空闲（默认 60s）→ 关掉失联连接
  ServerHeartbeatHandler           收 PING 立即回 PONG
  ServerHandshakeHandler           版本/codec/压缩协商；未握手的业务帧直接断开
  NettyServerHandler               分流 CANCEL / deadline 预检 / 派发业务线程池 / 回写响应
  RpcEncoder            [出站▲]
  （最前可挂 SslHandler）
```

**线程模型**：

```mermaid
flowchart TD
    subgraph 服务端
        BOSS[boss EventLoop<br/>accept] --> WORKER[worker EventLoop<br/>读写 + 编解码 + 心跳/握手]
        WORKER -- 派发 --> BIZ["conduit-biz 业务线程池<br/>有界队列 10000 + AbortPolicy<br/>池满立即回服务繁忙"]
        BIZ -- writeAndFlush 回写 --> WORKER
        DEAD[conduit-call-deadline<br/>单线程调度器] -. deadline 到点中断 .-> BIZ
    end
    subgraph 客户端
        CWORKER[worker EventLoop<br/>读写 + 编解码] -- 收到响应 complete future --> CB[conduit-async-cb<br/>异步回调线程池]
        CTIME[conduit-client-timeout<br/>独立调度线程] -. 超时 → 发 CANCEL .-> CWORKER
    end
```

- 反射调用**绝不**跑在 I/O 线程上；业务线程池有界，过载立即回「服务端繁忙」而不是无限排队。
- 超时清理用独立调度线程（不挂在 EventLoop 上）：EventLoop 关闭后仍能完成清理。

---

## 8. 请求生命周期：PendingRequests ↔ ServerCallRegistry

客户端等结果、服务端干活，各有一张在途表：

| | 客户端 `PendingRequests` | 服务端 `ServerCallRegistry` |
| --- | --- | --- |
| 键 | `requestId`（进程内全局自增） | `channelId:requestId`（**requestId 只在连接内唯一**） |
| 存什么 | `CompletableFuture<RpcResponse>` | 执行线程 + 是否已取消 + deadline 定时器 |
| 移除时机 | 响应 / 超时 / 写失败 / 断链 / 客户端关闭 | 完成 / CANCEL 帧 / deadline 到点 |

```mermaid
stateDiagram-v2
    [*] --> PENDING: register → requestId<br/>+ 挂超时任务 + 记入连接在途集合
    PENDING --> DONE: 收到响应 → complete(resp)
    PENDING --> DONE: 超时 → completeExceptionally<br/>并向服务端发 CANCEL
    PENDING --> DONE: 调用方 cancel(true) → 发 CANCEL
    PENDING --> DONE: 写失败 / 背压拒绝 / 取连接失败
    PENDING --> DONE: 连接断开 channelInactive（批量失败）
    PENDING --> DONE: 客户端 close()（批量失败）
    DONE --> [*]: 从两张表移除 + 取消超时任务
```

```mermaid
stateDiagram-v2
    [*] --> RUNNING: register(channel, requestId)<br/>scheduleDeadline(若有 conduit.deadline)
    RUNNING --> CANCELLED: 收到 CANCEL 帧 → interrupt 业务线程
    RUNNING --> CANCELLED: deadline 到点 → interrupt 并回错误帧
    RUNNING --> DONE: 业务返回 → 回写响应
    RUNNING --> SKIPPED: 排队/启动前已取消 → 不执行、不回包
    CANCELLED --> [*]: 对端主动取消→不回写；本地 deadline→回一帧错误
    DONE --> [*]
    SKIPPED --> [*]
```

三个容易漏掉的行为：

- **取消是单向通知**：对端发 `CANCEL` 后不再收结果，所以服务端不写响应；而**本地 deadline 中止**
  会回一帧错误（对端可能还在等，错误原因能直接进它的日志）。
- **已过期的 deadline 不占业务线程**：`NettyServerHandler` 在派发前就短路回错误。
- **写背压**：`NettyClient#send` 在写之前检查「每连接在途上限（默认 1024）」与 `channel.isWritable()`
  （写缓冲高水位 64KB / 低水位 32KB），超限立即 `RpcException("背压：…")` 并计入
  `getBackpressureRejections()`，不再无限堆积。

---

## 9. 治理：路由 → 负载均衡 → 四策略 → 熔断

四件事的顺序不能变，因为它们回答的是不同问题：

```text
候选全集(discover)  ──Router──▶  能去的子集  ──LoadBalancer──▶  本次节点  ──Breaker──▶ 放行/跳过
                     （版本/分组/标签/机房）        （随机/轮询/一致性哈希）      （节点级三态）
```

- **Router**：version/group/tag 硬过滤，zone 软优先；过滤后为空直接报错。
- **LoadBalancer**：`random`（默认，带权重）/ `roundRobin` / `consistentHash`（同参数落同节点）。
- **Cluster 四策略**（失败之后怎么办）：

| 策略 | 行为 | 适用 |
| --- | --- | --- |
| `failover`（默认） | 换其它候选重试，最多 `retries+1` 次；熔断节点零成本跳过、不耗预算 | 幂等读 |
| `failfast` | 失败立即抛，不重试 | 非幂等写 |
| `failsafe` | 吞掉异常 | 日志/审计等可丢调用 |
| `failback` | 立即返回，后台有界指数退避重试 | 最终一致的通知 |

- **熔断**按节点维度，三态：

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN: 连续失败 ≥ 阈值(默认5)
    OPEN --> HALF_OPEN: 经过 openDuration(默认5s)<br/>放且仅放 1 个探测
    HALF_OPEN --> CLOSED: 探测成功
    HALF_OPEN --> OPEN: 探测失败
    CLOSED --> CLOSED: 成功(清零计数)
    OPEN --> OPEN: 熔断窗口内 → 拒绝
```

> 隐式契约：`allowRequest` 放行后必须**恰好回报一次** `onSuccess/onFailure`，
> 由 `AbstractCluster#callWithBreaker` 的 `whenComplete` 保证（不是 try/catch）。

细节（策略配置、退避、幂等去重语义）见 [CLUSTER.md](CLUSTER.md) §3–§6。

---

## 10. Filter 链与内置治理 Filter

`FilterChainBuilder` 把有序的 `Filter` 列表**反向包裹**在「链尾终端」上：`order()` 小的在最外层（先进后出）。
两侧的**链尾终端不是一回事**：

| 侧 | 链尾终端 |
| --- | --- |
| 消费侧 | `discover → route → cluster.invoke → remoteInvoker`（也就是整套容错） |
| 提供侧 | 取实现 → 查方法缓存（首次 `getMethod` + `setAccessible`）→ 反射调用（provider 返回 `CompletableFuture` 时映射而不阻塞） |

内置 Filter（`META-INF/rpc/...filter.Filter` 中注册，按 `order` 从小到大）：

| filter | 默认 | 作用侧 | order | 做什么 |
| --- | --- | --- | --- | --- |
| `trace` | 开 | 消费 | -200 | 生成/透传 traceId，新建 spanId、父节点取本线程正在服务的 span，采样，绑 MDC |
| `accesslog` | 开 | 双侧 | -100 | 文本访问日志（`CONDUIT.ACCESS`，带 traceId/spanId） |
| `structuredlog` | 关 | 双侧 | -90 | 一行 JSON 访问日志（`CONDUIT.ACCESS.JSON`） |
| `idempotency` | 开 | 消费 | -50 | 给每次逻辑调用生成幂等键（重放复用同键） |
| `metrics` | 关 | 双侧 | 0 | QPS/成功率/RT/延迟分桶 |
| `idempotent` | 开 | 提供 | 20 | 按幂等键去重（已完成返缓存、执行中挂同一 future、失败不缓存） |
| `ratelimit` | 关 | 提供 | 40 | 令牌桶限流（方法级 + 全局限额） |
| `activelimit` | 关 | 提供 | 50 | 信号量并发隔离 |
| `exception` | 开 | 提供 | 100 | 异常规整，避免消费侧反序列化失败 |

- 开关统一走 `conduit.filter.<name>.enabled`；配置源见 [OBSERVABILITY.md](OBSERVABILITY.md) §0。
- **提供侧上下文还原不在 Filter 里**：`RpcRequestHandler.handle` 在进链之前就把 attachments 还原到
  `RpcContext` 并把 trace 三元组绑到 MDC，所以提供侧 Filter 和业务方法都能读到链路上下文。
- 自定义 Filter 只要实现 `Filter` 并在自己的 `META-INF/rpc/...Filter` 里加一行即可（与内置并存）。

---

## 11. 注册 / 发现 / 订阅

```mermaid
sequenceDiagram
    autonumber
    participant P as Provider(RpcServer)
    participant R as Registry
    participant Cache as 本地缓存
    participant C as Consumer(代理)

    Note over P,R: 提供者侧：先 bind 端口，再注册（消除 Connection refused 窗口）
    P->>P: NettyServer.start() 绑定端口
    P->>R: register(ServiceMeta)<br/>含 version/group/tag/zone
    Note over C,R: 消费者侧
    C->>R: discover(接口全名)
    alt 注册中心可用
        R-->>Cache: 只缓存非空结果
        R-->>C: 实时实例列表
    else 注册中心不可用
        R->>Cache: 读缓存
        Cache-->>C: 兜底返回上次已知列表
    end
    C->>R: subscribe(接口全名, listener)
    Note over R: 首个订阅者注册唯一后端监听器<br/>后续只本地追加 + 回放缓存
    R-->>C: push 变更 → 刷新缓存(非空) → fan-out 给所有 listener
    Note over C,R: 引用销毁：unsubscribe(listener)<br/>移除最后一个 listener 时才释放后端订阅
    Note over P,R: 停机：先 unregister，再关闭 Netty
```

- `AbstractRegistry` 统一做四件事：缓存兜底（只缓存非空）、缓存写入带序（慢的 discover 不覆盖
  期间的新推送）、订阅幂等（每服务一个后端监听器 + 本地 fan-out）、订阅可释放（`unsubscribe`）。
  适配器细节见 [REGISTRY.md](REGISTRY.md)。
- `serviceName` 恒为**接口全限定名**；version/group/tag/zone 作为实例属性发布，由消费侧 Router 过滤
  （接口级 vs 应用级发现的取舍见 [REGISTRY.md](REGISTRY.md) §7）。

---

## 12. SPI 扩展加载

`ExtensionLoader.getExtension(name)` 的路径：每接口一个 loader（`ConcurrentHashMap`）→ 查实例缓存 →
未命中时**双重检查锁**读取 `META-INF/rpc/<接口全名>`（`getResources` 合并所有 jar 同名文件）→
逐行解析 `name=实现类` 并校验 `isAssignableFrom` → 反射创建单例并缓存。

- `@SPI("默认名")` 给默认实现；`@Adaptive` 生成按调用选择的代理（如 `Cluster`/`LoadBalancer`，
  支持用 `RpcContext` 的 attachment 单次覆盖）。
- `Lifecycle`（init/destroy）由 loader 自动调用，并有 JVM 关闭钩子。
- 扩展点清单与自定义扩展的三步做法见 [SPI.md](SPI.md)。

---

## 13. Spring 启动与停机

```mermaid
sequenceDiagram
    autonumber
    participant Ctx as Spring 容器
    participant AC as ConduitAutoConfiguration
    participant BPP as ReferenceAnnotationBeanPostProcessor
    participant SE as ServiceExporter
    participant Srv as RpcServer
    participant Reg as Registry

    Ctx->>AC: 装配 Registry / RpcClient / ServiceExporter / BPP(static)
    Note over AC: Environment 就绪时 installSource(ConduitConfig)<br/>并 FilterLoader.reset()，让 conduit.* 配置生效
    loop 每个业务 Bean 初始化前
        Ctx->>BPP: postProcessBeforeInitialization
        BPP->>BPP: 沿继承链找 @RpcReference 字段<br/>建代理注入（版本/分组/标签见 ReferenceOptions）
    end
    Note over SE: afterSingletonsInstantiated（所有单例就绪）
    Ctx->>SE: 扫描 @RpcService（getUserClass 还原 CGLIB）
    SE->>Srv: 逐接口 export（带 @RpcService 的 version/group/tag/zone/weight）
    SE->>Srv: start()：先 bind 端口，再统一注册
    Note over Ctx,Reg: 容器关闭：ServiceExporter.destroy → RpcServer.close（先注销，再关 Netty）<br/>Registry 通过 @Bean(destroyMethod="destroy") 释放连接
```

- 依赖即装配（starter 的 `META-INF/spring/...AutoConfiguration.imports`），不需要 `@EnableConduit`；
  总开关是 `conduit.enabled`。
- `@RpcService` **不是** `@Component`：实现类必须自己成为 Bean（打 `@Component` 或以 `@Bean` 声明），
  否则不会被扫描到。
- 纯消费者应用没有 `@RpcService` Bean 时不会启动服务端。
- 配置项与绑定细节见 [SPRING.md](SPRING.md)。

---

## 14. 关键文件索引

| 阶段 | 位置（`类#方法`，不含行号） |
| --- | --- |
| 协议常量 / 帧模型 | `conduit-protocol`：`ProtocolConstants`、`RpcMessage`、`ProtocolOptions` |
| 编解码 / 压缩 | `conduit-protocol`：`codec/RpcEncoder`、`codec/RpcDecoder`、`codec/Compressor` |
| 序列化 SPI | `conduit-serialization`：`Serializer`、`SerializerFactory`、`SerializerType`、`support/*` |
| 代理 / 调用入口 | `conduit-client`：`proxy/RpcClientProxy`、`proxy/RpcInvocationHandler`、`RpcClient`、`ReferenceOptions` |
| 传输（客户端） | `conduit-remoting`：`netty/NettyClient`、`netty/NettyClientHandler`、`PendingRequests`、`pool/ConnectionPool`、`reconnect/ReconnectManager`、`handshake/*` |
| 传输（服务端） | `conduit-remoting`：`netty/NettyServer`、`netty/NettyServerHandler`、`ServerCallRegistry` |
| 服务端处理 | `conduit-server`：`RpcServer`、`support/RpcRequestHandler`、`support/ServiceCache` |
| 路由 / 负载均衡 / 容错 / 熔断 | `conduit-cluster`：`router/Router`+`router/DefaultRouter`、`loadbalance/*`、`support/*Cluster`、`breaker/*` |
| 注册中心 | `conduit-registry`：`Registry`、`RegistryFactory`、`Registries`、`support/AbstractRegistry`、`support/ServiceMetaCodec`、`local/InMemoryRegistry` |
| 治理 Filter 与配置 | `conduit-common`：`filter/*`、`filter/builtin/*`、`config/ConduitConfig`、`trace/TraceContext` |
| Spring 集成 | `conduit-spring`：`ConduitAutoConfiguration`、`ConduitProperties`、`ServiceExporter`、`ReferenceAnnotationBeanPostProcessor` |
| 数据模型与上下文 | `conduit-api`：`RpcRequest`、`RpcResponse`、`ServiceMeta`、`RpcContext`、`ContextSnapshot`、`RpcAttachments` |

> 排查问题时建议的阅读顺序：`ProtocolConstants` → `RpcEncoder`/`RpcDecoder` → `NettyClient`/`NettyServer` →
> `RpcInvocationHandler`/`RpcRequestHandler` → `Router`/`Cluster` → `Filter`。

