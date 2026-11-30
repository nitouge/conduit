# Conduit RPC Framework

> 一个从零设计并实现的轻量级 Java RPC 框架，用于深入理解微服务通信底层机制。

![license](https://img.shields.io/badge/license-Apache--2.0-blue)
![java](https://img.shields.io/badge/java-17-orange)
![build](https://img.shields.io/badge/build-design-lightgrey)


Conduit 是一个基于 Java 17 + Netty 实现的轻量级 RPC 框架，目标不是替代成熟 RPC 框架，而是通过完整实现 协议设计、网络通信、服务发现、动态代理、负载均衡、集群容错、SPI 扩展以及 Spring Boot 集成，深入理解一次本地方法调用如何跨越网络转换为远程调用。

## ✨ 核心特性
- **🔌 极致的可替换性**：业务代码零改动，仅通过 SPI 配置切换底层实现
    - **序列化**：JDK / JSON / Kryo / Protostuff
    - **注册中心**：Nacos / ZooKeeper / Etcd / Local
    - **负载均衡**：Random / RoundRobin / ConsistentHash
    - **集群容错**：FailFast / FailOver / FailSafe / FailBack
- **📦 自定义协议**：定长消息头 + 变长 Body，彻底解决拆包粘包问题
- **🛡️ 可靠传输**：协议版本协商（握手 + 能力协商）、GZIP 压缩、TLS 链路加密、连接池、心跳保活、断线自动重连
- **⚙️ 自研 SPI 机制**：`@SPI` + `ExtensionLoader`，按名加载 + 单例缓存 + `@Adaptive` 自适应选择 + `Lifecycle` 生命周期
- **🧩 可配置集群治理**：重试次数/退避与熔断阈值可配；支持 `@RpcReference` 字段级与 `RpcContext` 单次调用覆盖
- **🔄 同步/异步双模**：基于 `CompletableFuture` 的请求响应关联
- **🛡️ 三态熔断器**：Closed / Open / HalfOpen 自动状态流转
- **🔎 可观测性**：traceId 自动生成/跨进程透传（MDC 串联日志）、核心指标（QPS/RT/错误率/延迟分布）、可选 JSON 结构化日志
- **🌱 Spring 深度整合**：`@EnableConduit` / `@RpcService` / `@RpcReference`

> 📖 **快速开始？** 请参阅 [使用手册 USER_GUIDE.md](docs/USER_GUIDE.md)

---

## 🏗️ 整体架构

```mermaid
graph TD
  subgraph UserCode["用户代码"]
    Consumer["消费者"] -->|"@RpcReference"| Proxy["JDK 动态代理"]
    Provider["提供者实现类"] -->|"@RpcService"| Expose["服务暴露"]
  end

  Proxy --> Client["conduit-client"]
  Client --> Cluster["conduit-cluster<br/>负载均衡 / 容错 / 熔断"]
  Client --> Registry["conduit-registry<br/>Nacos / Local"]
  Cluster --> Remoting["conduit-remoting<br/>Netty 传输"]

  Expose --> Server["conduit-server"]
  Server --> Registry
  Server --> Remoting

  Remoting --> Protocol["conduit-protocol<br/>编解码"]
  Protocol --> Serialization["conduit-serialization<br/>JDK / JSON / Kryo / Protostuff"]

  style Registry fill:#e8f5e9
  style Serialization fill:#e8f5e9
```

### 核心流程

1. **调用拦截**：消费端调用接口方法，JDK 动态代理拦截并生成 `RpcRequest`
2. **服务发现**：查询 Registry 获取该服务当前可用的 Provider 节点列表
3. **选址容错**：Cluster 按负载均衡策略选节点，经熔断器过滤故障节点，失败时按策略重试（默认 FailOver）
4. **编码传输**：`RpcRequest` 序列化编码后，通过 Netty 长连接发送到 Provider
5. **反射执行**：Provider 端解码还原请求，从服务缓存取出实现类并反射调用目标方法
6. **响应回传**：执行结果编码为 `RpcResponse`，复用同一 requestId 写回连接
7. **响应关联**：Consumer 端按协议头 requestId 匹配等待中的 Future，唤醒并把结果返回调用方

---

## 🧱 模块结构

共 18 个模块（含示例聚合、集成测试与基准），严格分层，**下层绝不依赖上层**，`api` 与 `common` 处于最底层；`conduit-example`、`conduit-it`、`conduit-benchmark` 都不参与远程仓库发布。

```text
Conduit/
├── conduit-api                        # 对外契约：RpcRequest/RpcResponse/ServiceMeta + 注解
├── conduit-common                     # 公共基础：常量/工具类/异常 + SPI + Filter + trace
├── conduit-protocol                   # 自定义协议：消息头 + RpcEncoder/RpcDecoder
├── conduit-serialization              # Serializer 接口 + JDK/JSON/Kryo/Protostuff
├── conduit-registry                   # Registry 抽象 + local（无第三方客户端依赖）
├── conduit-registry-nacos             # Nacos 注册中心适配（nacos-client）
├── conduit-registry-zookeeper         # ZooKeeper 注册中心适配（Curator）
├── conduit-registry-etcd              # Etcd 注册中心适配（jetcd）
├── conduit-remoting                   # Netty 传输底座：握手/连接池/心跳/重连/TLS
├── conduit-server                     # 服务端：暴露 + 扫描 + 分发 + 注册
├── conduit-client                     # 客户端：动态代理 + 发现 + 集群 + 调用
├── conduit-cluster                    # 集群容错：LoadBalancer/Cluster/CircuitBreaker
├── conduit-spring                     # Spring 整合：@EnableConduit/@RpcService/@RpcReference
├── conduit-spring-boot-starter        # Spring Boot Starter：依赖即自动装配
├── conduit-testkit                    # 测试工具包：真实服务端/客户端夹具、注册中心替身、TLS证书
├── conduit-example                    # 示例聚合（不发布）
│   ├── conduit-demo                         # 可运行示例：api / provider / consumer（编程式）
│   └── conduit-starter-demo                 # starter用法示例（聚合）
│       ├── conduit-starter-demo-api             # 共享接口
│       ├── conduit-starter-demo-provider        # 提供者进程
│       └── conduit-starter-demo-consumer        # 消费者进程
├── conduit-it                         # 集成测试（不发布）：真实网络、多节点、跨进程、TLS
└── conduit-benchmark                  # JMH性能基准（不发布）：吞吐/延迟分布/序列化/编解码
```

| 模块 | 职责 |
| --- | --- |
| **conduit-api** | 核心数据模型 `RpcRequest` / `RpcResponse` / `ServiceMeta`，注解 `@RpcService` / `@RpcReference` / `@EnableConduit`。用户代码与各模块都依赖它。 |
| **conduit-common** | 常量、工具类（`NetUtils` / `StringUtils`）、异常体系，以及 SPI 引擎 `@SPI` + `ExtensionLoader`。 |
| **conduit-protocol** | 协议常量、消息头、编解码器 `RpcEncoder` / `RpcDecoder`。 |
| **conduit-serialization** | `Serializer` 接口（`@SPI`）+ `JdkSerializer` / `JsonSerializer` / `KryoSerializer` / `ProtostuffSerializer`。 |
| **conduit-registry** | `Registry` 接口 + `NotifyListener` + `Registries` + 零依赖 `local` 实现；本地缓存兜底与订阅幂等。 |
| **conduit-registry-nacos** | `NacosRegistry`：临时实例注册/发现/订阅；`conduit-spring`/starter 默认带上。 |
| **conduit-registry-zookeeper** | `ZookeeperRegistry`：临时节点注册、`CuratorCache` 订阅；内嵌 TestingServer 测试。 |
| **conduit-registry-etcd** | `EtcdRegistry`：租约 + 前缀 watch + 自动续租；内存 fake 测试。 |
| **conduit-remoting** | `NettyServer` / `NettyClient`、协议握手（版本/codec/压缩能力协商）、连接池、心跳保活、断线重连、TLS，以及 requestId → `CompletableFuture` 关联表。 |
| **conduit-server** | 服务暴露、`@RpcService` 扫描、服务缓存 `Map<String,Object>`、反射分发、向注册中心 `register`。 |
| **conduit-client** | JDK 动态代理、`RpcClient`、同步/异步发起调用，整合发现 + 集群 + 负载均衡 + 序列化。 |
| **conduit-cluster** | `LoadBalancer`（`@SPI`）、`Cluster`（`@SPI`）、`CircuitBreaker`。 |
| **conduit-spring** | `@EnableConduit`、`@RpcService` 自动暴露、`@RpcReference` 自动注入（`BeanPostProcessor`）、自动配置。 |
| **conduit-spring-boot-starter** | 纯依赖聚合（starter 约定）：引入即自动装配，无需显式 `@EnableConduit`。 |
| **conduit-example** | 示例聚合模块（`maven.deploy.skip=true`，不发布）：`conduit-demo`（编程式直连/Nacos/Spring 示例）+ `conduit-starter-demo`（跨两个真实 Spring Boot 进程、经 Nacos 验证 starter 自动装配）。 |
| **conduit-testkit** | 测试工具包：`TestServer`/`TestRpc` 真实服务端与客户端夹具、`TestRegistries` 注册中心替身、`TlsTestCerts` 自签证书、`Await`/`Ports`、`TestReset` 全局状态复位；使用方以 `test` 作用域依赖。 |
| **conduit-it** | 集成测试（`maven.deploy.skip=true`，不发布）：多节点负载均衡/下线/容错/熔断、TLS 端到端、provider 跑在独立 JVM 的跨进程调用。|
| **conduit-benchmark** | JMH 性能基准（`maven.deploy.skip=true`，不发布）：端到端 QPS 与延迟分布、序列化吞吐、协议编解码吞吐。 |

---

## 🧩 可替换性演示

### 换序列化

四种序列化全部实现 `Serializer` 接口并通过 `@SPI` 注册，切换只需改一行配置：

```yaml
conduit:
  protocol:
    serialization: kryo   # jdk -> json -> kryo -> protostuff，按名字加载，业务零改动
```

序列化类型 id 会写进协议头的 `codec` 字段，解码端据此用同名 `Serializer` 反序列化 —— 收发两端各自配置即可，无需在任何业务代码里硬编码。

### 换注册中心（业务零改动）

注册中心全部实现 `Registry` 接口（`register` / `unregister` / `discover` / `subscribe`），上层只面向接口编程。在 Nacos 与 Local 之间切换，业务代码一行不动，只改配置：

```yaml
# Nacos（默认，首选）
conduit.registry.type: nacos
conduit.registry.address: 127.0.0.1:8848
```

```yaml
# 切换为进程内 Local 注册中心，适合测试和同 JVM 场景
conduit.registry.type: local
```

---

## ⚙️ 常用配置

| 配置项 | 说明 | 可选值 / 默认 |
| --- | --- | --- |
| `conduit.protocol.timeout` | 调用超时（毫秒） | 默认 `3000` |
| `conduit.cluster.retries` | 失败重试次数（FailOver 生效） | 默认 `2` |
| `conduit.cluster.retry-backoff-ms` | 两次重试之间的异步退避 | 默认 `0` |
| `conduit.cluster.breaker.failure-threshold` | 连续失败多少次打开熔断 | 默认 `5` |
| `conduit.cluster.breaker.open-duration-ms` | 熔断打开后转半开的时长 | 默认 `5000` |
| `conduit.cluster.loadbalance` | 负载均衡策略 | `random`(默认) / `roundrobin` / `consistenthash` |
| `conduit.cluster.strategy` | 集群容错策略 | `failover`(默认) / `failfast` / `failsafe` / `failback` |
| `conduit.protocol.serialization` | 序列化方式 | `jdk` / `json` / `kryo`(生产推荐) / `protostuff` |
| `conduit.protocol.compress` | 压缩算法（达到阈值才真正压缩） | `none`(默认) / `gzip` |
| `conduit.transport.max-connections-per-address` | 每地址连接数上限（连接池） | 默认 `1`（单长连接复用） |
| `conduit.transport.max-in-flight-per-connection` | 每连接在途请求上限（写背压，超限快速失败） | 默认 `1024` |
| `conduit.transport.heartbeat-interval-ms` | 心跳间隔，`0` 关闭 | 默认 `30000` |
| `conduit.transport.reconnect.enabled` | 断线后台自动重连 | 默认 `true` |
| `conduit.transport.tls.enabled` | 链路加密（TLS） | 默认 `false` |
| `conduit.registry.type` | 注册中心类型 | `nacos`(默认) / `local` / `zookeeper` / `etcd` |
| `conduit.protocol.weight` | 服务节点权重 | 默认 `100` |
| `conduit.filter.trace.enabled` | traceId/spanId 自动生成、透传与 MDC 绑定 | 默认 `true` |
| `conduit.trace.sample-rate` | 追踪采样率（按 traceId 确定性哈希） | 默认 `1.0`（全采） |
| `conduit.filter.metrics.enabled` | QPS/RT/错误率/延迟分布指标 | 默认 `false` |
| `conduit.filter.structuredlog.enabled` | JSON结构化访问日志 | 默认 `false` |
| `conduit.filter.accesslog.enabled` | 文本访问日志（`CONDUIT.ACCESS`） | 默认 `true` |
| `conduit.filter.ratelimit.enabled` | 提供侧QPS令牌桶限流（`...qps` / `...global-qps`） | 默认 `false` |
| `conduit.filter.idempotent.enabled` | 提供侧按幂等键去重（`...ttl-ms` / `...max-entries`） | 默认 `true` |

> `conduit.filter.*` 等框架开关既可用 JVM 参数 `-D...`，也可写进 `application.yml`、
> 用 `--key=value` 程序参数或环境变量（`CONDUIT_FILTER_METRICS_ENABLED=true`）。

> 注册中心适配按需引入：`conduit-spring`/starter 默认带 `conduit-registry-nacos`；只用 ZK/Etcd 时可排除并引入对应模块。

---

## 🗺️ 开发路线

| 版本 | 状态 | 目标 |
| --- | --- | --- |
| **M1** | ✅ | Netty + JDK 序列化 + 动态代理 + 同步调用（直连，无注册中心），打通端到端。 |
| **M2** | ✅ | Nacos 注册中心 + 服务发现（消费者去掉写死地址）。 |
| **M3** | ✅ | SPI（`ExtensionLoader`）+ Kryo / JSON / Protostuff，序列化可替换落地。 |
| **M4** | ✅ | 异步（`CompletableFuture`）+ 负载均衡（Random/RoundRobin/ConsistentHash）+ 集群容错（FailFast/Over/Safe/Back）+ 熔断。 |
| **M5** | ✅ | Spring 集成 + 注解驱动（`@EnableConduit`/`@RpcService`/`@RpcReference`）+ `application.yml` 自动配置。 |
| **传输层加固** | ✅ | 协议版本协商、数据压缩、TLS、连接池、心跳保活、断线自动重连；CANCEL 控制帧与 deadline 传递（超时不再让下游白跑），见 [TRANSPORT.md](docs/TRANSPORT.md)。 |
| **核心扩展机制** | ✅ | `@Adaptive` 自适应扩展、`Lifecycle` 生命周期、可配置重试/退避与熔断参数。 |
| **服务治理** | ✅ | ZooKeeper/Etcd 注册中心适配；version/group/tag 路由与同机房优先；traceId 链路追踪、核心指标、结构化日志（见 [REGISTRY.md](docs/REGISTRY.md) / [CLUSTER.md](docs/CLUSTER.md) / [OBSERVABILITY.md](docs/OBSERVABILITY.md)）。 |

> 构建需 **JDK 17**（Spring Boot 3.x 要求）：`set JAVA_HOME=<jdk17>` 后 `mvn clean test`

---

## 📚 设计文档

按 **整体 → 自下而上 → 使用与工程 → 计划** 排列：先用架构/分层/流程建立地图，
再按实现的层次逐层深入（传输 → 序列化 → SPI → 注册 → 集群 → Spring → 观测），
最后是使用手册、设计问答与工程实践。

| 文档 | 内容 |
| --- | --- |
| [ARCHITECTURE.md](docs/ARCHITECTURE.md) | **整体架构**：模块划分与职责、依赖方向、核心数据模型、线程模型 |
| [LAYERS.md](docs/LAYERS.md) | **三层模型导读**：Transport → Invocation → Governance，知识点 ↔ 代码位置 ↔ 覆盖状态 |
| [FLOW.md](docs/FLOW.md) | **流程总览**：端到端时序、决策层（发现→路由→容错→熔断）、同步/异步、协议帧、pipeline、请求生命周期与取消、Filter 链、Spring 启停 |
| [TRANSPORT.md](docs/TRANSPORT.md) | **传输与协议**：18 字节帧与字节偏移、版本协商、压缩、心跳、连接池 + 写背压、断线重连、TLS、取消与 deadline |
| [SERIALIZATION.md](docs/SERIALIZATION.md) | **序列化**：`Serializer` SPI、codec id 映射、四种实现的取舍与安全边界 |
| [SPI.md](docs/SPI.md) | **扩展机制**：`@SPI` + `ExtensionLoader`（命名扩展、`@Adaptive` 自适应、生命周期） |
| [REGISTRY.md](docs/REGISTRY.md) | **服务发现**：抽象与缓存兜底、Nacos/ZK/Etcd 适配、接口级 vs 应用级 |
| [CLUSTER.md](docs/CLUSTER.md) | **路由与容错**：version/group/tag 路由与同机房优先、负载均衡、重试与幂等、熔断 |
| [SPRING.md](docs/SPRING.md) | **Spring 集成**：自动配置、注解驱动、配置项全表、启动/停机时序 |
| [OBSERVABILITY.md](docs/OBSERVABILITY.md) | **可观测性**：traceId/spanId 与采样、指标、结构化日志、开关 |
| [USER_GUIDE.md](docs/USER_GUIDE.md) | **使用手册**：引入坐标、三种用法、配置项、序列化/容错/异步/取消与 deadline |
| [DESIGN_FAQ.md](docs/DESIGN_FAQ.md) | **设计问答**：为什么这么设计（requestId 在头、Future 不持久化、取消/deadline、背压、路由、SPI 缓存、trace 透传…） |
| [TESTING.md](docs/TESTING.md) | **测试体系**：单元/testkit/集成测试/基准四层职责与写法约定 |
| [BENCHMARK.md](docs/BENCHMARK.md) | **性能基准**：JMH 方法说明、实测吞吐/延迟分布、瓶颈分析与优化方向 |
| [ROADMAP.md](ROADMAP.md) | **开发路线**：M1~M5 里程碑与当前状态 |
| [BACKLOG.md](BACKLOG.md) | **待办**：已完成能力清单 + 未来增强（泛化调用、Javassist 代理、配置中心、应用级发现、SkiffRegistry） |

---

## 🤝 参与贡献

欢迎 Issue / PR，流程与规范见 [CONTRIBUTING.md](CONTRIBUTING.md)；版本变更记录见 [CHANGELOG.md](CHANGELOG.md)。

---

## 📄 License

[Apache-2.0](LICENSE)
