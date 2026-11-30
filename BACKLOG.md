# Conduit — Backlog（后续增强 + 硬化清单）

## 状态与工作量说明

- 待办: `- [ ]`
- 进行中: `- [~]`
- 完成: `- [x]`
- 工作量标注: `S` (小) / `M` (中) / `L` (大)

## 设计原则

- 面向接口: 所有核心模块均定义清晰的接口契约，隔离底层实现。
- SPI 机制: 核心组件通过 SPI 动态加载，支持开箱即用与自定义扩展。

---

## 1. Protocol

- [x] 协议版本协商 `S` — 握手帧（HANDSHAKE/ACK/REJECT）+ 版本取交集最高版 + 逐帧版本校验；未来版本平滑降级、能力（codec/压缩）协商
- [x] 数据压缩支持 `M` — GZIP + 压缩阈值（默认1024B）+ 握手能力协商 + 解压炸弹防护
- [x] 链路加密传输 `L` — TLS（JDK SslProvider）+ 默认HTTPS主机名校验 + PEM/keystore 支持

> 帧格式、握手协商与压缩细节见 [docs/TRANSPORT.md](docs/TRANSPORT.md)。

## 2. Transport

- [x] 连接池管理 `M` — 每地址连接池：按在途负载选连接、单飞建链、后台扩容到上限、闲置回收
- [x] 心跳保活机制 `S` — 客户端PING / 服务端PONG + 两端读空闲探活，半开连接可被及时发现
- [x] 断线自动重连 `M` — 指数退避后台重连（成功即停/达上限放弃），按需建链兜底；在途请求断链即快速失败

> 连接池、心跳、重连与 TLS 设计见 [docs/TRANSPORT.md](docs/TRANSPORT.md)。

## 3. SPI

- [x] 自适应扩展加载 `M` — `@Adaptive` + `getAdaptiveExtension()` 代理：按 Map/`RpcRequest.attachments` 的 key 每次调用动态选实现，未取到回退默认；Cluster/LoadBalancer 已接入，可用 `RpcContext` 的 `cluster`/`loadbalance` attachment 单次覆盖
- [x] 组件生命周期管理 `M` — `Lifecycle`（init/destroy）+ ExtensionLoader 自动初始化/销毁、`destroyExtension/destroyAll/shutdownAll` 与 JVM 关闭钩子

> 扩展点清单、自适应加载与生命周期见 [docs/SPI.md](docs/SPI.md)。

## 4. Cluster

- [x] 故障自动转移 `M` — Failover 失败自动切换其它节点、熔断节点快速跳过（不消耗重试预算），重试/退避按调用配置
- [x] 重试策略配置 `S` — `@RpcReference(retries/retryBackoffMs)` + `conduit.cluster.retries/retry-backoff-ms` 全局配置；`ClusterOptions` 随调用传入
- [x] 熔断器机制 `L` — 节点级三态熔断 + `CircuitBreakerOptions`（阈值/打开时长）可配置 + 注册表 `state/reset/configure`

> 负载均衡、容错策略与熔断状态机见 [docs/CLUSTER.md](docs/CLUSTER.md)。

## 5. Registry

- [x] Nacos 注册中心适配 `M` — 拆分为独立 `conduit-registry-nacos`（核心仅保留抽象+local）；Spring/starter默认带上
- [x] ZooKeeper 注册中心适配 `M` — 新增 `conduit-registry-zookeeper`：Curator临时节点(PersistentNode) + CuratorCache；内嵌 TestingServer 测试
- [x] Etcd 注册中心适配 `M` — 新增 `conduit-registry-etcd`：jetcd租约+前缀watch+自动续租；内存fake测试

> 注册中心抽象、缓存兜底与各适配实现见 [docs/REGISTRY.md](docs/REGISTRY.md)。

## 6. Observability

- [x] 分布式链路追踪 `L` — `TraceFilter` 自动生成/透传 traceId + MDC；`RpcContext.getTraceId/setTraceId`；默认开启
- [x] 核心指标采集 `M` — `MetricsFilter` 统计QPS/成功失败/平均/最大/最小/延迟分桶与分位估算；默认关闭、按需开启
- [x] 结构化日志输出 `S` — `StructuredLogFilter` 输出 JSON 访问日志（`CONDUIT.ACCESS.JSON`）；默认关闭

> traceId、指标、结构化日志与开关配置见 [docs/OBSERVABILITY.md](docs/OBSERVABILITY.md)。

## 7. Benchmark

- [x] QPS 吞吐量基准测试 `M` — 新增 `conduit-benchmark`（JMH）：端到端 4 线程并发吞吐（jdk/kryo 对比）
- [x] 延迟分布基准测试 `M` — 同一基准以 SampleTime 模式输出 p50/p90/p95/p99/p99.9/p100 分位
- [x] 序列化性能基准测试 `S` — 四种序列化 × small/large 报文的序列化/反序列化吞吐与编码体积；另含协议编解码（不压缩 vs gzip）

> 基准方法、实测数据与后续优化方向见 [docs/BENCHMARK.md](docs/BENCHMARK.md)。

## 8. 测试体系

- [x] `conduit-testkit` 测试夹具 `M` — `TestServer`/`TestRpc` 真实夹具、`TestRegistries` 替身、`TlsTestCerts` 自签证书、`Await`/`Ports`、`TestReset`
- [x] `conduit-it` 集成测试 `M` — 多节点负载均衡/下线/容错/熔断、TLS 端到端、provider 在独立 JVM 的跨进程调用
- [x] `conduit-benchmark` 性能基准 `M` — 见 §7 与 [docs/BENCHMARK.md](docs/BENCHMARK.md)
- [x] 阶段一 基本正确性 `M` — 协议编解码/序列化边界/请求响应匹配(`PendingRequestsTest`)/超时/连接管理/SPI 均有专项用例
- [x] 阶段二 分布式正确性 `L` — `MultiJvmRegistryIntegrationTest`：2 个 provider JVM + Nacos + consumer JVM，验证注册发现、跨进程调用、roundrobin、优雅下线收敛、重启恢复（`-Dit.distributed=true` 开启）
- [x] 阶段三 工程质量 `M` — JMH 基线；`LinearizabilityChecker`（Wing & Gong）+ `InMemoryRegistryLinearizabilityTest`；Chaos 三场景（进程崩溃/变慢/重启）

测试层次、三阶段覆盖与写法约定见 [docs/TESTING.md](docs/TESTING.md)。

## 9. 分层能力缺口（Transport / Invocation / Governance）

按 [docs/LAYERS.md](docs/LAYERS.md) 的三层模型盘点后，剩余缺口：

- [x] 请求取消与 deadline 传递 `M` — `TYPE_CANCEL` 控制帧（body 1 字节原因）+ 服务端 `ServerCallRegistry` 中断在途线程；deadline 以绝对时间写进 attachments，逐跳取 `min(上游, now+本地超时)`，服务端到点自我中断、已过期请求不占业务线程；客户端本地等待与每次重试的传输超时都用剩余预算
- [x] 路由规则 `M` — `ServiceMeta` 增加 version/group/tag/zone 并随注册中心发布（Nacos metadata / ZK 节点数据 / Etcd value）；新增 `Router` SPI，`discover → route → loadbalance`：version/group/tag 硬过滤、zone 软优先，硬过滤为空直接报错；`@RpcService`/`@RpcReference` 与 `RpcContext` attachment 双向支持
- [x] QPS 限流 `S` — 新增 `RateLimitFilter`（令牌桶：方法级 + 全局限额，qps/burst 可配），与 `ActiveLimitFilter` 分工为「挡瞬时尖峰 / 挡在途堆积」，均快速失败；提供侧生效
- [x] 重试幂等 `M` — 消费侧 `IdempotencyFilter` 为每次逻辑调用生成幂等键（failover 重放复用同一个键），提供侧 `IdempotentFilter` 按键去重（已完成返回缓存、执行中挂同一 future、失败不缓存，TTL/条目数封顶）；去重表是进程内的，跨节点重复仍需集中式存储
- [x] 追踪 span 化与采样 `M` — 每跳新建 `spanId`、`parentSpanId` 取本线程正在服务的 span（父子关系跨服务延伸）；`conduit.trace.sample-rate` 按 traceId 确定性哈希采样、结论沿链透传；新增 `ContextSnapshot` 支持异步线程显式传播，消费侧异步回调自动带上下文；MDC 绑定 traceId/spanId/parentSpanId，文本/JSON 访问日志均输出 spanId
- [x] 客户端写背压 `S` — 写之前过闸：单连接在途请求上限（默认 1024）+ channel 可写性（写缓冲高低水位，默认 64KB/32KB），超限立即 `RpcException("背压：...")` 快速失败并计入 `getBackpressureRejections()`，不再无限堆积

---

## 10. 未来增强（尚未实现）

> 本节的条目来自历次规划稿的合并整理；已完成项已并入上面 §1–§9，不在此重复。
> 工作量：`S` 小 / `M` 中 / `L` 大。

### 10.1 功能增强

- [ ] 泛化调用（`GenericService`）`M` — 消费方不依赖接口 jar，按「接口名 + 方法名 + 参数类型」调用；参数/返回值走 Map/POJO 的通用表示。落地时与 attachments、序列化白名单一起考虑
- [ ] Javassist 代理（`ProxyFactory` SPI）`M` — 现有 `RpcClientProxy` 只支持 JDK 动态代理（必须有接口）；引入 `ProxyFactory` 扩展点后可代理无接口的类，也便于后续做方法级缓存
- [ ] 配置中心 / 动态配置下发 `L` — 目前所有 `conduit.*` 配置在启动时读取（`ConduitConfig` 每次读源，但 filter/桶等快照在首次装载时就固化），改配置需重启；接 Nacos/Apollo 后支持热更新与灰度开关
- [ ] 应用级服务发现 / 实例元数据 `S`（元数据）/ `L`（应用级） — 当前是接口级（`serviceName` = 接口全名，一次 discover 一个接口）；应用级发现按「应用名 + 实例元数据」聚合，能让 `conduit.application.name` 真正参与发现
- [ ] SkiffRegistry `L` — 用自研 Raft KV（Skiff）做注册中心，验证「注册中心 SPI 可替换」的极限场景；依赖 Skiff 侧先补齐 lease/前缀 watch 原语

### 10.2 已评估但暂不采用的方案

- **协议 v2：16 字节头（`magic2 + version1 + flags1 + requestId8 + length4`）** — 省 2 字节，但需要位运算拆解、子字段取值范围受限、可读性下降；当前 18 字节布局保持不动，取舍见 [docs/TRANSPORT.md](docs/TRANSPORT.md) §2
- **把「发起一次调用」收敛成显式 `Invoker` 抽象** — 现在 `FilterChain` 的链尾终端就承担了这个角色（消费侧 = 集群容错 + 负载均衡，提供侧 = 反射调用），再加一层抽象会增加分层，与本项目「拒绝多层分层」的取舍冲突

---

## 建议落地顺序

1. 基础通信层: 优先完善 Transport 与 Protocol，确保底层通信稳定可靠。**（已完成，设计见 [docs/TRANSPORT.md](docs/TRANSPORT.md)）**
2. 核心扩展机制: 落地 SPI 与 Cluster 基础能力，支撑上层业务扩展与高可用。
3. 服务治理: 接入 Registry 与 Observability，实现服务发现与可观测性。
4. 性能验证: 最后执行 Benchmark，基于真实数据指导后续优化。**（已完成，方法、实测数据与优化方向见 [docs/BENCHMARK.md](docs/BENCHMARK.md)）**
5. 测试基建: 沉淀可复用夹具与真实网络/跨进程集成测试。**（已完成，见 [docs/TESTING.md](docs/TESTING.md)）**
