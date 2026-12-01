# Conduit 设计问答（DESIGN FAQ）

> 这份文档回答的是「**为什么这么设计**」，不是「怎么用」。怎么做见
> [USER_GUIDE.md](USER_GUIDE.md)，链路顺序见 [FLOW.md](FLOW.md)，
> 各子系统细节见 [TRANSPORT.md](TRANSPORT.md) / [CLUSTER.md](CLUSTER.md) /
> [REGISTRY.md](REGISTRY.md) / [SPI.md](SPI.md) / [OBSERVABILITY.md](OBSERVABILITY.md)。

---

## 1. 调用模型（Invocation）

### 1.1 为什么 requestId 放协议头，而不放 `RpcRequest` body？

因为它是「信封上的编号」，必须在**反序列化之前**就能读到，而反序列化本身又要靠头里的 `codec`——
把 id 放进 body 会造成循环依赖（先要知道 codec 才能读 body，先要读 body 才能拿到 id）。

还有两个直接原因：心跳帧**没有 body**（`length=0`），需要 id 的帧类型比需要 body 的多；
以及取消帧要复用「被取消请求的 id」，这条通路必须与业务 payload 无关。

实现上：`RpcMessage#getRequestId` / `NettyClientHandler#channelRead0` 直接按头里的 id 唤醒
`PendingRequests` 中的 future，一次反序列化都不参与。

### 1.2 为什么用 `CompletableFuture`，而不是 `CountDownLatch` 或纯回调？

`CountDownLatch` 是「一次性的线程闸门」：它不携带结果（还得配一个 `AtomicReference`）、不能链式组合、
超时只能返回 boolean 让你自己收尾、也无法直接作为异步方法的返回值交给调用方。
`CompletableFuture` 一个对象同时承担四件事：**等待完成、携带结果或异常、超时调度、链式回调**——
正好是 RPC 请求的完整生命周期。

所以框架内部统一用它表达「结果还没到」：同步调用只是 `future.get(预算)` 的特例，
异步调用把同一个 future 直接返回。`FilterChain` 也返回 future，让同步/异步共用一条链。

### 1.3 Future 为什么不需要持久化（不用数据库/Redis）？

Future 是**内存级、一次性的等待对象**：它的生命周期就是「发出请求 → 收到响应」这几百毫秒，
响应一到它就消失。持久化它既没有意义（它绑定在 JVM 的 completion 栈上，无法序列化），
也会把微秒级的内存操作变成毫秒级的网络 IO，直接把 p99 拉高。

真正需要「不丢」的是别的东西——比如失败后的重试任务（`FailbackCluster` 的后台队列）、
幂等去重记录（`IdempotentFilter` 的 TTL 表）。这些属于集群/治理层，与传输层的在途表是两回事。
需要跨进程、跨实例的保证时，才引入 Redis/DB（见 5.3 对幂等的说明）。

### 1.4 为什么 Future 不会泄漏？

客户端在 `PendingRequests` 里登记 future，并**保证每条登记都有出口**——出口不止一个：

| 出口 | 触发 |
| --- | --- |
| 正常响应 | `NettyClientHandler#channelRead0` 按 id `complete` |
| 超时 | `conduit-client-timeout` 调度线程到点 `completeExceptionally`，并下发 CANCEL |
| 写失败 / 背压拒绝 / 取连接失败 | `NettyClient#send` 内的失败分支 |
| 连接断开 | `NettyClientHandler#channelInactive` 遍历该连接的在途集合批量失败 |
| 客户端关闭 | `NettyClient#close` 批量失败 |

服务端对称地有 `ServerCallRegistry`，出口是「完成 / CANCEL 帧 / deadline 到点」三条，
取消或完成都会 `remove`，所以两端都不会越积越多。

### 1.5 为什么超时要额外发一帧 CANCEL，而不是「客户端不等就算了」？

因为「不等」是客户端单方面的决定，服务端并不知道：它还在执行业务方法、还可能写数据库。
上游一次超时会在下游放大成一串白跑的长尾请求。

所以超时/放弃时下发 `TYPE_CANCEL`（带原因：客户端超时 / 调用方放弃 / deadline 到点），
服务端 `ServerCallRegistry` 按「连接 + requestId」找到在途调用并 `interrupt` 业务线程。
**取消是单向通知**：对端取消不回响应（它已经不收了），本地 deadline 中止才回一帧错误说明原因。

### 1.6 为什么 deadline 用「绝对时间」，而不是「剩余时长」？

剩余时长每经过一跳都会被重置：A 给 B 发「还能等 1s」，B 收到时已经过去 200ms，
它若原样传给 C「还能等 1s」，C 就会比 A 多等 200ms，最后一跳永远比第一跳晚。

用**绝对时间**（epoch 毫秒）就没有这个问题：每一跳取 `min(上游 deadline, now + 本地超时)`，
时间只会**单调收敛**。客户端本地等待、每次重试的传输超时都用 `RpcAttachments.budgetMillis`
算出的剩余预算——上游放弃了，下游不会继续跑。

---

## 2. 代理与 IoC

### 2.1 为什么用 JDK 动态代理，而不是 CGLIB？

RPC 的 stub 代理的**永远是接口**（`@RpcReference` 字段必须声明成接口），JDK Proxy 正是为此设计的；
CGLIB 靠「继承目标类生成子类」，而客户端根本没有实现类可以继承。

另外 JDK Proxy 零依赖、启动快；CGLIB 要额外 jar，且对 `final` 类/方法无能为力。
代价是**必须要有接口**——这也是「类代理（Javassist，`ProxyFactory` SPI）」被列进
[BACKLOG §10.1](../BACKLOG.md) 的原因。

### 2.2 一个 `InvocationHandler` 怎么能代理任意接口？

因为 `InvocationHandler#invoke(Object proxy, Method method, Object[] args)` 的入参是完全泛化的：
`method` 是反射对象，自带接口名、方法名、参数类型——刚好是 `RpcRequest` 需要的全部字段。
所以 `RpcInvocationHandler` 的逻辑与具体接口无关：把 `Method` 翻译成 `RpcRequest`，交给下游链路。

`Proxy.newProxyInstance` 在运行时生成实现类，把该接口的所有方法调用路由到同一个 `invoke`，
这就是「一个 Handler 代理任意接口」的机制。

### 2.3 为什么 MyBatis / Feign 这类框架都是同一个套路？

它们面对的是同一类问题：**用户只写接口，框架把「接口方法调用」变成某种 IO**。
JDK Proxy + InvocationHandler 是这个问题的通用解：

| 框架 | `invoke` 里做的事 |
| --- | --- |
| MyBatis | 找到 `MappedStatement`，执行 SQL |
| Feign | 拼 HTTP 请求，交给底层客户端 |
| Conduit | 构造 `RpcRequest`，走 Filter 链 + Cluster + Netty |

### 2.4 为什么 Provider 不直接 `new` 实现类？

`ServiceCache` 里存的是**运行时对象**（`Object impl`），由 `RpcServer#export` 或 Spring 的
`ServiceExporter` 注入。直接 `new` 会：换实现要改源码、测试没法注入 mock、
Spring 的生命周期与 AOP 代理全部失效。

这也是「面向接口 + SPI」的前提：上层只认接口，实现从外部来。

---

## 3. 传输（Transport）

### 3.1 为什么要复用长连接？现在为什么还有连接池？

一次 TCP 三次握手 ~1ms，TLS 再加 ~10ms；RPC 调用本身可能只有几百微秒。
每次调用新建连接，连接开销会超过业务处理时间。所以同一地址默认**复用一条长连接**，
用 `requestId` 在应用层做多路复用。

但「一条连接」不是写死的：`ConnectionPool` 支持每地址多条（`max-connections-per-address`），
按**在途请求数最少**选连接、建链单飞（并发建链共享同一个 future）、闲置回收，
并且只有握手成功的连接才进池。真正发请求前还要过写背压闸门（见 3.4）。

### 3.2 为什么心跳是 30 秒、读空闲是 90 秒？

这两个值的取舍是「别太频繁浪费带宽」与「要短于 NAT/防火墙空闲超时」之间的折中：

- 客户端**写空闲 30s** 发一次 PING：多数运营商/云厂商的 NAT 空闲超时在 60s~5min，30s 足够覆盖；
- 客户端**读空闲 90s** 判对端失联（= 3 个心跳周期），给网络抖动留出容忍窗口；
- 服务端**读空闲 60s**（= 2 个心跳周期）没收到任何帧就关连接，回收半开连接。

这三个值都可配（`conduit.transport.heartbeat-interval-ms` / `read-idle-timeout-ms` /
`conduit.transport.server.reader-idle-timeout-ms`），且启动时会校验「读空闲必须大于心跳间隔」，
否则正常心跳间隙就会被误判为失联。

### 3.3 为什么业务不能跑在 EventLoop 上？

EventLoop 是一个线程服务多条连接的**多路复用调度器**：一条慢业务会阻塞它管理的**所有** Channel
的读写，还会延误它调度的心跳——对端因此误判连接已死。

所以服务端在 I/O 线程里只做「解码 → 分流（CANCEL / deadline 预检）→ 派发」，
真正的反射调用进 `conduit-biz` 业务池（有界队列 + AbortPolicy，池满立刻回「服务繁忙」）；
客户端的异步结果映射进 `conduit-async-cb` 回调池，避免用户回调阻塞 I/O 线程。

### 3.4 为什么客户端要做写背压？

服务端变慢时，请求不会消失，只会**换个地方堆积**：先堆 Netty 出站缓冲，再堆在途请求表，
最后把客户端内存吃干净——而这些请求大概率已经超时，纯属浪费。

所以写之前先过闸：单连接在途请求数达到上限（默认 1024），或 `channel.isWritable()` 为 false
（出站缓冲超过高水位 64KB）时，**立刻失败**并计入 `getBackpressureRejections()`，
而不是继续往缓冲里塞。快速失败让调用方马上能决策（降级/换节点/熔断），而不是陪跑到超时。

---

## 4. 协议

### 4.1 协议怎么支持版本升级？

靠**连接建立时的版本协商**，而不是靠"猜"：

1. 客户端在 `HANDSHAKE` 帧里提议自己支持的最高版本；
2. 服务端在 `[MIN_SUPPORTED_VERSION, MAX_SUPPORTED_VERSION]` 与提议之间取**交集最高版**回 `HANDSHAKE_ACK`；
3. 无交集则回 `HANDSHAKE_REJECT`（明确原因）并断链——「礼貌拒绝」比静默断连好排障。

因此**未来客户端连老服务端会平滑降级**（v9 → v1），而过旧客户端会被明确拒绝。
握手同时协商 codec 与压缩算法，避免「协商前不知道该用哪个序列化器」的死循环。

演进规则：新增取值（codec / compress / type）只加常量与分支，头布局不动；
真要改头布局，就抬 `MAX_SUPPORTED_VERSION` 并让两端在握手期决定走哪套编解码。
`type` 字段就是预留的「扩展位」——取消帧就是这么加进来的（`TYPE_CANCEL=7`）。

### 4.2 为什么 `type/codec/compress` 放头里，而不是塞进 body？

因为这三件事决定「body 怎么解」，必须在解析 body **之前**就能读到：
`type` 决定反序列化成请求还是响应（控制帧甚至不反序列化），`codec` 决定用哪个序列化器，
`compress` 决定是否要先解压。塞进 body 就成了「要先解压/反序列化才知道怎么解压/反序列化」。

代价是每帧多 3 字节，换来的是解码零反射、可预测、可扩展。

### 4.3 为什么不用 HTTP/2（gRPC 那套）？

因为本项目的定位是**内网服务间调用**，而 HTTP/2 的优势（浏览器直连、穿透 HTTP 代理、流式语义、
生态工具）在这个场景里基本用不上，代价却是实打实的：帧类型多（HEADERS/DATA/SETTINGS/GOAWAY）、
抓包调试要专用工具、小包场景下帧头开销可能超过自定义协议。

不换的另一个理由：HTTP/2 会把「请求-响应关联」交给 Stream ID，等于把 `requestId` 这层抽象
从应用层挪到协议层，注册中心/容错/路由这几层虽然不受影响，但**协议层要重写**，
换来的收益却与当前定位无关。

真要对外开放，正确做法是在前面加一个 HTTP/2 网关，**网关内部仍用这套自定义协议**调后端。

---

## 5. 治理（Governance）

### 5.1 为什么 FailOver 要排除已失败的节点？熔断为什么不算重试预算？

不排除的话，负载均衡很可能把下一次重试又选回同一个坏节点，`retries+1` 次尝试就退化成
「在同一个节点上失败 N 次」，预算烧完了，别的健康节点一次都没试。

所以 `FailoverCluster` 每轮把已选节点从候选副本里移除，保证「最多打 N 个**不同**节点」。

熔断打开的节点更特殊：**根本没有发起远程调用**（`CircuitBreaker#allowRequest` 直接拒绝），
它是「本地快速跳过」，不该算一次真实尝试——否则节点一多，预算会被熔断节点吃光。
所以 `CircuitOpenException` 不增加 attempts、也不退避，直接换下一个候选。

### 5.2 注册中心挂了，为什么还能调用？

因为注册中心是「变更通知者」，不是调用链路上的强依赖：`AbstractRegistry#discover` 每次成功都会
把结果写进本地缓存；后端不可用时 catch 住异常、返回最后一次已知列表，调用方完全无感。

两个细节：**只缓存非空结果**（防止「提供者全下线」的空事件把兜底数据毒化），
以及**订阅幂等**（每个服务只向后端注册一个监听器，多个业务 listener 在本地 fan-out），
避免同一接口被多个引用时在 Nacos/ZK 上累积 watcher。

### 5.3 灰度路由怎么实现？

不是「按比例随机分」，而是**先收窄候选、再选**：`discover → Router.route → LoadBalancer.select`。

- 提供侧用 `@RpcService(version/tag/zone)` 把「我是哪个版本、打了什么标签、在哪个机房」注册出去；
- 消费侧用 `@RpcReference(version/group/tag)` 或单次调用的
  `RpcContext` attachment（`conduit.tag` / `conduit.version` / `conduit.zone`）声明期望；
- `DefaultRouter` 对 version/group/tag 做**硬过滤**（没有匹配就报错，不回退全量，
  否则流量会悄悄打到错的版本上），对 zone 做**软优先**（同机房有实例就只去同机房）。

**比例灰度**（10% 流量走新版本）不放在框架里：入口（网关/定时任务）按比例决定这次调用带不带
`conduit.tag=gray` 即可。想按用户 ID 哈希分流，就自己实现一个 `Router` 并注册到 SPI。

### 5.4 一致性哈希为什么要 160 个虚拟节点？

真实节点只有 3~10 个时，直接把节点映射到哈希环上分布极不均匀——个别节点可能吃掉 80% 的流量。
把每个真实节点复制成 N 个虚拟节点（`host:port#0` … `#159`）散布到环上，占位点更密，分布才均匀。

3 个节点时分布标准差已能压到 5% 以内，再往上收益边际递减，而 `TreeMap` 的内存与 `tailMap` 查询成本继续增长。

取舍：环按候选集指纹缓存，只在实例上下线时重建；路由键用只依赖值与类型名的稳定编码
（不再用 `Arrays.deepToString(args)`——它会把 POJO 的身份哈希拼进键，换个实例就漂节点）。
代价是没重写 `toString` 的 POJO 只按类名参与路由，分布会粗一点；要按字段亲和，
就给它实现 `toString`，或传一个显式的亲和键。

---

## 6. 扩展机制（SPI）

### 6.1 为什么自己实现 SPI，不用 JDK `ServiceLoader`？

`ServiceLoader` 有三个硬伤：只能遍历全部实现、不能按名字取某一个；没有单例缓存，
每次 `load()` 都产生新实例；配置文件只能写类名，没有 `name=实现类` 的映射。

`ExtensionLoader` 只补这三件事：`getExtension(name)` 按名取单例、配置文件 `META-INF/rpc/<接口全名>`
里写 `name=实现类`、加载结果缓存。`@Adaptive` 是**运行时**按 attachment 选实现的代理；
「按条件自动启用」的隐式激活、以及 SPI 内部 IoC/AOP 则明确不做——保持可读。

### 6.2 ExtensionLoader 为什么要缓存几层？线程安全怎么保证？

四张缓存，各对应一种开销：

| 缓存 | 缓存什么 | 不缓存的代价 |
| --- | --- | --- |
| `LOADERS`（静态） | 每个接口一个 `ExtensionLoader` | 每次取 loader 都 new，下面三层全丢 |
| `nameToClass` | `name → Class` | 每次 `getExtension` 都要读配置文件 + `Class.forName` |
| `instances` | `name → 单例对象` | 每次 `newInstance()`，序列化器/负载均衡器被反复构造 |
| `adaptiveExtensions` | `name → @Adaptive 代理` | 每次调用都新建动态代理 |

线程安全：四张都是 `ConcurrentHashMap`，创建路径用「无锁快路径 + 双重检查」——
`LOADERS` 用 `computeIfAbsent`；`getExtension` 先读 `instances`，未命中再进 `synchronized` 复查后创建；
配置解析用 `volatile configLoaded` + 双重检查锁，解析只发生一次，退出临界区后的写入对后续无锁读可见。

`instances` 还带来一个语义保证：**同一扩展名在整个应用生命周期内是同一个对象**，
扩展实现因此可以放心持有本地状态（计数器、缓存等）。

---

## 7. 可观测性

### 7.1 traceId / spanId 是怎么透传的？为什么不用协议头？

用 `RpcRequest.attachments`（`Map<String,String>`）传，理由和 1.1 相反：
追踪字段**不参与解码决策**，放 body 的 payload 里天然跨 codec、跨语言、不污染协议头，
代价只是要反序列化后才能读——而框架本来就要反序列化。

模型是**每跳一个 span**：消费侧每次发起调用新建 `spanId`，`parentSpanId` 取「本线程当前正在服务的
span」，所以服务内部再调下游时父子关系自然延伸；提供侧直接采用请求里的 spanId 作为本线程的当前 span。
采样只在根调用决定一次（按 traceId 确定性哈希 + `conduit.trace.sample-rate`），
结论写进 `conduit.trace.sampled` 沿链透传——同一 traceId 在任何服务上结论一致，不会出现半截链路。

MDC 里同时绑 `traceId / spanId / parentSpanId`，日志模板加上就能串。
跨线程（自建线程池）用 `ContextSnapshot.capture().wrap(...)` 显式传播；
消费侧异步调用的结果在发起线程的上下文快照里完成，所以调用方的 `thenApply` 也能读到。
