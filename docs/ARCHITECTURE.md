# Conduit 架构总览

Conduit 是一个 Java RPC 框架，用最朴素的方式，把一个微服务 RPC 框架真正需要的核心能力从零实现一遍——自定义协议、SPI 扩展、动态代理、序列化、注册中心、集群容错、异步调用、Spring 整合。它不追求复杂功能，而追求**看得懂、改得动、能跑通**。

本文是整个框架的"地图"：先讲清楚我们要做什么、不做什么，再给出模块划分、依赖关系、核心数据模型、调用流程与线程模型。各子系统的细节（协议字节布局、SPI 加载、注册中心实现、序列化、集群容错等）在对应的专题文档中展开，本文只引用它们的接口名。

---

## 目录

- [1. 设计目标与非目标](#1-设计目标与非目标)
  - [1.1 设计目标](#11-设计目标)
  - [1.2 非目标](#12-非目标)
- [2. 模块划分与职责](#2-模块划分与职责)
- [3. 模块依赖图](#3-模块依赖图)
- [4. 核心数据模型](#4-核心数据模型)
  - [4.1 RpcRequest](#41-rpcrequest)
  - [4.2 RpcResponse](#42-rpcresponse)
  - [4.3 ServiceMeta](#43-servicemeta)
  - [4.4 为什么 requestId 不放进 RpcRequest 体](#44-为什么-requestid-不放进-rpcrequest-体)
- [5. 调用流程](#5-调用流程)
  - [5.1 Provider 启动与服务暴露](#51-provider-启动与服务暴露)
  - [5.2 Consumer 启动与服务引用](#52-consumer-启动与服务引用)
  - [5.3 一次完整的远程调用](#53-一次完整的远程调用)
- [6. 线程模型](#6-线程模型)
- [7. 保留什么，简化掉什么](#7-保留什么简化掉什么)

---

## 1. 设计目标与非目标

### 1.1 设计目标

Conduit 的设计哲学只有一句话：**保持简单，但把"可替换"做到底。**

1. **做一个小而完整的 RPC 框架，而不是又一个重量级框架。**
   成熟 RPC 框架动辄 20 万行代码、十几层抽象、几十个模块。Conduit 的目标规模是 **1~2 万行**，能少则少：
   只保留"跑通一次远程调用真正需要"的那几层，读者应该能在一两个周末内把整个框架从头读懂。

2. **可替换是整个框架的灵魂。** 两个维度必须做到运行时可插拔，且换实现时业务代码零改动：
   - **序列化可替换**：JDK / JSON(Jackson) / Kryo / Protostuff，通过协议头的 `codec` 字段标识，按 SPI 名加载。M1 默认 JDK（最容易跑通），**生产推荐默认 Kryo**。
   - **注册中心可替换**：Nacos（首选，先实现）/ ZooKeeper / Etcd，统一抽象为 `register / unregister / discover / subscribe` 四个能力。
   - 实现"可替换"的唯一手段就是：**面向接口编程 + SPI 加载**。框架内部与业务代码 **绝不 `new` 具体实现**，一律通过 `ExtensionLoader` 按名字拿扩展。换实现 = 改一行 SPI 配置 + 换一个 Maven 依赖。

3. **直接、可读、可教学。** 协议是定长头 + 变长体；SPI 只做"按名加载命名扩展 + 缓存单例"；代理用 JDK 动态代理；调用链路一眼能看到头。没有为了通用性而堆砌的间接层。

4. **端到端可运行。** `conduit-demo` 提供 api / provider / consumer 三个可直接跑起来的示例，每个开发阶段（M1~M5）都能跑通一条完整链路。

### 1.2 非目标

为了守住规模与可读性，以下能力 **明确不做**（如确有需要，仅作为"可选后续"提及）：

- **只做一套协议**：不做 gRPC/Triple 这类基于 HTTP/2 的第二套协议，不做多协议并存，
  也不引入"把一切都建模成 URL 在层间传递"的总线模型。
- **接口级服务发现**：只做接口级（服务级）注册与发现，`serviceName` **恒为接口全名**；
  version/group/tag/zone 作为 `ServiceMeta` 的**实例属性**发布，由消费侧 `Router` 过滤（不拼进 serviceName）。
  **不做应用级服务发现 + 元数据中心**（取舍见 [REGISTRY.md](REGISTRY.md) §7）。
- **不做元数据中心 / 配置中心 / 服务自省**：接口方法元数据不上报；配置在启动时读取，
  改配置需重启（`conduit.*` 走 Spring 绑定，filter/trace/router 开关走 `ConduitConfig` 统一入口）。
- **不做 QoS 运维命令、管理控制台、Mesh/Sidecar 接入**。
  **流量染色是做了一部分的**：`@RpcService(tag=...)` + `Router` 支持按标签灰度，但不是全链路染色。
- **SPI 保持最小内核**：`@SPI` 按名加载 + 缓存单例 + `@Adaptive` **运行时**选择实现（不是代码生成）；
  不做「按条件自动启用」这类隐式激活机制、不在 SPI 内部做 IoC/AOP。
- **不做分布式事务、不做服务鉴权**；但**链路加密（TLS）与可观测性是做了的**：
  traceId/spanId + 采样 + 三个观测 Filter（accesslog/structuredlog/metrics）。
  不接入追踪 SDK（OpenTelemetry 留作后续）。

---

## 2. 模块划分与职责

Conduit 采用 Maven 多模块组织：`groupId = io.github.nitouge`（基础包名 `io.github.nitouge.conduit`），
所有模块以 `conduit-` 前缀命名，Java 17 构建。共 **18 个模块**（`conduit-example` 为聚合，其下示例工程不参与发布）：

| 模块 | 职责 | 关键类型 |
| --- | --- | --- |
| **conduit-api** | 对外契约层：核心数据模型、上下文、注解。几乎所有模块都依赖它。 | `RpcRequest`、`RpcResponse`、`ServiceMeta`、`RpcContext`、`ContextSnapshot`、`RpcAttachments`、`@RpcService`、`@RpcReference` |
| **conduit-common** | 公共基础设施：SPI 引擎、Filter 链、配置读取、trace 工具、异常体系。 | `@SPI`/`ExtensionLoader`/`Lifecycle`、`Filter`+`FilterChain`+`FilterLoader`、`ConduitConfig`、`TraceContext`、`RpcException` |
| **conduit-protocol** | 自定义协议：18 字节帧、编解码、握手/取消常量、压缩。 | `ProtocolConstants`、`RpcMessage`、`ProtocolOptions`、`RpcEncoder`/`RpcDecoder`、`Compressor` |
| **conduit-serialization** | 序列化 SPI 及四种实现。 | `Serializer`(@SPI)、`SerializerFactory`、`SerializerType`、`support/{Jdk,Json,Kryo,Protostuff}Serializer` |
| **conduit-registry** | 注册中心**抽象 + 本地实现**（核心不再带任何外部客户端）。 | `Registry`、`RegistryFactory`(@SPI)、`Registries`、`support/AbstractRegistry`、`support/ServiceMetaCodec`、`local/InMemoryRegistry` |
| **conduit-registry-nacos** | Nacos 适配（默认）。 | `NacosRegistry`、`NacosRegistryFactory` |
| **conduit-registry-zookeeper** | ZooKeeper 适配（Curator）。 | `ZookeeperRegistry`、`ZookeeperRegistryFactory` |
| **conduit-registry-etcd** | Etcd 适配（jetcd 租约）。 | `EtcdRegistry`、`EtcdRegistryFactory` |
| **conduit-remoting** | Netty 传输底座：握手、心跳、连接池、重连、TLS、在途表、取消/deadline。 | `NettyServer`/`NettyClient`、`PendingRequests`、`ServerCallRegistry`、`ConnectionPool`、`ReconnectManager`、`handshake/*`、`Tls` |
| **conduit-cluster** | 治理：路由、负载均衡、容错策略、熔断。 | `Router`(@SPI)+`DefaultRouter`、`LoadBalancer`(@SPI)、`Cluster`(@SPI)、`CircuitBreaker`、`ClusterOptions` |
| **conduit-server** | 服务端：暴露、服务缓存、请求分发（反射调用）、注册。 | `RpcServer`、`support/RpcRequestHandler`、`support/ServiceCache` |
| **conduit-client** | 客户端：动态代理、同步/异步、把「发现+路由+容错+负载均衡」拼起来。 | `RpcClient`、`proxy/RpcClientProxy`、`proxy/RpcInvocationHandler`、`ReferenceOptions` |
| **conduit-spring** | Spring 集成：自动配置、注解注入/暴露、配置绑定。 | `ConduitAutoConfiguration`、`ConduitProperties`、`ServiceExporter`、`ReferenceAnnotationBeanPostProcessor`、`@EnableConduit` |
| **conduit-spring-boot-starter** | 纯依赖聚合（无代码无资源），依赖即自动装配。 | `conduit-spring` 的 `META-INF/spring/...AutoConfiguration.imports` |
| **conduit-testkit** | 测试夹具：真实服务端/客户端、注册中心替身、TLS 自签证书、线性一致性检测器。 | `TestServer`、`TestRpc`、`TestRegistries`、`TestReset`、`LinearizabilityChecker` |
| **conduit-example** | 示例聚合（`packaging=pom`，不发布）。 | `conduit-demo`（编程式直连/Nacos/Spring 示例）、`conduit-starter-demo`（跨进程 starter 示例，含 api/provider/consumer 三个子工程） |
| **conduit-it** | 集成测试（不发布）：多节点/真实网络/跨进程/TLS/路由/追踪传播。 | `MultiNodeClusterIntegrationTest`、`MultiJvmRegistryIntegrationTest`、`TlsEndToEndIntegrationTest` |
| **conduit-benchmark** | JMH 基准（不发布）。 | `RpcCallBenchmark`、`SerializationBenchmark`、`ProtocolCodecBenchmark` |

设计要点：**所有可插拔点（序列化、注册中心、路由/负载均衡/集群、Filter）都以接口 + `@SPI` 定义，
具体实现按模块拆分或按 SPI 文件注册，增删不影响上层**。上层模块只 import 接口，从不 import 实现类。

---

## 3. 模块依赖图

依赖原则：**下层绝不依赖上层；`conduit-api` 与 `conduit-common` 是最底层，谁都可以依赖它们。** 完整依赖方向如下：

```mermaid
graph TD
    api[conduit-api]
    common[conduit-common]

    protocol[conduit-protocol]
    serialization[conduit-serialization]
    registry[conduit-registry]

    remoting[conduit-remoting]
    cluster[conduit-cluster]

    server[conduit-server]
    client[conduit-client]

    spring[conduit-spring]
    starter[conduit-spring-boot-starter]
    demo[conduit-demo]
    starterdemo[conduit-starter-demo]

    %% 第二层：依赖 api/common
    protocol --> api
    protocol --> common
    protocol --> serialization
    serialization --> api
    serialization --> common
    registry --> api
    registry --> common

    %% 第三层
    remoting --> api
    remoting --> common
    remoting --> protocol
    remoting --> serialization

    cluster --> api
    cluster --> common

    %% 第四层：服务端 / 客户端
    server --> remoting
    server --> registry
    server --> serialization
    server --> api
    server --> common

    client --> remoting
    client --> registry
    client --> serialization
    client --> cluster
    client --> api
    client --> common

    %% 第五层
    spring --> client
    spring --> server

    %% 第六层：starter 反向依赖 spring（不改变分层，纯依赖聚合）
    starter --> spring

    %% 注册中心适配模块：各自带一行 RegistryFactory 的 SPI 配置，依赖核心 registry
    regnac[conduit-registry-nacos] --> registry
    regzk[conduit-registry-zookeeper] --> registry
    regetcd[conduit-registry-etcd] --> registry

    %% 测试/基准（不发布）：用真实网络与跨进程验证上层
    testkit[conduit-testkit] --> client
    testkit --> server
    testkit --> registry
    it[conduit-it] --> testkit
    it --> regnac
    benchmark[conduit-benchmark] --> client
    benchmark --> server

    %% 最上层：示例聚合（conduit-example，不参与发布）
    demo --> spring
    starterdemo --> starter
```

逐条对照：

- `protocol → api, common, serialization`
- `serialization → api, common`
- `registry → api, common`（核心只带 `local`，不带任何外部客户端）
- `registry-nacos / registry-zookeeper / registry-etcd → registry`
- `remoting → api, common, protocol, serialization`
- `cluster → api, common`
- `server → remoting, registry, serialization, api, common`
- `client → remoting, registry, cluster, serialization, api, common`
- `spring → client, server`（实际还传递依赖 `conduit-registry-nacos`，让 starter 开箱即用）
- `spring-boot-starter → spring`（纯依赖聚合，无代码逻辑，也无资源文件）
- `testkit → client, server, registry`；`it → testkit, registry-nacos`；`benchmark → client, server`
- `example/conduit-demo → spring`；`example/conduit-starter-demo/* → spring-boot-starter`

注意 `remoting` 依赖 `serialization` 而 **不** 依赖 `registry`：传输底座只负责"把字节发出去/收回来"，并不关心服务从哪发现；服务发现是 `server`/`client` 在更上层组合进来的。`cluster` 同样只依赖 `api`/`common`：它<b>不</b>依赖 `registry`（节点列表由 `client` 在调用时作为入参传入），也<b>不</b>依赖 `remoting`（真正的远程发送由 `client` 注入的 `RemoteInvoker` 回调完成）——`client` 在更上层把"发现节点 → 选节点/容错 → 发起远程调用"拼起来。

> 📊 各核心流程的端到端时序图 / 流转图（调用链、决策层、协议帧、pipeline、请求生命周期、熔断状态机、
> Spring 启停）统一收在 **[FLOW.md](FLOW.md)**。

---

## 4. 核心数据模型

三个核心模型全部定义在 **conduit-api**，是框架对外与对内的统一契约。下面给出字段骨架与说明。

### 4.1 RpcRequest

一次远程调用的"请求体"。它只描述"调哪个接口的哪个方法、传什么参数"，**不包含** `requestId`（原因见 [4.4](#44-为什么-requestid-不放进-rpcrequest-体)）。

```java
package io.github.nitouge.conduit.api;

import java.io.Serializable;
import java.util.Map;

public class RpcRequest implements Serializable {

    /** 接口全限定名，例如 com.example.UserService */
    private String interfaceName;

    /** 方法名 */
    private String methodName;

    /** 方法参数类型，用于在服务端精确定位重载方法 */
    private Class<?>[] paramTypes;

    /** 方法实参 */
    private Object[] args;

    /** 服务版本（可选），用于多版本路由 */
    private String version;

    /** 服务分组（可选） */
    private String group;

    /** 隐式附加参数：随请求跨进程透传的 K-V（traceId/spanId/deadline/幂等键/灰度标签…） */
    private Map<String, String> attachments;

    // getters / setters / getAttachment / setAttachment / removeAttachment 略
}
```

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `interfaceName` | `String` | 接口全名，服务端据此从服务缓存中查找实现对象 |
| `methodName` | `String` | 目标方法名 |
| `paramTypes` | `Class<?>[]` | 参数类型数组，配合 `methodName` 反射定位方法（区分重载） |
| `args` | `Object[]` | 实参 |
| `version` | `String` | 可选，**参与路由**（由 `Router` 与实例的 `version` 精确匹配），不拼进 `serviceName` |
| `group` | `String` | 可选，同上，按实例的 `group` 过滤 |
| `attachments` | `Map<String,String>` | **横切能力的唯一通道**：traceId/spanId/parentSpanId、`conduit.deadline`、`conduit.idempotency-key`、`conduit.tag/zone/version/group` 等。键与工具方法集中在 `RpcAttachments` |

### 4.2 RpcResponse

一次调用的"响应体"，只携带结果或异常。它同样 **不包含** `requestId`——靠协议头的 `requestId` 与请求关联。

```java
package io.github.nitouge.conduit.api;

import java.io.Serializable;

public class RpcResponse implements Serializable {

    /** 正常返回值；调用失败时为 null */
    private Object data;

    /** 调用过程中抛出的异常；正常时为 null */
    private Throwable exception;

    // getters / setters 略
}
```

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `data` | `Object` | 方法正常执行的返回值 |
| `exception` | `Throwable` | 服务端反射调用或业务执行抛出的异常，回传给消费者重新抛出 |

### 4.3 ServiceMeta

注册中心里"一个服务实例"的元信息。它是 `Registry` 注册/发现的基本单位，也是 `LoadBalancer` 选址的输入元素。

```java
package io.github.nitouge.conduit.api;

import java.io.Serializable;

public class ServiceMeta implements Serializable {

    /** 服务名 = 接口全限定名（不拼 version/group） */
    private String serviceName;

    /** 服务实例所在主机 */
    private String host;

    /** 服务实例端口 */
    private int port;

    /** 权重，默认 100，用于带权重负载均衡 */
    private int weight = 100;

    /** 路由属性：版本 / 分组 / 标签 / 机房 */
    private String version;
    private String group;
    private String tag;
    private String zone;

    // getters / setters / routeAttributes(version, group, tag, zone) 略
}
```

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `serviceName` | `String` | 服务标识，**恒为接口全名**；version/group 不拼进来（否则一次 discover 拿不到全部版本） |
| `host` / `port` | `String` / `int` | 实例地址，二者与 serviceName 一起构成实例身份 |
| `weight` | `int` | 默认 100，带权负载均衡依据它分配流量 |
| `version` / `group` / `tag` / `zone` | `String` | **路由属性**，由提供侧 `@RpcService` 声明、随注册信息发布（Nacos 实例 metadata / ZK 节点数据 / Etcd value），消费侧 `Router` 据此硬过滤（version/group/tag）或软优先（zone） |

> `equals/hashCode` 只比较 `serviceName + host + port`（节点身份），**不含** weight 与路由属性：
> 同一节点换权重/换版本仍是同一个实例，否则注册中心里会残留同端口的旧记录。

### 4.4 为什么 requestId 不放进 RpcRequest 体

`requestId` 是用来 **把"某次请求"和"它对应的那个响应"关联起来** 的：客户端在一条 TCP 连接上可能同时把多个请求并发地写出去，响应回来的顺序不保证与发出顺序一致，必须靠一个唯一 id 把响应路由回正确的 `CompletableFuture`。

我们把它放在 **协议头（8 字节 long）**，而不是放进 `RpcRequest`/`RpcResponse` 的 body，原因有三：

1. **避免重复与不一致。** 如果 body 里也有一份 `requestId`，协议头里又有一份，就出现了两个"事实来源"。一旦两者不一致，关联逻辑会出现极难排查的 bug。单一来源（只在协议头）最干净。

2. **关联是传输层的职责，不是业务模型的职责。** `RpcRequest` 描述"调什么"，是面向业务语义的；`requestId` 描述"这是第几号信件"，是面向传输的。把它放到协议头，正好让 `conduit-remoting` 在 **不反序列化 body** 的情况下就能拿到 id、完成请求/响应关联，职责清晰、性能也更好。

3. **响应可以更省。** `RpcResponse` 因此可以做得极简（只有 `data` 和 `exception`）。服务端把请求头里的 `requestId` 原样回写到响应头即可，body 不必再背一个 id。

因此约定：**`requestId` 仅存在于协议头**（协议头共 18 字节，逐字段偏移表见 [TRANSPORT.md](TRANSPORT.md) §2.1）。`conduit-remoting` 维护在途表（客户端 `PendingRequests`，键即协议头里的 `requestId`），这是整个异步调用的基石。

---

## 5. 调用流程

本节给出三条流程：Provider 暴露、Consumer 引用、一次完整远程调用。每条都先给编号步骤，再给 mermaid 时序图。

### 5.1 Provider 启动与服务暴露

编号步骤：

1. 应用启动：Spring 环境下由 `conduit-spring` 的 `ServiceExporter`（`SmartInitializingSingleton`，
   不是 BeanPostProcessor）在**所有单例就绪后**扫描 `@RpcService` 实现类；非 Spring 场景直接 `new RpcServer(host, port, registry)` 并 `export(...)`。
2. 对每个被暴露的接口，以 `serviceName`（**接口全名，不拼 version/group**）为 key、实现对象为 value，
   放入 **服务缓存 `Map<String, Object>`**。
3. 组装 `ServiceMeta`：`serviceName + host + port + weight`，外加 `@RpcService` 声明的
   version/group/tag/zone（`routeAttributes`），放进「待注册」列表。
4. `start()`：**先 bind 端口**（`NettyServer` 监听 host:port），**端口就绪后再统一注册**
   ——避免「注册成功但还没监听」造成的 Connection refused 窗口。
5. 进入就绪状态；停机时**先 `unregister` 再从注册中心消失**，然后才关闭 Netty。

```mermaid
sequenceDiagram
    participant App as Provider 应用
    participant SE as ServiceExporter / RpcServer
    participant Cache as 服务缓存 Map<String,Object>
    participant Netty as NettyServer (remoting)
    participant Reg as Registry (registry)

    App->>SE: 启动，扫描 @RpcService 实现类（getUserClass 还原 CGLIB）
    loop 每个被暴露的接口
        SE->>Cache: put(接口全名, 实现对象)
        SE->>SE: 组装 ServiceMeta（含 version/group/tag/zone）入待注册列表
    end
    SE->>Netty: start()：先 bind host:port
    SE->>Reg: 端口就绪后 register(ServiceMeta)
    Reg-->>SE: 注册成功
    SE-->>App: Provider 就绪
```

### 5.2 Consumer 启动与服务引用

编号步骤：

1. 应用启动，`conduit-client`（Spring 环境下由 `ReferenceAnnotationBeanPostProcessor` 处理
   `@RpcReference` 字段）为目标接口创建 **JDK 动态代理**：`Proxy.newProxyInstance(...)`；
   注解里的 timeout/cluster/loadbalance/retries 与 version/group/tag 打包成
   `ClusterOptions` + `ReferenceOptions` 传给代理。
2. 代理对象注入到业务字段，业务代码拿到的就是一个"看起来是本地接口"的对象。
3. 订阅只是感知变更的增强：`Registry.subscribe(serviceName, listener)` 失败**不阻断**代理创建，
   真正调用时仍走 `discover`（带本地缓存兜底）；引用销毁时用同一个 listener 反注册
   （Spring 下由 `ReferenceAnnotationBeanPostProcessor` 在容器关闭时统一释放）。
4. 进入就绪状态，等待业务对代理方法的调用。

```mermaid
sequenceDiagram
    participant App as Consumer 应用
    participant Client as conduit-client
    participant Reg as Registry (registry)

    App->>Client: 启动，处理 @RpcReference 字段
    Client->>Client: Proxy.newProxyInstance 生成接口代理
    Client-->>App: 把代理注入业务字段
    Client->>Reg: subscribe(serviceName, listener) / discover(serviceName)
    Reg-->>Client: 返回实例列表，写入本地缓存
    Client-->>App: Consumer 就绪
```

### 5.3 一次完整的远程调用

框架最核心的链路：代理 → 消费侧 Filter 链 → 发现 → 路由 → 集群容错/选址/熔断 → 传输 →
服务端业务线程池 → 提供侧 Filter 链 → 反射调用 → 响应回传。

1. 代理的 `InvocationHandler` 把调用封装成 `RpcRequest`：接口/方法/参数类型/实参，并把 `RpcContext`
   的 attachments（traceId、spanId、幂等键、灰度标签…）拷进去，再补上引用级路由偏好
   （version/group/tag）与 deadline（`min(上游, now+本地超时)`）。
2. 请求进**消费侧 Filter 链**（trace / accesslog / metrics / idempotency …），**链尾终端**才真正
   发起调用——所以 Filter 不参与重试，一次调用只走一遍。
3. 终端里 `Registry.discover(接口全名)` 拿候选（失败用本地缓存兜底）→ `Router.route` 按
   version/group/tag 硬过滤、zone 软优先 → `Cluster.invoke`。
4. `Cluster` 内部：`LoadBalancer.select` 选节点 → 该节点的 `CircuitBreaker` 闸门 →
   `RemoteInvoker`（由 client 注入）→ `RpcClient.sendAsync`；失败按策略处理（默认 Failover 换节点）。
5. `conduit-remoting` 生成 `requestId`、在 `PendingRequests` 登记 future、向连接池取连接，
   过**写背压**闸门（在途上限 + channel 可写性）后写出：序列化 + 可选压缩 + 18 字节头。
6. 服务端 `RpcDecoder` 解码 → `NettyServerHandler`：`CANCEL` 帧直接取消在途调用；业务帧先做
   deadline 预检（已过期不占业务线程），再登记 `ServerCallRegistry` 并派发业务线程池（池满立即回「繁忙」）。
7. 业务线程上：`RpcRequestHandler` 先把 attachments 还原到 `RpcContext`、把 trace 三元组绑到 MDC，
   再过**提供侧 Filter 链**，链尾取实现 → 查方法缓存（命中直接用，首次才 `getMethod` + `setAccessible`）
   → 反射调用；provider 返回 `CompletableFuture` 时映射而不阻塞业务线程。
8. 响应按**原 requestId** 回写；客户端按 requestId complete future：同步调用在 `get(剩余预算)` 处展开，
   异步直接把 future 交给调用方（在其上下文快照里完成）。
9. 超时/放弃：客户端发 `CANCEL` 通知服务端中断；本地 deadline 到点则由服务端自我中断并回错误帧。

> 时序图与每一步的边界（Filter 与 Cluster 的先后、取消的两条路径、背压判定位置）见
> [FLOW.md](FLOW.md) §2 与 §8——**此处不再维护第二份图**，避免两处漂移。

---

## 6. 线程模型

Conduit 的线程模型刻意保持经典与简单，核心是 **IO 线程与业务线程分离**，外加几条只做定时/清理的后台线程：

| 线程 | 归属 | 干什么（不干什么） |
| --- | --- | --- |
| `conduit-client-*`（EventLoop） | 客户端 | 建链、读写、编解码；收到响应只做「按 requestId 唤醒 future」这一件轻活 |
| `conduit-client-timeout` | 客户端 | 单线程调度器，到点让请求超时并向服务端发 `CANCEL`（**不挂 EventLoop**，EventLoop 关了也能清理） |
| `conduit-biz-*`（有界队列 + AbortPolicy） | 服务端 | 执行「还原上下文 → 提供侧 Filter 链 → 反射调用」；池满立即回「服务繁忙」，不无限排队 |
| `conduit-call-deadline` | 服务端 | 单线程调度器，请求带的 deadline 到点时取消在途调用（中断业务线程） |
| `conduit-async-cb` | 客户端 | 异步调用的结果映射与用户回调，避免在 IO 线程上跑用户代码 |
| 连接池回收 / 重连线程 | 客户端 | 闲置连接回收、断线后指数退避后台重连 |

几个容易说错的点：

- **谁完成 future**：响应到达时由客户端 IO 线程 `PendingRequests.complete(...)` 唤醒等待者。
- **同步调用**：调用线程阻塞在 `future.get(剩余预算)`；被唤醒后取结果或抛异常。
- **异步调用**：结果在**回调池**里、于发起线程的上下文快照中完成，所以 `thenApply/thenAccept`
  跑在回调线程且能读到 traceId/spanId；用户回调里仍不应放重活，需要时再 `xxxAsync(fn, executor)`。
- **超时不是"就不管了"**：客户端超时/放弃会下发 `CANCEL`，服务端 `ServerCallRegistry` 据此中断
  正在执行的业务线程（进程内），并把中断标记清掉再归还线程池。

一句话：**IO 线程只做「网络 + 编解码 + 唤醒 future」；反射执行、等待与编排都在业务/回调线程上。**

---

## 7. 保留什么，简化掉什么

Conduit 只取成熟 RPC 框架里那些被验证过的"思想"，不取它们的"体量"。

**保留的好做法：**

| 通用做法 | Conduit 怎么实现 |
| --- | --- |
| 自定义二进制协议（定长头 + 变长体） | 18 字节定长头（magic/version/type/codec/compress/requestId/length）+ 序列化后的 body，配合 Netty `LengthFieldBasedFrameDecoder` 解决粘包拆包 |
| SPI 扩展机制 | 自定义 `@SPI` + `ExtensionLoader`，配置目录 `META-INF/rpc/`，让序列化/注册中心/负载均衡/集群策略全部可插拔 |
| 动态代理 + Invoker 思想 | JDK 动态代理生成接口代理，把方法调用转成 `RpcRequest` 再走远程 |
| 集群容错与负载均衡 | `Router`（version/group/tag 硬过滤 + zone 软优先）+ `LoadBalancer`（Random/RoundRobin/ConsistentHash）+ `Cluster`（FailFast/FailOver/FailSafe/FailBack）+ `CircuitBreaker`（节点级三态熔断） |
| 注册中心抽象 | 把 ZK/Nacos/Etcd 统一抽象为 register/unregister/discover/subscribe 四个能力（外加生命周期的 destroy），并提供本地缓存兜底 |
| Spring 注解驱动 | `@EnableConduit`（可选）+ `@RpcService` + `@RpcReference`：`BeanPostProcessor` 负责引用注入、`ServiceExporter` 在单例就绪后负责暴露，依赖即装配 |

**主动简化掉的复杂度：**

- **SPI 内核极简**：按名字加载命名扩展 + 缓存单例 + 线程安全；`@Adaptive` 是**运行时**按 attachment
  选择实现的代理，不做**代码生成**；不做「按条件自动启用」这类隐式激活、不在 SPI 内部做 IoC/AOP。
- **不要多层分层与 URL 总线**：把一切都建模成 URL、在层与层之间传递虽然灵活，但抽象沉重；
  Conduit 用普通的 `ServiceMeta`/`RpcRequest` 直接传递，少一层心智负担。
- **协议字段克制**：只保留必要头字段，不做多协议并存；协议演进靠**版本协商**（握手取交集最高版）与 `type` 扩展位，而不是加头字段。设计期评估过把 type/codec/compress 合并成 1 个 `flags` 字节的 16 字节方案，因可读性与位运算成本未采用，详见 [TRANSPORT.md](TRANSPORT.md) §2。
- **服务发现只到接口级**：不做应用级服务发现、元数据中心、服务自省。
- **治理能力收敛**：不做 QoS 命令、Admin 控制台、Mesh 接入；**做了**标签灰度路由（`@RpcService(tag)`
  + `Router`）与三件套可观测（traceId/spanId + accesslog/structuredlog/metrics），但不接追踪 SDK。
- **默认值偏教学**：默认 JDK 序列化（最容易跑通），生产推荐 Kryo；注册中心默认 Nacos，其余按需引入。

M1→M5 已全部落地（路线见 [ROADMAP.md](../ROADMAP.md)），Conduit 现在是一个 **完整覆盖 Netty / 自定义协议 / SPI / 动态代理 / 多种序列化 / Nacos·ZK·Etcd 注册中心 / 路由与负载均衡 / 集群容错 / 熔断降级 / 异步与取消 / Spring 扩展** 的**小而完整**的 RPC 框架——小到能读懂，全到能讲透。

---

> 相关专题文档：[TRANSPORT.md](TRANSPORT.md)（帧格式、字节偏移、握手协商、压缩、连接池、TLS）、[FLOW.md](FLOW.md)（流程与图）、[SPI.md](SPI.md)（扩展机制）、[SERIALIZATION.md](SERIALIZATION.md)（序列化）、[REGISTRY.md](REGISTRY.md)（注册中心）、[CLUSTER.md](CLUSTER.md)（路由与容错）、[SPRING.md](SPRING.md)（Spring 整合与配置）、[ROADMAP.md](../ROADMAP.md)（开发路线）。
