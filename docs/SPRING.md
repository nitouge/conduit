# Conduit 与 Spring Boot 集成（`conduit-spring` / starter）

Spring 集成层只做一件事：**把容器生命周期翻译成下层接口的调用时机**——在 Bean 初始化前注入代理、
在所有单例就绪后暴露服务并注册、在容器关闭时注销并释放资源。它自己不实现任何序列化/注册中心/
负载均衡细节，换实现只改配置与 SPI 文件。

依赖方向：`conduit-spring → client + server`；`conduit-spring-boot-starter` 只做依赖聚合（无代码），
让使用者加一个坐标就自动装配。

---

## 1. 依赖即装配（自动配置）

`conduit-spring` 的 `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`
里登记了 `ConduitAutoConfiguration`，因此**只要 classpath 上有本模块或 starter，就会自动装配**，
不需要 `@EnableConduit`。

```java
@AutoConfiguration
@EnableConfigurationProperties(ConduitProperties.class)
@ConditionalOnProperty(prefix = "conduit", name = "enabled", havingValue = "true", matchIfMissing = true)
public class ConduitAutoConfiguration implements EnvironmentAware { … }
```

- **总开关是 `conduit.enabled`**（默认 `true`）。`@EnableConduit` 只是给**非 Boot 的普通 Spring 应用**
  用的显式 `@Import(ConduitAutoConfiguration.class)`，它**没有任何属性**（没有 `basePackages`）。
- 所有 Bean 都带 `@ConditionalOnMissingBean`：用户可以自己声明同类型 Bean 覆盖，且重复导入只装配一份。

### 装配出的 Bean

| Bean | 销毁 | 职责 |
| --- | --- | --- |
| `Registry` | `destroyMethod="destroy"` | 由 `Registries.getRegistry(type, address)` 按 `conduit.registry.type` 取（`nacos` / `local` / `zookeeper` / `etcd`），缺模块时给出引入提示 |
| `RpcClient` | `destroyMethod="close"` | 用 `ConduitProperties.toClientOptions()` 构建；同时在创建时把 `conduit.cluster.breaker.*` 应用到 `CircuitBreakerRegistry`（节点级熔断是进程内全局状态，启动时配置一次） |
| `ServiceExporter` | 自身实现 `DisposableBean` | 扫描 `@RpcService`、暴露服务、启动 `RpcServer`；关闭时先注销再关 Netty |
| `ReferenceAnnotationBeanPostProcessor` | — | 处理 `@RpcReference` 字段注入 |

> `ReferenceAnnotationBeanPostProcessor` 的 `@Bean` 方法**必须是 `static`**，并且用 `ObjectProvider`
> 延迟取 `Registry`/`RpcClient`/`ConduitProperties`。否则该配置类（连同它的依赖）会在 BeanPostProcessor
> 注册阶段被提前实例化，绕过后续处理，Spring 会直接告警。

---

## 2. 配置源：为什么 `application.yml` 里的 `conduit.filter.*` 也生效

`ConduitAutoConfiguration#setEnvironment` 在 Spring 环境就绪时做两件事：

```java
ConduitConfig.installSource(environment::getProperty); // 把 Spring Environment 登记为配置源
FilterLoader.reset();                                  // 丢掉可能更早装载的 filter 快照
```

于是框架内部统一走 `ConduitConfig` 的那些开关（`conduit.filter.*`、`conduit.trace.sample-rate`、
`conduit.router.zone` …）在三种写法下都生效，优先级为：

1. JVM 系统属性 `-D...`（最高）；
2. Spring `application.yml` / 程序参数 `--key=value`；
3. 环境变量 `CONDUIT_FILTER_METRICS_ENABLED=true`（小写点分键 → 大写下划线）。

注意 `ConduitProperties` 只覆盖 `conduit.*` 的结构化配置；**filter/trace/router 这类开关不在
`ConduitProperties` 里**，走的是上面的 `ConduitConfig` 通道。

---

## 3. `@RpcService`：暴露服务

```java
@RpcService(version = "1.0.0", group = "pay", tag = "gray", zone = "sh-1", weight = 100)
@Component                      // ← 必须自己打，@RpcService 不是 @Component
public class OrderServiceImpl implements OrderService { … }
```

| 属性 | 默认 | 作用 |
| --- | --- | --- |
| `version` | `""` | 服务版本，随实例注册，供消费侧路由 |
| `group` | `""` | 服务分组 |
| `tag` | `""` | 实例标签（灰度/压测），如 `gray` |
| `zone` | `""` | 机房/可用区，供「同机房优先」 |
| `weight` | `100` | 带权负载均衡的权重 |

行为要点：

- **注解是纯标记**，`conduit-api` 里没有 `@Component` 元注解。实现类必须自己成为 Bean（`@Component`
  或 `@Bean`），否则不会被扫描到，**也不会报错**。
- 扫描时机是 `ServiceExporter#afterSingletonsInstantiated`（所有单例创建完之后），
  用 `getBeansWithAnnotation` + `ClassUtils.getUserClass`（还原 CGLIB 代理）取到原始类与注解。
- 一个 Bean 实现多个业务接口时**逐个暴露**；`java.*` / `javax.*` / `jakarta.*` /
  `org.springframework.*` 的接口会被跳过；一个业务接口都没有时只打 `warn`。
- 暴露顺序是「先 export 到服务缓存，全部导出后再 `start()`」；`RpcServer#start` 里**先 bind 端口、
  再统一注册**，避免「注册了但还没监听」造成的 Connection refused 窗口。
- 纯消费者应用（没有任何 `@RpcService` Bean）不会启动服务端。

---

## 4. `@RpcReference`：注入代理

```java
@RpcReference(
    version = "1.0.0",
    group = "pay",
    tag = "",                      // 默认标签；单次调用可用 RpcContext 的 conduit.tag 覆盖
    timeout = 3000,                // 单次调用超时（ms）
    cluster = ClusterPolicyEnum.FAIL_OVER,        // 枚举，不是字符串
    loadbalance = LoadbalancePolicyEnum.RANDOM,   // 枚举，不是字符串
    retries = -1,                  // -1 = 用全局 conduit.cluster.retries
    retryBackoffMs = -1            // -1 = 用全局 conduit.cluster.retry-backoff-ms
)
private OrderService orderService;   // ← 必须是接口类型
```

行为要点：

- **字段类型必须是接口**（JDK 动态代理要求），否则启动期直接抛 `RpcException`。
- 注入发生在 `postProcessBeforeInitialization`，并且**沿继承链向上遍历字段**，父类里的
  `@RpcReference` 也能注入。
- **Bean 被 AOP 代理过也能注入**：字段按 `AopUtils.getTargetClass(bean)` 找、值设在
  `AopProxyUtils.getSingletonTarget` 得到的目标对象上。照 `bean.getClass()` 遍历代理类只会一条都找不到
  ——而且不会报错，业务跑起来才发现字段是 `null`。拿不到目标对象时启动报错并说明原因。
- 每个字段各自创建一个代理（没有"同参数复用"缓存）；`version/group/tag` 打包成 `ReferenceOptions`
  传给 `RpcInvocationHandler`，在每次调用时写入请求，由消费侧 `Router` 过滤。
- `cluster` / `loadbalance` 是枚举；对应 SPI 名取自枚举的 `getType()`，所以自定义策略要先在
  `META-INF/rpc/...` 里注册。
- **单次调用覆盖**（不改注解、不改代码）：

```java
RpcContext.getContext().setAttachment("cluster", "failfast");   // 换容错策略
RpcContext.getContext().setAttachment("loadbalance", "roundrobin");
RpcContext.getContext().setAttachment(RpcAttachments.TAG, "gray");      // 走灰度实例
RpcContext.getContext().setAttachment(RpcAttachments.ZONE, "sh-1");     // 同机房优先
```

---

## 5. 配置项（`conduit.*`）

```yaml
conduit:
  enabled: true                    # 总开关：false 则整个 starter 不装配

  application:
    name: greeting-provider        # 预留：注册链路尚未使用（发现只认接口名）

  registry:
    type: nacos                    # nacos / local / zookeeper / etcd
    address: 127.0.0.1:8848

  protocol:
    host: 127.0.0.1
    port: 20880
    serialization: jdk             # jdk / json / kryo / protostuff
    compress: none                 # none / gzip
    compress-threshold: 1024       # 达到该字节数才真正压缩

  transport:
    connect-timeout-ms: 3000
    handshake-timeout-ms: 3000
    heartbeat-interval-ms: 30000
    read-idle-timeout-ms: 90000    # 必须 > 心跳间隔
    max-connections-per-address: 1
    idle-connection-timeout-ms: 600000
    max-in-flight-per-connection: 1024        # 写背压：每连接在途上限
    write-buffer-high-water-mark: 65536       # 写背压：超过则该连接不可写
    write-buffer-low-water-mark: 32768
    reconnect:
      enabled: true
      max-attempts: 5
      base-delay-ms: 1000
      max-delay-ms: 30000
    server:
      business-threads: 200
      queue-capacity: 10000
      reader-idle-timeout-ms: 60000
      shutdown-timeout-ms: 10000
    tls:
      enabled: false
      cert: ""                     # 服务端证书链 PEM，支持 classpath:/path
      key: ""                      # 服务端私钥 PEM
      key-password: ""
      trust-cert: ""               # 客户端信任的 CA/证书；留空用 JVM 默认信任库
      insecure: false              # 客户端跳过证书校验（仅测试）

  cluster:
    retries: 2                     # failover 额外重试次数；总尝试 = retries + 1
    retry-backoff-ms: 0
    breaker:
      failure-threshold: 5
      open-duration-ms: 5000
```

要点：

- **`conduit.registry.timeout` 不存在**（早期文档写过，配了会被 Spring 松散绑定静默忽略）。
  注册中心客户端目前用各自的默认超时。

- `compress` / `serialization` 写错会在**启动阶段**失败（枚举转换抛 `SerializationException`），
  不会悄悄跑起来。

- `read-idle-timeout-ms <= heartbeat-interval-ms` 也直接启动失败（否则正常心跳间隙会被误判失联）。

- TLS 的三条分支：`insecure=true` 不校验证书；`trust-cert` 为空用 JVM 默认信任库；否则用指定证书。

- 不属于 `conduit.*` 的开关（走 `ConduitConfig`，三种写法都生效）：

  | 键 | 默认 | 说明 |
  | --- | --- | --- |
  | `conduit.filter.<name>.enabled` | 见 OBSERVABILITY | 9 个内置 filter 的开关 |
  | `conduit.trace.sample-rate` | `1.0` | 采样率（按 traceId 确定性哈希） |
  | `conduit.router.zone` | 空 | 调用方机房，同机房优先 |

- `conduit.cluster.failback.*`（`max-retry` / `retry-delay-ms` / `max-delay-ms` / `max-pending`）
  也走 `ConduitConfig`，在 `application.yml` 里写就生效；它**只影响 `cluster=failback`**，
  与 `conduit.cluster.retries` 互不替代（区别见 CLUSTER.md §3）。

---

## 6. 启动与停机时序

```mermaid
sequenceDiagram
    autonumber
    participant Ctx as Spring 容器
    participant AC as ConduitAutoConfiguration
    participant BPP as ReferenceAnnotationBeanPostProcessor(static)
    participant SE as ServiceExporter
    participant Srv as RpcServer
    participant Reg as Registry

    Ctx->>AC: 处理 @AutoConfiguration（imports 命中）
    AC->>AC: setEnvironment：ConduitConfig.installSource + FilterLoader.reset()
    AC->>Reg: 建 Registry Bean
    AC->>AC: 建 RpcClient Bean（应用 breaker 配置）
    loop 每个业务 Bean 初始化前
        Ctx->>BPP: postProcessBeforeInitialization
        BPP->>BPP: 沿继承链找 @RpcReference → 建代理注入
    end
    Note over SE: afterSingletonsInstantiated
    Ctx->>SE: 扫描 @RpcService（getUserClass 还原 CGLIB）
    SE->>Srv: export(...)：只入服务缓存与待注册列表
    SE->>Srv: start()：先 bind 端口
    Srv->>Reg: 端口就绪后统一 register(ServiceMeta)
    Note over Ctx,Reg: 容器关闭
    Ctx->>SE: destroy() → RpcServer.close()：先 unregister，再关 Netty
    Ctx->>AC: RpcClient.close() → 关闭连接池/线程组
    Ctx->>AC: Registry.destroy() → 释放 Nacos/ZK/Etcd 连接
```

---

## 7. 常见坑

| 现象 | 原因 | 处理 |
| --- | --- | --- |
| 服务没暴露、也没报错 | 实现类忘了 `@Component`（`@RpcService` 不是 `@Component`） | 补注解或改用 `@Bean` 声明 |
| 启动报「@RpcReference 必须标注在接口类型的字段上」 | 字段声明成实现类/抽象类 | 改成接口 |
| 注册中心里只看到接口名，看不到应用名 | 发现是**接口级**的，`conduit.application.name` 尚未参与注册 | 见 [REGISTRY.md](REGISTRY.md) §7 |
| 同进程同接口多版本只能生效一个 | `ServiceCache` 与 `ServiceMeta.equals` 都按接口名/节点身份，不含 version | 多版本分端口/分进程部署 |
| 两端 codec 不一致导致反序列化失败 | 默认 `jdk`，一端显式配了 `kryo` | 两端 `conduit.protocol.serialization` 保持一致 |
| 改了 `conduit.filter.*` 不生效 | filter 列表在首次装载时按侧缓存成快照 | 重启进程（或调用 `FilterLoader.reset()`） |
| 想换掉某个 Bean | 所有 Bean 都是 `@ConditionalOnMissingBean` | 自己声明同类型 Bean 即可覆盖 |

> 注解与配置的完整用法见 [USER_GUIDE.md](USER_GUIDE.md)；容器里的调用链顺序见 [FLOW.md](FLOW.md) §13。
