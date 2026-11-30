# Conduit Roadmap

## 愿景

Conduit 是一个轻量级、可扩展的 Java RPC 框架。

目标不是替代成熟的 RPC 框架，而是提供一套清晰易懂的实现，覆盖 RPC 核心机制。

---

## v0.1.x - RPC 核心基础

状态：已完成

- [x] 自定义二进制协议
- [x] Netty 传输层
- [x] JDK 动态代理
- [x] 请求-响应关联
- [x] SPI 扩展机制
- [x] 基础序列化
- [x] Nacos 注册中心

---

## v0.2.x - 生产级能力

状态：已完成（性能项仍有 3 项未做，见下）

### 可靠性

- [x] 超时控制
- [x] 重试机制
- [x] 熔断器
- [x] FailOver 集群策略
- [x] 优雅停机
- [x] 请求取消（CANCEL 控制帧）与 deadline 传递
- [x] 客户端写背压（在途上限 + channel 可写性）

### 传输底座（基础通信层，已锁定）

- [x] 协议版本协商
- [x] 数据压缩
- [x] 链路加密（TLS）
- [x] 连接池管理
- [x] 心跳保活
- [x] 断线自动重连

### 核心扩展机制

- [x] 自适应扩展加载（@Adaptive 动态选择 + 单次调用覆盖）
- [x] 扩展生命周期（init/destroy + 关闭钩子）
- [x] 可配置重试策略（次数/退避）
- [x] 熔断器参数可配置

### 服务治理

- [x] ZooKeeper / Etcd 注册中心适配
- [x] traceId 链路追踪（轻量，无 SDK 依赖）
- [x] 核心指标采集（内存，可读取/重置）
- [x] 结构化日志输出
- [x] 路由规则：version / group / tag 硬过滤 + 同机房（zone）软优先
- [x] QPS 限流（令牌桶）与并发隔离
- [x] 重试幂等（幂等键 + 服务端去重）
- [x] 追踪 span 化与采样（spanId / parentSpanId / sample-rate）

### 性能

- [x] 连接池优化
- [x] 序列化基准测试（见 [docs/BENCHMARK.md](docs/BENCHMARK.md)）
- [ ] 批量请求支持
- [ ] 零拷贝优化

---

## v0.3.x - 云原生集成

规划中

- [x] Spring Boot 3 Starter（`conduit-spring-boot-starter`，依赖即装配）
- [x] 指标监控（进程内 `MetricsFilter`，可 `snapshot()` 读取）
- [ ] OpenTelemetry 链路追踪（当前为自研 span 模型，可另行对接 OTel SDK）
- [ ] Kubernetes 服务发现
- [ ] 管理控制台

---

## v1.0.0

目标：

一个稳定、轻量级的 RPC 框架。

特性：

- 完整的 SPI 生态
- 生产级集群策略
- 可观测性
- 完善的文档
- 性能基准测试
