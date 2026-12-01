package io.github.nitouge.conduit.client.proxy;

import io.github.nitouge.conduit.api.ContextSnapshot;
import io.github.nitouge.conduit.api.RpcAttachments;
import io.github.nitouge.conduit.api.RpcContext;
import io.github.nitouge.conduit.api.RpcRequest;
import io.github.nitouge.conduit.api.RpcResponse;
import io.github.nitouge.conduit.api.ServiceMeta;
import io.github.nitouge.conduit.client.ReferenceOptions;
import io.github.nitouge.conduit.client.RpcClient;
import io.github.nitouge.conduit.cluster.Cluster;
import io.github.nitouge.conduit.cluster.ClusterOptions;
import io.github.nitouge.conduit.cluster.LoadBalancer;
import io.github.nitouge.conduit.cluster.RemoteInvoker;
import io.github.nitouge.conduit.cluster.router.Router;
import io.github.nitouge.conduit.common.exception.RpcException;
import io.github.nitouge.conduit.common.filter.Filter;
import io.github.nitouge.conduit.common.filter.FilterChain;
import io.github.nitouge.conduit.common.filter.FilterChainBuilder;
import io.github.nitouge.conduit.common.filter.FilterLoader;
import io.github.nitouge.conduit.common.filter.Side;
import io.github.nitouge.conduit.common.spi.ExtensionLoader;
import io.github.nitouge.conduit.registry.NotifyListener;
import io.github.nitouge.conduit.registry.Registry;
import org.apache.commons.collections4.MapUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * 动态代理处理器：把接口方法调用变成一次RPC。
 *
 * <ul>
 *   <li><b>直连</b>：固定 {@link ServiceMeta}。</li>
 *   <li><b>注册中心</b>：每次 {@code discover} 取列表，先经 {@link Router} 按
 *   version/group/tag 收窄候选（同机房优先），再交给 {@link Cluster}（容错/重试）+
 *   {@link LoadBalancer}（选址）+ 熔断完成调用。</li>
 *   <li><b>deadline</b>：把 {@code min(上游deadline, now+本引用超时)} 写进 attachments 下发，
 *   本地等待与每次重试的传输超时都用剩余预算——上游不等了，下游不会再白跑。</li>
 *   <li><b>同步/异步统一调用链</b>：{@link #terminal()} 是同步、异步共用的链尾——都经过
 *   Cluster → LoadBalancer → RemoteInvoker → RpcClient，返回同一个
 *   {@code CompletableFuture<RpcResponse>}。同步只是在链外多做一次
 *   {@code get(timeout)} 阻塞展开；异步直接把future返回给调用方。FailOver等容错策略
 *   在future异常完成时决定是否换节点重试，两条路径因此享有完全一致的容错语义。</li>
 *   <li><b>Filter链</b>：同步与异步路径都经消费侧 {@link Filter} 链——链尾终端才是
 *   真正发起调用，熔断/负载均衡/集群重试都位于链尾内层。</li>
 *   <li><b>上下文透传</b>：把 {@link RpcContext} 的attachments拷入 {@link RpcRequest}
 *   后清空当前线程上下文（一次性语义）。</li>
 * </ul>
 */
public class RpcInvocationHandler implements InvocationHandler, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(RpcInvocationHandler.class);

    /** 异步回调线程池：把结果映射与用户后续回调切出Netty I/O线程，避免阻塞事件循环 */
    private static final ExecutorService CALLBACK_POOL = Executors.newFixedThreadPool(
            Math.max(4, Runtime.getRuntime().availableProcessors()),
            r -> {
                Thread t = new Thread(r, "conduit-async-cb");
                t.setDaemon(true);
                return t;
            });

    private final Class<?> interfaceClass;
    private final RpcClient client;
    private final long timeoutMillis;

    /** 直连模式：固定目标；为null表示走注册中心 */
    private final ServiceMeta directTarget;
    /** 注册中心模式：非空表示走发现 + 集群容错 */
    private final Registry registry;
    private final Cluster cluster;
    private final LoadBalancer loadBalancer;

    /** 重试/退避/熔断参数（来自@RpcReference与全局conduit.cluster.*） */
    private final ClusterOptions clusterOptions;

    /** 该引用的静态路由偏好（version/group/tag），随每次请求下发 */
    private final ReferenceOptions referenceOptions;

    /** 路由：在负载均衡之前把候选实例收窄到本次调用真正该去的那一批 */
    private final Router router;

    /** 消费侧filter链（按order排序、已过滤CONSUMER侧）；无filter时为空列表 */
    private final List<Filter> consumerFilters;

    /**
     * 订阅时注册给注册中心的listener。
     *
     * <p>要留住它才能反注册：接口对应的实例列表一变就多一条回调，代理不断创建/销毁而从不反注册，
     * 长跑进程里这些listener只增不减。</p>
     */
    private volatile NotifyListener notifyListener;

    /** 是否已反注册（close幂等） */
    private volatile boolean closed;

    /** 直连构造（默认集群参数；直连模式不使用Cluster，参数仅保留一致性） */
    public RpcInvocationHandler(Class<?> interfaceClass, ServiceMeta target, RpcClient client, long timeoutMillis) {
        this(interfaceClass, target, client, timeoutMillis, ClusterOptions.defaults(), ReferenceOptions.empty());
    }

    /** M1直连构造 + 自定义集群参数 */
    public RpcInvocationHandler(Class<?> interfaceClass, ServiceMeta target, RpcClient client,
                                long timeoutMillis, ClusterOptions clusterOptions) {
        this(interfaceClass, target, client, timeoutMillis, clusterOptions, ReferenceOptions.empty());
    }

    /** M1直连构造 + 集群参数 + 路由偏好 */
    public RpcInvocationHandler(Class<?> interfaceClass, ServiceMeta target, RpcClient client,
                                long timeoutMillis, ClusterOptions clusterOptions,
                                ReferenceOptions referenceOptions) {
        this.interfaceClass = interfaceClass;
        this.directTarget = target;
        this.registry = null;
        this.cluster = null;
        this.loadBalancer = null;
        this.client = client;
        this.timeoutMillis = timeoutMillis;
        this.clusterOptions = (clusterOptions == null) ? ClusterOptions.defaults() : clusterOptions;
        this.referenceOptions = (referenceOptions == null) ? ReferenceOptions.empty() : referenceOptions;
        this.router = ExtensionLoader.getExtensionLoader(Router.class).getDefaultExtension();
        this.consumerFilters = FilterLoader.load(Side.CONSUMER);
    }

    /** 注册中心构造（默认failover + random） */
    public RpcInvocationHandler(Class<?> interfaceClass, Registry registry, RpcClient client, long timeoutMillis) {
        this(interfaceClass, registry, client, timeoutMillis, "failover", "random", ClusterOptions.defaults());
    }

    /** 注册中心构造（指定集群容错策略 + 负载均衡策略） */
    public RpcInvocationHandler(Class<?> interfaceClass, Registry registry,
                                RpcClient client, long timeoutMillis,
                                String clusterName, String loadBalanceName) {
        this(interfaceClass, registry, client, timeoutMillis, clusterName, loadBalanceName,
                ClusterOptions.defaults());
    }

    /** 注册中心构造（指定策略 + 重试/退避/熔断参数） */
    public RpcInvocationHandler(Class<?> interfaceClass, Registry registry,
                                RpcClient client, long timeoutMillis,
                                String clusterName, String loadBalanceName,
                                ClusterOptions clusterOptions) {
        this(interfaceClass, registry, client, timeoutMillis, clusterName, loadBalanceName,
                clusterOptions, ReferenceOptions.empty());
    }

    /** 注册中心构造（指定策略 + 重试参数 + 路由偏好） */
    public RpcInvocationHandler(Class<?> interfaceClass, Registry registry,
                                RpcClient client, long timeoutMillis,
                                String clusterName, String loadBalanceName,
                                ClusterOptions clusterOptions, ReferenceOptions referenceOptions) {
        this.interfaceClass = interfaceClass;
        this.directTarget = null;
        this.registry = registry;
        this.client = client;
        this.timeoutMillis = timeoutMillis;
        // 自适应代理：默认用注解/配置的策略名，单次调用可通过RpcContext的
        // cluster / loadbalance attachment临时覆盖
        this.cluster = ExtensionLoader.getExtensionLoader(Cluster.class).getAdaptiveExtension(clusterName);
        this.loadBalancer = ExtensionLoader.getExtensionLoader(LoadBalancer.class).getAdaptiveExtension(loadBalanceName);
        this.clusterOptions = (clusterOptions == null) ? ClusterOptions.defaults() : clusterOptions;
        this.referenceOptions = (referenceOptions == null) ? ReferenceOptions.empty() : referenceOptions;
        this.router = ExtensionLoader.getExtensionLoader(Router.class).getDefaultExtension();
        this.consumerFilters = FilterLoader.load(Side.CONSUMER);
        // 订阅只是感知列表变更的增强，失败不应阻断代理创建；invoke时仍走discover（带缓存兜底）。
        try {
            NotifyListener listener = services ->
                    log.info("发现服务{}提供者列表变更：{}个实例",
                            interfaceClass.getName(), services == null ? 0 : services.size());
            registry.subscribe(interfaceClass.getName(), listener);
            this.notifyListener = listener;
        } catch (Exception e) {
            log.warn("订阅服务{}失败（不影响调用，invoke时仍走discover兜底）: {}",
                    interfaceClass.getName(), e.toString());
        }
    }

    /** 生成该处理器对应的接口代理（{@link RpcClientProxy} 与Spring注入共用） */
    public Object newProxy() {
        return Proxy.newProxyInstance(interfaceClass.getClassLoader(),
                new Class<?>[]{interfaceClass}, this);
    }

    /**
     * 反注册订阅（幂等）。引用不再使用时调用；销毁后代理仍可用，只是不再收到推送。
     *
     * <p>注册中心已关闭等情况下反注册会失败，这里只记日志——调用方通常正在关停，不该因清理失败中断。</p>
     */
    @Override
    public void close() {
        if (closed || registry == null || notifyListener == null) {
            return;
        }
        closed = true;
        try {
            registry.unsubscribe(interfaceClass.getName(), notifyListener);
            log.debug("已反注册服务{}的订阅", interfaceClass.getName());
        } catch (Exception e) {
            log.debug("反注册服务{}的订阅失败（可能正在关闭）: {}", interfaceClass.getName(), e.toString());
        }
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        // Object的方法按代理自身的身份处理，绝不转发成远程调用，也不能盲目invoke到handler——
        // 否则proxy.equals(proxy)会变成handler.equals(proxy)返回false，破坏equals自反性，
        // 进而污染 把代理放进HashSet/HashMap、去重、容器比较 等场景。
        if (method.getDeclaringClass() == Object.class) {
            return switch (method.getName()) {
                case "equals" -> proxy == (args == null ? null : args[0]);
                case "hashCode" -> System.identityHashCode(proxy);
                case "toString" -> interfaceClass.getName() + "@RpcProxy@"
                        + Integer.toHexString(System.identityHashCode(proxy));
                default -> method.invoke(this, args);
            };
        }

        RpcRequest request = new RpcRequest();
        request.setInterfaceName(interfaceClass.getName());
        request.setMethodName(method.getName());
        request.setParamTypes(method.getParameterTypes());
        request.setArgs(args);
        boolean async = method.getReturnType() == CompletableFuture.class;
        // 异步：先把发起线程的上下文做快照——RpcContext被清空后，回调线程只能靠快照拿回trace/span
        ContextSnapshot snapshot = async ? ContextSnapshot.capture() : null;
        // 把当前线程RpcContext的attachments拷入请求，随即清空（一次性语义，
        // 防止泄漏到同线程下次调用）。拷贝而非引用，避免请求持有可变上下文。
        Map<String, String> attachments = RpcContext.getContext().getAttachments();
        if (MapUtils.isNotEmpty(attachments)) {
            request.setAttachments(new HashMap<>(attachments));
        }
        RpcContext.removeContext();
        // 路由偏好：单次调用的attachment覆盖@RpcReference的静态声明（灰度切流就是这么做的）
        applyReference(request);
        // deadline：min(上游已带来的deadline, now+本引用超时)，随请求下发；下游据此到点自我中断
        RpcAttachments.applyDeadline(request, timeoutMillis, System.currentTimeMillis());

        log.debug("[RpcInvocationHandler] 发起调用 {}#{}, mode={}, {}={}, attachments={}",
                interfaceClass.getName(), method.getName(),
                async ? "ASYNC" : "SYNC",
                registry != null ? "registry" : "direct",
                registry != null ? "discover" : (directTarget == null ? "null" : directTarget.getHost() + ":" + directTarget.getPort()),
                attachments.keySet());

        // 异步：方法返回CompletableFuture<T> → 不阻塞，直接返回future
        if (async) {
            return invokeAsync(request, snapshot);
        }
        return invokeSync(request, method);
    }

    /**
     * 同步：经消费侧filter链发起调用；链尾终端与异步路径共享同一个 {@link #terminal()}——
     * 走注册中心时同样经过Cluster（容错/重试）+ LoadBalancer + RemoteInvoker，只是在链外
     * 用 {@code get(timeout)} 把future阻塞展开、统一施加超时上限。
     *
     * <p>把传输异常/超时统一转成RpcException，再按响应体的hasException抛业务异常/返回值。</p>
     */
    private Object invokeSync(RpcRequest request, Method method) throws Throwable {
        FilterChain chain = FilterChainBuilder.build(consumerFilters, terminal());

        // 等待上限 = min(本引用超时, deadline - now)：deadline是整条链路共享的预算，
        // 上游给了更早的截止时间，这里就不该按自己的超时傻等
        long budget = RpcAttachments.budgetMillis(request, timeoutMillis, System.currentTimeMillis());
        RpcResponse response;
        try {
            response = chain.invoke(request).get(budget, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new RpcException(timeoutMessage(budget, method), e);
        } catch (ExecutionException e) {
            throw toRpcThrowable(e.getCause() != null ? e.getCause() : e, method);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RpcException("调用被中断: " + interfaceClass.getName() + "#" + method.getName(), e);
        }

        if (response.hasException()) {
            throw response.getException();
        }
        Object data = response.getData();
        if (data == null) {
            // failsafe/failback 失败时会正常返回"空响应"（data=null）。若方法返回基本类型，
            // 直接返回 null 会在调用方拆箱处抛 NPE——那是把框架的容错语义变成了业务崩溃。
            return primitiveDefault(method.getReturnType(), method);
        }
        return data;
    }

    /**
     * 基本类型的默认值：仅当方法返回<b>真实基本类型</b>且响应data为null时使用。
     *
     * <p>引用类型仍返回 null（保持"没有结果"可被感知），只有无法表达null的基本类型才兜底，
     * 否则调用方在`int x = proxy.count()`处必然NPE。</p>
     */
    private Object primitiveDefault(Class<?> returnType, Method method) {
        if (returnType == null || !returnType.isPrimitive() || returnType == void.class) {
            return null;
        }
        log.debug("[RpcInvocationHandler] {}#{} 返回空结果，为基本类型 {} 补默认值",
                interfaceClass.getName(), method.getName(), returnType.getName());
        if (returnType == boolean.class) {
            return Boolean.FALSE;
        }
        if (returnType == char.class) {
            return Character.valueOf('\0');
        }
        if (returnType == byte.class) {
            return Byte.valueOf((byte) 0);
        }
        if (returnType == short.class) {
            return Short.valueOf((short) 0);
        }
        if (returnType == int.class) {
            return Integer.valueOf(0);
        }
        if (returnType == long.class) {
            return Long.valueOf(0L);
        }
        if (returnType == float.class) {
            return Float.valueOf(0f);
        }
        if (returnType == double.class) {
            return Double.valueOf(0d);
        }
        return null;
    }

    /** 超时原因尽量说清「是本地超时还是deadline预算耗尽」——两者的处理方式完全不同 */
    private String timeoutMessage(long budget, Method method) {
        String reason = budget < timeoutMillis ? "deadline预算耗尽" : "本地超时";
        return "调用超时(" + budget + "ms, " + reason + "): " + interfaceClass.getName() + "#" + method.getName();
    }

    /** 把链上抛出的异常规整为可抛出的类型：RpcException/RuntimeException原样，其余包成RpcException。 */
    private Throwable toRpcThrowable(Throwable cause, Method method) {
        if (cause instanceof RpcException) {
            return cause;
        }
        if (cause instanceof RuntimeException) {
            return cause;
        }
        return new RpcException("集群调用失败: " + interfaceClass.getName() + "#" + method.getName(), cause);
    }

    /**
     * 异步：经消费侧filter链，与同步路径共享同一个 {@link #terminal()}——走注册中心时同样经过
     * Cluster（容错/重试）+ LoadBalancer + RemoteInvoker，直接把future返回给调用方，不做
     * 阻塞展开。之前版本这里绕开了Cluster（只做选址+sendAsync，没有容错重试）；统一之后
     * 异步调用也享有与同步一致的FailOver/熔断等集群容错语义。
     *
     * <p><b>上下文传播</b>：结果映射切到回调线程池执行，并<b>在发起线程的上下文快照里完成</b>这
     * 个future——于是调用方随后注册的 {@code thenApply/thenAccept} 都在该上下文下同步执行，
     * 日志里的traceId/spanId不会因为是异步调用就丢掉。</p>
     */
    private CompletableFuture<Object> invokeAsync(RpcRequest request, ContextSnapshot snapshot) {
        FilterChain chain = FilterChainBuilder.build(consumerFilters, terminal());
        CompletableFuture<Object> result = new CompletableFuture<>();

        chain.invoke(request).whenCompleteAsync(snapshot.wrap((response, error) -> {
            if (error != null) {
                result.completeExceptionally(error);
            } else if (response == null) {
                result.completeExceptionally(new RpcException("异步调用返回null响应"));
            } else if (response.hasException()) {
                result.completeExceptionally(response.getException());
            } else {
                result.complete(response.getData());
            }
        }), CALLBACK_POOL);
        return result;
    }

    /**
     * 同步/异步共用的链尾终端：discover → {@link Router}（版本/分组/标签/机房）→
     * {@link Cluster#invoke}（内含负载均衡+容错重试）；直连模式则直接 {@code sendAsync}
     * 到固定目标（无候选可选，Cluster/路由语义在此不适用）。
     *
     * <p>链路契约要求终端<b>绝不同步抛出</b>（无filter时chain就是terminal本身），
     * 故路由为空/集群无候选等异常都转成failed future。</p>
     */
    private FilterChain terminal() {
        if (registry != null) {
            return req -> {
                try {
                    List<ServiceMeta> providers = router.route(registry.discover(interfaceClass.getName()), req);
                    return cluster.invoke(providers, req, loadBalancer, remoteInvoker(), clusterOptions);
                } catch (Throwable t) {
                    return failed(t);
                }
            };
        }
        return req -> client.sendAsync(req, directTarget, timeoutFor(req));
    }

    /** 把同步异常转成统一的failed future，保持 FilterChain 契约 */
    private static CompletableFuture<RpcResponse> failed(Throwable cause) {
        CompletableFuture<RpcResponse> failed = new CompletableFuture<>();
        failed.completeExceptionally(cause);
        return failed;
    }

    /** 每次真正发起远程调用的超时预算（重试也会被deadline收敛，越到后面预算越小） */
    private long timeoutFor(RpcRequest request) {
        return RpcAttachments.budgetMillis(request, timeoutMillis, System.currentTimeMillis());
    }

    /** 给集群层注入的远程调用回调：直接转发到RpcClient的异步发送，传输失败体现为future异常完成。 */
    private RemoteInvoker remoteInvoker() {
        return (target, req) -> client.sendAsync(req, target, timeoutFor(req));
    }

    /**
     * 把路由偏好写进请求：{@code RpcContext} 的attachment（单次调用）优先于
     * {@link ReferenceOptions}（{@code @RpcReference} 的静态声明）。
     */
    private void applyReference(RpcRequest request) {
        String version = firstNonBlank(request.getAttachment(RpcAttachments.VERSION), referenceOptions.getVersion());
        if (version != null) {
            request.setVersion(version);
        }
        String group = firstNonBlank(request.getAttachment(RpcAttachments.GROUP), referenceOptions.getGroup());
        if (group != null) {
            request.setGroup(group);
        }
        String tag = firstNonBlank(request.getAttachment(RpcAttachments.TAG), referenceOptions.getTag());
        if (tag != null) {
            request.setAttachment(RpcAttachments.TAG, tag);
        }
    }

    private static String firstNonBlank(String first, String second) {
        if (first != null && !first.isBlank()) {
            return first.trim();
        }
        if (second != null && !second.isBlank()) {
            return second.trim();
        }
        return null;
    }
}
