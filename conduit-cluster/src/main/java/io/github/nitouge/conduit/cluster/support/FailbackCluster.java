package io.github.nitouge.conduit.cluster.support;

import io.github.nitouge.conduit.api.RpcRequest;
import io.github.nitouge.conduit.api.RpcResponse;
import io.github.nitouge.conduit.api.ServiceMeta;
import io.github.nitouge.conduit.cluster.LoadBalancer;
import io.github.nitouge.conduit.cluster.RemoteInvoker;
import io.github.nitouge.conduit.common.config.ConduitConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/**
 * 失败自动恢复：调用失败时先返回空结果，并在后台定时重试若干次（best-effort）。
 * 适合消息通知等「最终送达即可」的场景。
 *
 * <p>前台返回给调用方的 future 始终正常完成（要么带真实响应，要么带空 {@link RpcResponse}）——
 * 调用方永远看不到异常；真正的重试在后台 {@link #SCHEDULER} 上进行，与前台 future 完全脱钩，
 * 不占用调用方的超时预算。</p>
 *
 * <p><b>为什么要给后台重试加上界</b>（修复历史上的无界堆积）：故障风暴下每次失败都会排一条重试链，
 * 而调度队列本身无界——提供者整体不可用时，堆积速度 = 失败速率，最终吃光内存。
 * 所以这里做了三件事：</p>
 * <ol>
 *   <li><b>在途上限</b>：同时存在的重试链不超过 {@code conduit.cluster.failback.max-pending}（默认 10000），
 *       超出直接丢弃并计数（{@link #droppedRetries()}）；</li>
 *   <li><b>指数退避</b>：第 n 次重试延迟 {@code retry-delay-ms × 2^(n-1)}，上限 {@code max-delay-ms}，
 *       故障期间不再每 2s 无脑重试；</li>
 *   <li><b>可观测</b>：{@link #pendingRetries()} / {@link #droppedRetries()} / {@link #recoveredRetries()}
 *       暴露给监控与测试。</li>
 * </ol>
 */
public class FailbackCluster extends AbstractCluster {

    private static final Logger log = LoggerFactory.getLogger(FailbackCluster.class);

    /** 单次请求的后台重试次数上限 */
    static final String MAX_RETRY_KEY = "conduit.cluster.failback.max-retry";
    static final int DEFAULT_MAX_RETRY = 3;

    /** 首次重试延迟（之后按 2 倍指数退避） */
    static final String RETRY_DELAY_KEY = "conduit.cluster.failback.retry-delay-ms";
    static final long DEFAULT_RETRY_DELAY_MS = 2_000L;

    /** 退避上限 */
    static final String MAX_DELAY_KEY = "conduit.cluster.failback.max-delay-ms";
    static final long DEFAULT_MAX_DELAY_MS = 30_000L;

    /** 同时在途的重试链上限（超出丢弃并计数） */
    static final String MAX_PENDING_KEY = "conduit.cluster.failback.max-pending";
    static final int DEFAULT_MAX_PENDING = 10_000;

    private static final ScheduledExecutorService SCHEDULER =
            Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "conduit-failback");
                t.setDaemon(true);
                return t;
            });

    /** 在途重试链数量：一条链（一次请求）跨多次尝试只占一个槽位 */
    private static final AtomicInteger PENDING = new AtomicInteger();

    /** 因在途已满被丢弃的重试链数量 */
    private static final LongAdder DROPPED = new LongAdder();

    /** 后台重试最终成功的次数 */
    private static final LongAdder RECOVERED = new LongAdder();

    @Override
    public CompletableFuture<RpcResponse> invoke(List<ServiceMeta> services, RpcRequest request,
                                                  LoadBalancer loadBalancer, RemoteInvoker remoteInvoker) {
        try {
            requireNonEmpty(services);
            ServiceMeta node = loadBalancer.select(services, request);
            log.debug("[FailbackCluster] 单次调用 {}#{} -> {}:{}",
                    request.getInterfaceName(), request.getMethodName(),
                    node.getHost(), node.getPort());
            return callWithBreaker(node, request, remoteInvoker)
                    .exceptionally(err -> {
                        log.warn("[FailbackCluster] 调用失败，加入后台重试，先返回空结果: {}", err.toString());
                        startRetry(services, request, loadBalancer, remoteInvoker);
                        return new RpcResponse();
                    });
        } catch (Exception e) {
            log.warn("[FailbackCluster] 调用失败，加入后台重试，先返回空结果: {}", e.toString());
            startRetry(services, request, loadBalancer, remoteInvoker);
            return CompletableFuture.completedFuture(new RpcResponse());
        }
    }

    /** 开一条重试链：先抢槽位，抢不到就丢弃（故障风暴下宁可丢也不堆） */
    private void startRetry(List<ServiceMeta> services, RpcRequest request,
                            LoadBalancer loadBalancer, RemoteInvoker remoteInvoker) {
        int maxPending = ConduitConfig.getPositiveInt(MAX_PENDING_KEY, DEFAULT_MAX_PENDING);
        int now = PENDING.incrementAndGet();
        if (now > maxPending) {
            PENDING.decrementAndGet();
            DROPPED.increment();
            log.warn("[FailbackCluster] 后台重试已达上限 {}，丢弃本次重试（累计丢弃 {}）: {}#{}",
                    maxPending, DROPPED.sum(), request.getInterfaceName(), request.getMethodName());
            return;
        }
        scheduleAttempt(services, request, loadBalancer, remoteInvoker, 1);
    }

    private void scheduleAttempt(List<ServiceMeta> services, RpcRequest request,
                                 LoadBalancer loadBalancer, RemoteInvoker remoteInvoker, int attempt) {
        long delay = retryDelayMs(attempt);
        try {
            SCHEDULER.schedule(() -> {
                try {
                    requireNonEmpty(services);
                    ServiceMeta node = loadBalancer.select(services, request);
                    callWithBreaker(node, request, remoteInvoker).whenComplete((resp, err) -> {
                        if (err != null) {
                            handleFailure(services, request, loadBalancer, remoteInvoker, attempt, err);
                        } else {
                            RECOVERED.increment();
                            releaseSlot();
                            log.info("[FailbackCluster] 后台重试成功（第{}次）: {}#{}",
                                    attempt, request.getInterfaceName(), request.getMethodName());
                        }
                    });
                } catch (Throwable e) {
                    handleFailure(services, request, loadBalancer, remoteInvoker, attempt, e);
                }
            }, delay, TimeUnit.MILLISECONDS);
        } catch (RuntimeException e) {
            // 调度器已停（进程关闭中）：释放槽位，避免计数永久泄漏
            releaseSlot();
            log.debug("[FailbackCluster] 调度重试失败（可能正在关闭）: {}", e.toString());
        }
    }

    private void handleFailure(List<ServiceMeta> services, RpcRequest request,
                               LoadBalancer loadBalancer, RemoteInvoker remoteInvoker,
                               int attempt, Throwable err) {
        int maxRetry = ConduitConfig.getPositiveInt(MAX_RETRY_KEY, DEFAULT_MAX_RETRY);
        if (attempt < maxRetry) {
            scheduleAttempt(services, request, loadBalancer, remoteInvoker, attempt + 1);
            return;
        }
        releaseSlot();
        log.warn("[FailbackCluster] 后台重试{}次仍失败，放弃: {}#{} -> {}",
                maxRetry, request.getInterfaceName(), request.getMethodName(), err.toString());
    }

    /** 第 attempt 次重试的延迟：base × 2^(attempt-1)，上限 max-delay-ms（公开便于测试与监控） */
    public static long retryDelayMs(int attempt) {
        long base = ConduitConfig.getPositiveLong(RETRY_DELAY_KEY, DEFAULT_RETRY_DELAY_MS);
        long max = ConduitConfig.getPositiveLong(MAX_DELAY_KEY, DEFAULT_MAX_DELAY_MS);
        int shift = Math.max(0, Math.min(attempt - 1, 20)); // 防移位溢出
        long delay = base << shift;
        return Math.min(delay <= 0 ? max : delay, max);
    }

    private static void releaseSlot() {
        if (PENDING.get() > 0) {
            PENDING.decrementAndGet();
        }
    }

    /** 当前在途重试链数量 */
    public static int pendingRetries() {
        return PENDING.get();
    }

    /** 因在途已满被丢弃的重试链总数 */
    public static long droppedRetries() {
        return DROPPED.sum();
    }

    /** 后台重试最终成功的总数 */
    public static long recoveredRetries() {
        return RECOVERED.sum();
    }

    /** 清空计数（测试用；不影响已排队的任务） */
    public static void resetStats() {
        PENDING.set(0);
        DROPPED.reset();
        RECOVERED.reset();
    }
}
