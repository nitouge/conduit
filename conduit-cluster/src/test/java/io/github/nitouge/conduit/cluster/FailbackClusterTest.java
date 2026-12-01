package io.github.nitouge.conduit.cluster;

import io.github.nitouge.conduit.api.RpcRequest;
import io.github.nitouge.conduit.api.RpcResponse;
import io.github.nitouge.conduit.api.ServiceMeta;
import io.github.nitouge.conduit.cluster.breaker.CircuitBreakerRegistry;
import io.github.nitouge.conduit.cluster.loadbalance.RandomLoadBalancer;
import io.github.nitouge.conduit.cluster.support.FailbackCluster;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Failback 的后台重试治理：指数退避、在途上限（超限丢弃并计数）、槽位释放。
 *
 * <p>对应技术债 H8：历史上「static 单线程调度器 + 固定 2s 递归重试 + 无界队列」，
 * 故障风暴下任务无界堆积。四个用例分别钉住退避曲线、超限丢弃、成功释放、放弃释放。</p>
 */
class FailbackClusterTest {

    private static final String MAX_RETRY = "conduit.cluster.failback.max-retry";
    private static final String RETRY_DELAY = "conduit.cluster.failback.retry-delay-ms";
    private static final String MAX_DELAY = "conduit.cluster.failback.max-delay-ms";
    private static final String MAX_PENDING = "conduit.cluster.failback.max-pending";

    private final ServiceMeta node = new ServiceMeta("svc", "10.0.0.1", 1);
    private final List<ServiceMeta> nodes = List.of(node);
    private final RandomLoadBalancer lb = new RandomLoadBalancer();

    private static RpcRequest req() {
        RpcRequest r = new RpcRequest();
        r.setInterfaceName("svc");
        r.setMethodName("m");
        return r;
    }

    private static CompletableFuture<RpcResponse> failed(Throwable t) {
        CompletableFuture<RpcResponse> f = new CompletableFuture<>();
        f.completeExceptionally(t);
        return f;
    }

    @BeforeEach
    void setUp() {
        CircuitBreakerRegistry.clear();
        FailbackCluster.resetStats();
    }

    @AfterEach
    void tearDown() {
        System.clearProperty(MAX_RETRY);
        System.clearProperty(RETRY_DELAY);
        System.clearProperty(MAX_DELAY);
        System.clearProperty(MAX_PENDING);
        FailbackCluster.resetStats();
        CircuitBreakerRegistry.clear();
    }

    @Test
    void retryDelayGrowsExponentiallyAndCaps() {
        System.setProperty(RETRY_DELAY, "100");
        System.setProperty(MAX_DELAY, "350");

        assertEquals(100, FailbackCluster.retryDelayMs(1));
        assertEquals(200, FailbackCluster.retryDelayMs(2));
        assertEquals(350, FailbackCluster.retryDelayMs(3), "400 应被 max-delay 封顶到 350");
        assertEquals(350, FailbackCluster.retryDelayMs(10), "再往后仍是封顶值");
    }

    @Test
    void excessiveRetriesAreDroppedInsteadOfPilingUp() {
        // 重试延迟调大：让第一条重试链一直占着槽位，模拟"提供者整体不可用"
        System.setProperty(MAX_PENDING, "1");
        System.setProperty(RETRY_DELAY, "60000");
        System.setProperty(MAX_RETRY, "3");
        FailbackCluster cluster = new FailbackCluster();
        var failing = (io.github.nitouge.conduit.cluster.RemoteInvoker) (t, r) -> failed(new IllegalStateException("down"));

        cluster.invoke(nodes, req(), lb, failing).join();
        awaitTrue("首条重试链应占住槽位", 2_000, () -> FailbackCluster.pendingRetries() == 1);

        cluster.invoke(nodes, req(), lb, failing).join();
        assertEquals(1, FailbackCluster.droppedRetries(), "超出在途上限的重试应被丢弃而不是排队");
        assertEquals(1, FailbackCluster.pendingRetries(), "在途数不应因丢弃而增加");
    }

    @Test
    void slotIsReleasedWhenBackgroundRetrySucceeds() {
        System.setProperty(MAX_PENDING, "10");
        System.setProperty(RETRY_DELAY, "20");
        System.setProperty(MAX_RETRY, "3");

        AtomicInteger calls = new AtomicInteger();
        var flaky = (io.github.nitouge.conduit.cluster.RemoteInvoker) (t, r) -> calls.incrementAndGet() == 1
                ? failed(new IllegalStateException("first fails"))
                : CompletableFuture.completedFuture(RpcResponse.success("ok"));

        new FailbackCluster().invoke(nodes, req(), lb, flaky).join();

        awaitTrue("后台重试成功后应释放槽位", 2_000, () -> FailbackCluster.pendingRetries() == 0);
        assertTrue(FailbackCluster.recoveredRetries() >= 1, "应记录一次后台重试成功");
    }

    @Test
    void slotIsReleasedWhenRetriesGiveUp() {
        System.setProperty(MAX_PENDING, "10");
        System.setProperty(RETRY_DELAY, "10");
        System.setProperty(MAX_RETRY, "1");

        var failing = (io.github.nitouge.conduit.cluster.RemoteInvoker) (t, r) -> failed(new IllegalStateException("down"));
        new FailbackCluster().invoke(nodes, req(), lb, failing).join();

        awaitTrue("重试用尽后也应释放槽位", 2_000, () -> FailbackCluster.pendingRetries() == 0);
        assertEquals(0, FailbackCluster.recoveredRetries());
    }

    private static void awaitTrue(String description, long timeoutMillis, BooleanSupplier condition) {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("等待被中断", e);
            }
        }
        if (!condition.getAsBoolean()) {
            throw new AssertionError("等待超时(" + timeoutMillis + "ms): " + description);
        }
    }
}
