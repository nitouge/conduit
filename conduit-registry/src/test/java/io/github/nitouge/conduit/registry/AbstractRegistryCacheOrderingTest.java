package io.github.nitouge.conduit.registry;

import io.github.nitouge.conduit.api.ServiceMeta;
import io.github.nitouge.conduit.common.exception.RpcException;
import io.github.nitouge.conduit.registry.support.AbstractRegistry;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 缓存写入的时序：discover与push是两条并发写通道，必须"谁更晚发生谁生效"，
 * 而不是最后一个写到的赢（last-writer-wins会让慢的旧discover冲掉新推送）。
 */
class AbstractRegistryCacheOrderingTest {

    private static final ServiceMeta OLD = new ServiceMeta("svc", "10.0.0.1", 20880);
    private static final ServiceMeta NEW = new ServiceMeta("svc", "10.0.0.2", 20880);

    @Test
    void staleDiscoverDoesNotOverwriteNewerPush() throws Exception {
        FakeRegistry reg = new FakeRegistry();
        reg.live = List.of(OLD);
        reg.gate = new CountDownLatch(1);
        reg.subscribe("svc", services -> {
        }); // 拿到后端分发器
        NotifyListener push = reg.backendListener.get();

        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            // 一次"慢"的discover：已经进入后端调用，但还没返回
            Future<List<ServiceMeta>> slow = pool.submit(() -> reg.discover("svc"));
            assertTrue(reg.discoverStarted.await(5, TimeUnit.SECONDS), "discover应已进入后端");

            // 期间发生一次推送（更新的列表），随后慢discover才带着旧列表返回
            push.notify(new ArrayList<>(List.of(NEW)));
            reg.gate.countDown();
            assertEquals("10.0.0.1", slow.get(5, TimeUnit.SECONDS).get(0).getHost(),
                    "耐心等待的调用方拿到的仍是它自己那次的结果");

            // 关键：缓存必须留下推送的新列表——后端随后宕机时的兜底不能返回已经下线的节点
            reg.fail.set(true);
            assertEquals("10.0.0.2", reg.discover("svc").get(0).getHost());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void newerDiscoverOverwritesOlderPush() {
        FakeRegistry reg = new FakeRegistry();
        reg.subscribe("svc", services -> {
        });

        // 先来一次推送（旧列表）写进缓存
        reg.backendListener.get().notify(new ArrayList<>(List.of(OLD)));

        // 之后发起的discover是更新的，应当覆盖缓存
        reg.live = List.of(NEW);
        assertEquals("10.0.0.2", reg.discover("svc").get(0).getHost());

        reg.fail.set(true);
        assertEquals("10.0.0.2", reg.discover("svc").get(0).getHost());
    }

    @Test
    void emptyPushDoesNotPoisonCache() {
        FakeRegistry reg = new FakeRegistry();
        reg.subscribe("svc", services -> {
        });

        reg.backendListener.get().notify(new ArrayList<>(List.of(OLD)));
        // 空推送（provider全下线）用于感知下线，但不能把兜底缓存清空
        reg.backendListener.get().notify(new ArrayList<>());

        reg.fail.set(true);
        assertEquals(1, reg.discover("svc").size());
        assertEquals("10.0.0.1", reg.discover("svc").get(0).getHost());
    }

    /** 后端可控：doDiscover可阻塞、可失败；doSubscribe暴露分发器以便模拟推送 */
    private static final class FakeRegistry extends AbstractRegistry {

        private final AtomicReference<NotifyListener> backendListener = new AtomicReference<>();
        private final AtomicBoolean fail = new AtomicBoolean();
        private final CountDownLatch discoverStarted = new CountDownLatch(1);
        /** 非null时doDiscover会在进入后卡住，用于制造"慢discover" */
        private volatile CountDownLatch gate;
        private volatile List<ServiceMeta> live = List.of();

        @Override
        protected void doRegister(ServiceMeta service) {
        }

        @Override
        protected void doUnregister(ServiceMeta service) {
        }

        @Override
        protected List<ServiceMeta> doDiscover(String serviceName) {
            if (fail.get()) {
                throw new RpcException("backend down");
            }
            CountDownLatch gate = this.gate;
            if (gate != null) {
                // 卡住，等测试把推送插进来
                discoverStarted.countDown();
                try {
                    gate.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return new ArrayList<>(live);
        }

        @Override
        protected void doSubscribe(String serviceName, NotifyListener listener) {
            backendListener.set(listener);
        }

        @Override
        public void destroy() {
        }
    }
}
