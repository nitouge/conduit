package io.github.nitouge.conduit.registry;

import io.github.nitouge.conduit.api.ServiceMeta;
import io.github.nitouge.conduit.registry.support.AbstractRegistry;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 订阅生命周期：同一服务只向后端注册一个监听器、本地对多个业务listener fan-out；
 * 取消订阅逐个移除，移除最后一个时才释放后端订阅（否则listener只增不减）。
 */
class AbstractRegistrySubscribeTest {

    private static final ServiceMeta A = new ServiceMeta("svc", "10.0.0.1", 20880);
    private static final ServiceMeta B = new ServiceMeta("svc", "10.0.0.2", 20880);

    @Test
    void manyListenersShareOneBackendSubscription() {
        FakeRegistry reg = new FakeRegistry();
        List<List<ServiceMeta>> got1 = new CopyOnWriteArrayList<>();
        List<List<ServiceMeta>> got2 = new CopyOnWriteArrayList<>();

        reg.subscribe("svc", got1::add);
        reg.subscribe("svc", got2::add);

        assertEquals(1, reg.backendSubscribes.get(), "同一服务只应向后端注册一个监听器");
        reg.push(A);
        assertEquals(1, got1.size());
        assertEquals(1, got2.size());
    }

    @Test
    void unsubscribeOneListenerKeepsBackendAndOtherListener() {
        FakeRegistry reg = new FakeRegistry();
        List<List<ServiceMeta>> got1 = new CopyOnWriteArrayList<>();
        List<List<ServiceMeta>> got2 = new CopyOnWriteArrayList<>();
        NotifyListener listener1 = got1::add;
        NotifyListener listener2 = got2::add;
        reg.subscribe("svc", listener1);
        reg.subscribe("svc", listener2);

        reg.unsubscribe("svc", listener1);

        assertEquals(0, reg.backendUnsubscribes.get(), "还剩listener，后端订阅不该释放");
        reg.push(B);
        assertEquals(0, got1.size(), "已取消的listener不应再收到推送");
        assertEquals(1, got2.size());
    }

    @Test
    void unsubscribingLastListenerReleasesBackendSubscription() {
        FakeRegistry reg = new FakeRegistry();
        List<List<ServiceMeta>> got = new CopyOnWriteArrayList<>();
        NotifyListener listener = got::add;
        reg.subscribe("svc", listener);
        // 留住后端分发器的引用：模拟"取消订阅已经发出、但后端还在推送"的窗口
        NotifyListener backendFanOut = reg.backendListener.get();

        reg.unsubscribe("svc", listener);

        assertEquals(1, reg.backendUnsubscribes.get(), "最后一个listener走掉后应释放后端订阅");
        backendFanOut.notify(List.of(A));
        assertTrue(got.isEmpty(), "释放后即便还有迟到的推送，也不该再回调业务listener");
    }

    @Test
    void resubscribeAfterReleaseRegistersBackendAgain() {
        FakeRegistry reg = new FakeRegistry();
        List<List<ServiceMeta>> got = new CopyOnWriteArrayList<>();
        NotifyListener first = services -> {
        };
        NotifyListener second = got::add;

        reg.subscribe("svc", first);
        reg.unsubscribe("svc", first);
        assertEquals(1, reg.backendUnsubscribes.get());

        reg.subscribe("svc", second);
        assertEquals(2, reg.backendSubscribes.get(), "释放后重新订阅必须重新注册后端监听器");

        reg.push(A);
        assertEquals(1, got.size());
    }

    @Test
    void unsubscribeUnknownListenerIsNoop() {
        FakeRegistry reg = new FakeRegistry();
        List<List<ServiceMeta>> got = new CopyOnWriteArrayList<>();
        NotifyListener listener = got::add;
        reg.subscribe("svc", listener);

        reg.unsubscribe("svc", services -> {
        }); // 从未订阅过
        assertEquals(0, reg.backendUnsubscribes.get(), "未知listener不该把别人的后端订阅关掉");

        reg.unsubscribe("never-subscribed", listener);
        assertEquals(0, reg.backendUnsubscribes.get());

        reg.push(A);
        assertEquals(1, got.size(), "误取消不应影响真实listener");
    }

    @Test
    void duplicateSubscribeBySameListenerNotifiesOnce() {
        FakeRegistry reg = new FakeRegistry();
        List<List<ServiceMeta>> got = new CopyOnWriteArrayList<>();
        NotifyListener listener = got::add;

        reg.subscribe("svc", listener);
        reg.subscribe("svc", listener);

        reg.push(A);
        assertEquals(1, got.size(), "同一个listener重复订阅只应回调一次");
    }

    @Test
    void newListenerReplaysCachedInstances() {
        FakeRegistry reg = new FakeRegistry();
        reg.live.add(A);
        reg.discover("svc"); // 先写进缓存

        List<List<ServiceMeta>> got = new CopyOnWriteArrayList<>();
        reg.subscribe("svc", got::add);

        assertEquals(1, got.size(), "新listener应立即拿到当前已知列表");
        assertEquals("10.0.0.1", got.get(0).get(0).getHost());
    }

    /** 可控后端：记录订阅/反订阅次数，并暴露后端分发器用于模拟推送 */
    private static final class FakeRegistry extends AbstractRegistry {

        private final AtomicInteger backendSubscribes = new AtomicInteger();
        private final AtomicInteger backendUnsubscribes = new AtomicInteger();
        private final AtomicReference<NotifyListener> backendListener = new AtomicReference<>();
        private final List<ServiceMeta> live = new CopyOnWriteArrayList<>();

        @Override
        protected void doRegister(ServiceMeta service) {
        }

        @Override
        protected void doUnregister(ServiceMeta service) {
        }

        @Override
        protected List<ServiceMeta> doDiscover(String serviceName) {
            return new ArrayList<>(live);
        }

        @Override
        protected void doSubscribe(String serviceName, NotifyListener listener) {
            backendSubscribes.incrementAndGet();
            backendListener.set(listener);
        }

        @Override
        protected void doUnsubscribe(String serviceName) {
            backendUnsubscribes.incrementAndGet();
            backendListener.set(null);
        }

        @Override
        public void destroy() {
        }

        private void push(ServiceMeta... services) {
            live.clear();
            live.addAll(List.of(services));
            backendListener.get().notify(new ArrayList<>(live));
        }
    }
}
