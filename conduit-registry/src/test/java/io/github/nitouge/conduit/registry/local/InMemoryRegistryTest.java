package io.github.nitouge.conduit.registry.local;

import io.github.nitouge.conduit.api.ServiceMeta;
import io.github.nitouge.conduit.registry.NotifyListener;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * 进程内注册中心的订阅生命周期：即时推送、重复订阅去重、取消订阅后不再回调。
 */
class InMemoryRegistryTest {

    private final InMemoryRegistry registry = new InMemoryRegistry();

    @Test
    void subscribePushesCurrentListImmediately() {
        registry.register(new ServiceMeta("svc", "10.0.0.1", 20880));
        List<List<ServiceMeta>> got = new CopyOnWriteArrayList<>();

        registry.subscribe("svc", got::add);

        assertEquals(1, got.size());
        assertEquals(1, got.get(0).size());
    }

    @Test
    void duplicateListenerNotifiedOncePerChange() {
        AtomicInteger count = new AtomicInteger();
        NotifyListener listener = services -> count.incrementAndGet();

        registry.subscribe("svc", listener);
        registry.subscribe("svc", listener);
        int afterSubscribe = count.get(); // 两次订阅各推一次当前（空）列表

        registry.register(new ServiceMeta("svc", "10.0.0.1", 20880));
        assertEquals(afterSubscribe + 1, count.get(), "同一个 listener 重复订阅不应重复回调");
    }

    @Test
    void unsubscribeStopsNotifications() {
        List<List<ServiceMeta>> got = new CopyOnWriteArrayList<>();
        NotifyListener listener = got::add;
        registry.subscribe("svc", listener);
        int afterSubscribe = got.size();

        registry.register(new ServiceMeta("svc", "10.0.0.1", 20880));
        assertEquals(afterSubscribe + 1, got.size());

        registry.unsubscribe("svc", listener);
        registry.register(new ServiceMeta("svc", "10.0.0.2", 20880));
        registry.unregister(new ServiceMeta("svc", "10.0.0.1", 20880));

        assertEquals(afterSubscribe + 1, got.size(), "取消订阅后不应再收到推送");
    }

    @Test
    void unsubscribeKeepsOtherListeners() {
        AtomicInteger remaining = new AtomicInteger();
        NotifyListener keep = services -> remaining.incrementAndGet();
        NotifyListener drop = services -> {
        };

        registry.subscribe("svc", keep);
        registry.subscribe("svc", drop);
        registry.unsubscribe("svc", drop);
        int before = remaining.get();

        registry.register(new ServiceMeta("svc", "10.0.0.1", 20880));
        assertEquals(before + 1, remaining.get());
    }

    @Test
    void unsubscribeUnknownListenerIsNoop() {
        AtomicInteger count = new AtomicInteger();
        NotifyListener listener = services -> count.incrementAndGet();
        registry.subscribe("svc", listener);

        registry.unsubscribe("svc", services -> {
        });
        registry.unsubscribe("never", listener);

        int before = count.get();
        registry.register(new ServiceMeta("svc", "10.0.0.1", 20880));
        assertEquals(before + 1, count.get());
    }
}
