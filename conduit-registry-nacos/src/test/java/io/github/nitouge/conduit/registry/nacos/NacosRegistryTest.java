package io.github.nitouge.conduit.registry.nacos;

import com.alibaba.nacos.api.exception.NacosException;
import com.alibaba.nacos.api.naming.NamingService;
import com.alibaba.nacos.api.naming.listener.Event;
import com.alibaba.nacos.api.naming.listener.EventListener;
import com.alibaba.nacos.api.naming.listener.NamingEvent;
import com.alibaba.nacos.api.naming.pojo.Instance;
import io.github.nitouge.conduit.api.ServiceMeta;
import io.github.nitouge.conduit.common.exception.RpcException;
import io.github.nitouge.conduit.registry.NotifyListener;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Nacos适配器的单元测试：不连真实Nacos，用假的 {@link NamingService} 覆盖「Conduit语义 ↔ Nacos API」的映射。
 *
 * <p>重点在四件容易悄悄写错的事：</p>
 * <ol>
 *   <li>注册时把version/group/tag/zone放进实例metadata（Nacos的ip/port/weight装不下），
 *       且没声明属性时不塞空键；</li>
 *   <li>发现时只要健康实例，且metadata缺省映射成 {@code null} 而不是空串；</li>
 *   <li>订阅：同一服务只向Nacos注册一个监听器，推送事件要fan-out给所有业务listener；</li>
 *   <li>反订阅：必须把subscribe时的<b>同一个</b> listener实例传回 {@code unsubscribe}，
 *       否则Nacos认不出来、监听器只增不减。</li>
 * </ol>
 */
class NacosRegistryTest {

    private static final String SERVICE = "com.example.NacosService";

    private FakeNamingService nacos;
    private NacosRegistry registry;

    @BeforeEach
    void setUp() {
        nacos = new FakeNamingService();
        registry = new NacosRegistry(nacos.asNamingService());
    }

    @AfterEach
    void tearDown() {
        nacos.failWith(null); // 让关闭不被"模拟故障"打断
        registry.destroy();
    }

    @Test
    void registerPublishesEphemeralInstanceWithRouteMetadata() {
        ServiceMeta service = new ServiceMeta(SERVICE, "10.0.0.1", 20880, 42)
                .routeAttributes("1.2.0", "pay", "gray", "sh-1");

        registry.register(service);

        Instance published = nacos.registered.get(SERVICE);
        assertNotNull(published, "应把实例注册到Nacos");
        assertEquals("10.0.0.1", published.getIp());
        assertEquals(20880, published.getPort());
        assertEquals(42.0, published.getWeight(), 0.0001);
        assertTrue(published.isEphemeral(), "必须是临时实例，会话断开才自动摘除");
        assertEquals("1.2.0", published.getMetadata().get(NacosRegistry.META_VERSION));
        assertEquals("pay", published.getMetadata().get(NacosRegistry.META_GROUP));
        assertEquals("gray", published.getMetadata().get(NacosRegistry.META_TAG));
        assertEquals("sh-1", published.getMetadata().get(NacosRegistry.META_ZONE));
    }

    @Test
    void registerOmitsEmptyRouteMetadata() {
        registry.register(new ServiceMeta(SERVICE, "10.0.0.2", 20881));

        Instance published = nacos.registered.get(SERVICE);
        assertTrue(published.getMetadata().isEmpty(), "未声明路由属性时不该往控制台塞空键");
    }

    @Test
    void discoverMapsInstancesBackToServiceMeta() {
        Instance withMetadata = instance("10.0.0.1", 20880, 30,
                Map.of(NacosRegistry.META_VERSION, "2.0.0", NacosRegistry.META_ZONE, "sh-2"));
        Instance bare = instance("10.0.0.2", 20881, 100, Map.of());
        nacos.instances.put(SERVICE, List.of(withMetadata, bare));

        List<ServiceMeta> found = registry.discover(SERVICE);

        assertEquals(2, found.size());
        ServiceMeta first = found.get(0);
        assertEquals(SERVICE, first.getServiceName());
        assertEquals("10.0.0.1", first.getHost());
        assertEquals(20880, first.getPort());
        assertEquals(30, first.getWeight());
        assertEquals("2.0.0", first.getVersion());
        assertEquals("sh-2", first.getZone());
        assertNull(first.getGroup());
        assertNull(first.getTag());

        assertNull(found.get(1).getVersion(), "metadata缺省应是null，不会被拼成空串");
        assertEquals(List.of(SERVICE, true), nacos.lastSelectArgs, "必须只要健康实例（healthy=true）");
    }

    @Test
    void discoverFailureBecomesRpcException() {
        nacos.failWith(new NacosException(500, "nacos down"));

        RpcException error = assertThrows(RpcException.class, () -> registry.discover(SERVICE));
        assertTrue(error.getMessage().contains("发现服务失败"), "应带上排查用的上下文: " + error.getMessage());
    }

    @Test
    void unregisterDeregistersInstance() {
        ServiceMeta service = new ServiceMeta(SERVICE, "10.0.0.1", 20880);
        registry.register(service);
        assertNotNull(nacos.registered.get(SERVICE));

        registry.unregister(service);

        assertNull(nacos.registered.get(SERVICE));
    }

    @Test
    void manyListenersShareOneNacosSubscriptionAndAllReceivePush() {
        List<List<ServiceMeta>> got1 = new CopyOnWriteArrayList<>();
        List<List<ServiceMeta>> got2 = new CopyOnWriteArrayList<>();
        registry.subscribe(SERVICE, got1::add);
        registry.subscribe(SERVICE, got2::add);

        assertEquals(1, nacos.subscribeCount.get(), "同一服务只应向Nacos注册一个监听器");

        EventListener backend = nacos.subscriptions.get(SERVICE);
        backend.onEvent(new NamingEvent(SERVICE, List.of(instance("10.0.0.9", 20890, 100, Map.of()))));

        assertEquals(1, got1.size());
        assertEquals(1, got2.size());
        assertEquals("10.0.0.9", got1.get(0).get(0).getHost());
        assertEquals("10.0.0.9", got2.get(0).get(0).getHost());
    }

    @Test
    void nonNamingEventIsIgnored() {
        List<List<ServiceMeta>> got = new CopyOnWriteArrayList<>();
        registry.subscribe(SERVICE, got::add);

        nacos.subscriptions.get(SERVICE).onEvent(new Event() {
        });

        assertTrue(got.isEmpty(), "只处理NamingEvent，其它事件不该触发回调");
    }

    @Test
    void unsubscribeReleasesNacosSubscriptionOnlyWhenLastListenerLeaves() {
        NotifyListener first = services -> {
        };
        NotifyListener second = services -> {
        };
        registry.subscribe(SERVICE, first);
        registry.subscribe(SERVICE, second);
        EventListener backend = nacos.subscriptions.get(SERVICE);
        assertNotNull(backend);

        registry.unsubscribe(SERVICE, first);
        assertEquals(0, nacos.unsubscribeCount.get(), "还有listener，不该退订Nacos");

        registry.unsubscribe(SERVICE, second);

        assertEquals(1, nacos.unsubscribeCount.get());
        assertSame(backend, nacos.unsubscribed.get(0),
                "必须把subscribe时的同一个EventListener传回去，否则Nacos认不出来");
        assertFalse(nacos.subscriptions.containsKey(SERVICE));
    }

    @Test
    void destroyShutsDownNamingService() {
        registry.destroy();

        assertEquals(1, nacos.shutDownCount.get());
    }

    @Test
    void shutdownFailureIsWrapped() {
        nacos.failWith(new NacosException(500, "cannot shutdown"));

        RpcException error = assertThrows(RpcException.class, () -> registry.destroy());
        assertTrue(error.getMessage().contains("关闭Nacos客户端失败"));
    }

    private static Instance instance(String host, int port, int weight, Map<String, String> metadata) {
        Instance instance = new Instance();
        instance.setIp(host);
        instance.setPort(port);
        instance.setWeight(weight);
        instance.setMetadata(metadata);
        return instance;
    }

    /**
     * 假的 {@link NamingService}：只实现适配器真正用到的方法，其余一律抛
     * {@link UnsupportedOperationException}（用动态代理是为了不跟着Nacos客户端的接口演进而改测试）。
     */
    private static final class FakeNamingService implements InvocationHandler {

        private final Map<String, Instance> registered = new ConcurrentHashMap<>();
        private final Map<String, List<Instance>> instances = new ConcurrentHashMap<>();
        private final Map<String, EventListener> subscriptions = new ConcurrentHashMap<>();
        private final List<EventListener> unsubscribed = new CopyOnWriteArrayList<>();
        private final AtomicInteger subscribeCount = new AtomicInteger();
        private final AtomicInteger unsubscribeCount = new AtomicInteger();
        private final AtomicInteger shutDownCount = new AtomicInteger();
        /** 最近一次selectInstances的实参，用于断言"只要健康实例" */
        private volatile List<Object> lastSelectArgs = List.of();
        private volatile NacosException failure;

        private NamingService asNamingService() {
            return (NamingService) Proxy.newProxyInstance(
                    NamingService.class.getClassLoader(), new Class<?>[]{NamingService.class}, this);
        }

        private void failWith(NacosException failure) {
            this.failure = failure;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            if (failure != null) {
                throw failure;
            }
            switch (method.getName()) {
                case "registerInstance":
                    registered.put((String) args[0], (Instance) args[args.length - 1]);
                    return null;
                case "deregisterInstance":
                    registered.remove(args[0]);
                    return null;
                case "selectInstances":
                    lastSelectArgs = Arrays.asList(args);
                    return instances.getOrDefault((String) args[0], Collections.emptyList());
                case "subscribe":
                    subscriptions.put((String) args[0], (EventListener) args[args.length - 1]);
                    subscribeCount.incrementAndGet();
                    return null;
                case "unsubscribe":
                    unsubscribeCount.incrementAndGet();
                    unsubscribed.add((EventListener) args[args.length - 1]);
                    subscriptions.remove((String) args[0]);
                    return null;
                case "shutDown":
                    shutDownCount.incrementAndGet();
                    return null;
                case "toString":
                    return "FakeNamingService";
                case "hashCode":
                    return System.identityHashCode(proxy);
                case "equals":
                    return proxy == args[0];
                default:
                    throw new UnsupportedOperationException("假实现未覆盖: " + method.getName());
            }
        }
    }
}
