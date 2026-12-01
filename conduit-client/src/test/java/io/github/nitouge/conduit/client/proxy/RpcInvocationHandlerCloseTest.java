package io.github.nitouge.conduit.client.proxy;

import io.github.nitouge.conduit.api.ServiceMeta;
import io.github.nitouge.conduit.client.ReferenceOptions;
import io.github.nitouge.conduit.cluster.ClusterOptions;
import io.github.nitouge.conduit.registry.NotifyListener;
import io.github.nitouge.conduit.registry.Registry;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;

/**
 * 引用的生命周期：创建代理时订阅注册中心，引用销毁（{@link RpcInvocationHandler#close()}）时
 * 用<b>同一个</b> listener反注册，且重复关闭不产生第二次反注册。
 */
class RpcInvocationHandlerCloseTest {

    interface Echo {
        String echo(String text);
    }

    @Test
    void closeUnsubscribesExactlyOnce() {
        RecordingRegistry registry = new RecordingRegistry();

        // 本用例只关心订阅生命周期，不发起任何调用，因此不需要真的RpcClient
        RpcInvocationHandler handler = RpcClientProxy.createHandler(Echo.class, registry, null, 1_000,
                "failover", "random", ClusterOptions.defaults(), ReferenceOptions.empty());
        Object proxy = handler.newProxy();
        assertInstanceOf(Echo.class, proxy);

        assertEquals(1, registry.subscribed.size(), "创建引用时应订阅一次");
        assertEquals(0, registry.unsubscribed.size());

        handler.close();
        assertEquals(1, registry.unsubscribed.size());
        assertSame(registry.subscribed.get(0), registry.unsubscribed.get(0),
                "反注册必须用订阅时的同一个listener，否则注册中心认不出来");

        handler.close();
        assertEquals(1, registry.unsubscribed.size(), "close必须幂等");
    }

    @Test
    void directModeHasNothingToUnsubscribe() {
        RpcInvocationHandler handler = new RpcInvocationHandler(
                Echo.class, new ServiceMeta(Echo.class.getName(), "127.0.0.1", 20880), null, 1_000);

        assertDoesNotThrow(handler::close);
    }

    /** 只记录订阅/反订阅，不做任何真实注册发现 */
    private static final class RecordingRegistry implements Registry {

        private final List<NotifyListener> subscribed = new CopyOnWriteArrayList<>();
        private final List<NotifyListener> unsubscribed = new CopyOnWriteArrayList<>();

        @Override
        public void register(ServiceMeta service) {
        }

        @Override
        public void unregister(ServiceMeta service) {
        }

        @Override
        public List<ServiceMeta> discover(String serviceName) {
            return List.of();
        }

        @Override
        public void subscribe(String serviceName, NotifyListener listener) {
            subscribed.add(listener);
        }

        @Override
        public void unsubscribe(String serviceName, NotifyListener listener) {
            unsubscribed.add(listener);
        }

        @Override
        public void destroy() {
        }
    }
}
