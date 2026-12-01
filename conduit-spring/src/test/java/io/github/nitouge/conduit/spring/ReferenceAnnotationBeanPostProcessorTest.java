package io.github.nitouge.conduit.spring;

import io.github.nitouge.conduit.api.ServiceMeta;
import io.github.nitouge.conduit.api.annotation.RpcReference;
import io.github.nitouge.conduit.client.RpcClient;
import io.github.nitouge.conduit.registry.NotifyListener;
import io.github.nitouge.conduit.registry.Registry;
import org.junit.jupiter.api.Test;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.ObjectProvider;

import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code @RpcReference} 注入必须穿透Spring AOP代理。
 *
 * <p>过去沿 {@code bean.getClass()} 找字段，bean一旦被更早的BeanPostProcessor包成代理，
 * 代理类上根本没有这些字段——一条都注入不进去，而且<b>悄无声息</b>，
 * 业务运行起来只会看到字段是null。</p>
 */
class ReferenceAnnotationBeanPostProcessorTest {

    interface OrderService {
        String order();
    }

    interface Greeter {
        String greet();
    }

    /** 带 {@code @RpcReference} 字段的Bean；实现Greeter是为了能被JDK动态代理 */
    static class GreeterImpl implements Greeter {

        @RpcReference
        private OrderService orderService;

        @Override
        public String greet() {
            return orderService == null ? "null" : "ok";
        }

        OrderService orderService() {
            return orderService;
        }
    }

    /** 字段来自父类：验证沿继承链也能注入 */
    static class FancyGreeter extends GreeterImpl {
    }

    @Test
    void injectsIntoPlainBean() {
        GreeterImpl bean = new GreeterImpl();

        processor().postProcessBeforeInitialization(bean, "greeter");

        assertNotNull(bean.orderService());
    }

    @Test
    void injectsIntoTargetBehindJdkProxy() {
        GreeterImpl target = new GreeterImpl();
        Object proxy = jdkProxy(target);
        assertTrue(AopUtils.isJdkDynamicProxy(proxy));

        processor().postProcessBeforeInitialization(proxy, "greeter");

        assertNotNull(target.orderService(), "字段必须设在目标对象上——业务代码跑的是目标对象");
        assertEquals("ok", ((Greeter) proxy).greet(), "经代理调用业务方法时字段应可见");
    }

    @Test
    void injectsIntoTargetBehindCglibProxy() {
        GreeterImpl target = new GreeterImpl();
        Object proxy = cglibProxy(target);
        assertTrue(AopUtils.isCglibProxy(proxy));

        processor().postProcessBeforeInitialization(proxy, "greeter");

        assertNotNull(target.orderService());
        // 直接读代理实例自己的字段（不走方法，避免被拦截后转发到目标对象上）
        assertNull(readField(proxy), "不该把值写进代理壳子的同名字段——业务读的是目标对象上的那个");
    }

    @Test
    void injectsInheritedFieldThroughProxy() {
        FancyGreeter target = new FancyGreeter();
        Object proxy = cglibProxy(target);

        processor().postProcessBeforeInitialization(proxy, "fancyGreeter");

        assertNotNull(target.orderService(), "父类声明的 @RpcReference 也要注入");
    }

    @Test
    void destroyReleasesAllReferences() {
        RecordingRegistry registry = new RecordingRegistry();
        ReferenceAnnotationBeanPostProcessor processor = processor(registry);
        GreeterImpl target = new GreeterImpl();

        processor.postProcessBeforeInitialization(jdkProxy(target), "greeter");
        assertEquals(1, registry.subscribed.size());

        processor.destroy();

        assertEquals(1, registry.unsubscribed.size(), "容器关闭时应反注册引用持有的订阅");
        assertEquals(registry.subscribed.get(0), registry.unsubscribed.get(0), "必须是订阅时的同一个listener");
    }

    private static Object jdkProxy(Object target) {
        ProxyFactory factory = new ProxyFactory(target);
        factory.setProxyTargetClass(false);
        factory.setInterfaces(Greeter.class);
        return factory.getProxy();
    }

    private static Object cglibProxy(Object target) {
        ProxyFactory factory = new ProxyFactory(target);
        factory.setProxyTargetClass(true);
        return factory.getProxy();
    }

    /** 直接读某个实例上 {@code orderService} 字段的值 */
    private static Object readField(Object bean) {
        try {
            Field field = GreeterImpl.class.getDeclaredField("orderService");
            field.setAccessible(true);
            return field.get(bean);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static ReferenceAnnotationBeanPostProcessor processor() {
        return processor(new RecordingRegistry());
    }

    private static ReferenceAnnotationBeanPostProcessor processor(Registry registry) {
        // 本用例只关心注入位置与生命周期，不发起真实调用，因此RpcClient传null即可
        return new ReferenceAnnotationBeanPostProcessor(
                fixed(registry), fixed((RpcClient) null), fixed(new ConduitProperties()));
    }

    /** 固定返回同一个实例的ObjectProvider（替代真实的BeanFactory获取） */
    private static <T> ObjectProvider<T> fixed(T instance) {
        return new ObjectProvider<>() {
            @Override
            public T getObject() {
                return instance;
            }

            @Override
            public T getObject(Object... args) {
                return instance;
            }

            @Override
            public T getIfAvailable() {
                return instance;
            }

            @Override
            public T getIfUnique() {
                return instance;
            }
        };
    }

    /** 只记录订阅/反订阅，不做真实注册发现 */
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
