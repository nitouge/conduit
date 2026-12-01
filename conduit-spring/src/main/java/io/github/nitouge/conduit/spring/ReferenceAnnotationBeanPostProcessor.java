package io.github.nitouge.conduit.spring;

import io.github.nitouge.conduit.api.annotation.RpcReference;
import io.github.nitouge.conduit.client.ReferenceOptions;
import io.github.nitouge.conduit.client.RpcClient;
import io.github.nitouge.conduit.client.proxy.RpcClientProxy;
import io.github.nitouge.conduit.client.proxy.RpcInvocationHandler;
import io.github.nitouge.conduit.cluster.ClusterOptions;
import io.github.nitouge.conduit.common.exception.RpcException;
import io.github.nitouge.conduit.registry.Registry;
import org.springframework.aop.framework.AopProxyUtils;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.lang.NonNull;

import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 处理 {@code @RpcReference} 字段：为其创建一个走注册中心发现 + 集群容错 + 负载均衡的动态代理并注入。
 *
 * <p>作为 {@link BeanPostProcessor} 必须早于普通Bean创建，故对 {@link Registry} / {@link RpcClient}
 * 采用 {@link ObjectProvider} 延迟获取——仅在首次处理到 {@code @RpcReference} 字段时才解析，
 * 避免把它们过早进入BPP注册阶段（否则它们会绕过部分BeanPostProcessor，Spring会发WARN）。</p>
 *
 * <p><b>被AOP代理过的Bean也要能注入</b>：按 {@code AopUtils.getTargetClass} 找字段声明、
 * 把值设在 {@code AopProxyUtils.getSingletonTarget} 得到的目标对象上。照着 {@code bean.getClass()}
 * 遍历代理类找字段，只会一条都找不到而静默漏注入。</p>
 */
public class ReferenceAnnotationBeanPostProcessor implements BeanPostProcessor, DisposableBean {

    private final ObjectProvider<Registry> registryProvider;
    private final ObjectProvider<RpcClient> clientProvider;
    private final ObjectProvider<ConduitProperties> propertiesProvider;

    /**
     * 已创建的引用处理器。容器关闭时逐个反注册订阅——不这样做，每次启动/刷新容器都会在
     * 注册中心侧留下这批评判不再需要的listener（进程长跑 + 容器热刷新时会持续累积）。
     */
    private final List<RpcInvocationHandler> handlers = new CopyOnWriteArrayList<>();

    // 延迟解析后缓存（Bean后处理发生在容器刷新的单线程阶段，volatile足以保证可见性）
    private volatile Registry registry;
    private volatile RpcClient client;
    private volatile ConduitProperties properties;

    public ReferenceAnnotationBeanPostProcessor(ObjectProvider<Registry> registryProvider,
                                                ObjectProvider<RpcClient> clientProvider,
                                                ObjectProvider<ConduitProperties> propertiesProvider) {
        this.registryProvider = registryProvider;
        this.clientProvider = clientProvider;
        this.propertiesProvider = propertiesProvider;
    }

    @Override
    public Object postProcessBeforeInitialization(Object bean, @NonNull String beanName) throws BeansException {
        // 按「目标类」遍历，而不是bean.getClass()：bean可能已经被更早的BeanPostProcessor包成了JDK/CGLIB代理，
        // 代理类上没有@RpcReference字段——照着代理类遍历只会静默漏注入。
        Class<?> targetClass = AopUtils.getTargetClass(bean);
        Object target = injectionTarget(bean);
        // 沿继承链向上遍历，确保父类里的@RpcReference字段也被注入
        for (Class<?> clazz = targetClass; clazz != null && clazz != Object.class; clazz = clazz.getSuperclass()) {
            for (Field field : clazz.getDeclaredFields()) {
                RpcReference ref = field.getAnnotation(RpcReference.class);
                if (ref == null) {
                    continue;
                }
                if (!field.getType().isInterface()) {
                    throw new RpcException("@RpcReference必须标注在接口类型的字段上: "
                            + clazz.getName() + "#" + field.getName()
                            + "的类型" + field.getType().getName() + "不是接口");
                }
                RpcInvocationHandler handler = RpcClientProxy.createHandler(
                        field.getType(),
                        registry(),
                        client(),
                        ref.timeout(),
                        ref.cluster().getType(),
                        ref.loadbalance().getType(),
                        clusterOptions(ref),
                        new ReferenceOptions(ref.version(), ref.group(), ref.tag())
                );
                Object proxy = handler.newProxy();
                handlers.add(handler);
                field.setAccessible(true);
                try {
                    field.set(target, proxy);
                } catch (IllegalAccessException | IllegalArgumentException e) {
                    // 走到这里说明「字段属于目标对象，但我们拿不到目标对象」（例如被非Spring AOP的普通JDK代理包过）。
                    // 宁可启动失败说清原因，也不要留个null字段到运行时才炸。
                    throw new RpcException("@RpcReference注入失败: " + clazz.getName() + "#" + field.getName()
                            + "，bean(" + beanName + ")的实际类型是 " + bean.getClass().getName()
                            + " 且无法解析出目标对象（自定义代理请改用Spring AOP代理）", e);
                }
            }
        }
        return bean;
    }

    /**
     * 字段该设在哪个对象上。
     *
     * <p>Spring AOP代理（CGLIB/JDK）只是外壳，字段的宿主是<b>目标对象</b>：设在代理上时，
     * CGLIB代理会让代理实例多一份自己的字段、JDK代理则直接抛IllegalArgumentException；
     * 而业务代码始终运行在目标对象上，读到的会一直是null。</p>
     */
    private static Object injectionTarget(Object bean) {
        Object singletonTarget = AopProxyUtils.getSingletonTarget(bean);
        return (singletonTarget != null) ? singletonTarget : bean;
    }

    /**
     * 首次用到时才从容器取Registry（getObject返回同一单例，竞态下重复赋值无害）
     */
    private Registry registry() {
        Registry r = this.registry;
        if (r == null) {
            r = this.registry = registryProvider.getObject();
        }
        return r;
    }

    /**
     * 首次用到时才从容器取RpcClient
     */
    private RpcClient client() {
        RpcClient c = this.client;
        if (c == null) {
            c = this.client = clientProvider.getObject();
        }
        return c;
    }

    /**
     * 字段级重试配置覆盖全局配置（注解-1表示沿用全局）
     */
    private ClusterOptions clusterOptions(RpcReference ref) {
        ClusterOptions global = properties().toClusterOptions();
        return global.toBuilder()
                .retries(ref.retries() >= 0 ? ref.retries() : global.getRetries())
                .retryBackoffMs(ref.retryBackoffMs() >= 0
                        ? ref.retryBackoffMs() : global.getRetryBackoffMs())
                .build();
    }

    /**
     * 首次用到时才从容器取ConduitProperties
     */
    private ConduitProperties properties() {
        ConduitProperties p = this.properties;
        if (p == null) {
            p = this.properties = propertiesProvider.getObject();
        }
        return p;
    }

    /**
     * 容器关闭：释放所有引用持有的注册中心订阅。
     *
     * <p>顺序不保证——注册中心可能已经先被销毁（{@code Registry.destroy()}），
     * 反注册失败只记日志，不影响关闭流程。</p>
     */
    @Override
    public void destroy() {
        for (RpcInvocationHandler handler : handlers) {
            handler.close();
        }
        handlers.clear();
    }
}
