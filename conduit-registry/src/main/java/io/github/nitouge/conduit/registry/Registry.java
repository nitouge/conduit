package io.github.nitouge.conduit.registry;

import io.github.nitouge.conduit.api.ServiceMeta;

import java.util.List;

/**
 * 注册中心抽象——一个RPC框架真正需要它的四件事：注册、注销、发现、监听。
 *
 * <p>无论Nacos/ZooKeeper/Etcd，本质都是register/unregister/lookup(discover)/watch(subscribe)。
 * 上层（server/client）只面向本接口编程，<b>绝不new具体实现</b>。SPI扩展点在
 * {@link RegistryFactory}（按scheme选实现），经 {@link Registries} 取用。</p>
 */
public interface Registry {

    /** 注册一个服务实例（提供者启动时调用） */
    void register(ServiceMeta service);

    /** 注销一个服务实例（提供者优雅停机时调用） */
    void unregister(ServiceMeta service);

    /** 发现某服务的全部可用实例（消费者调用前查询，带本地缓存兜底） */
    List<ServiceMeta> discover(String serviceName);

    /** 订阅某服务的实例变更，变更时回调 {@link NotifyListener} */
    void subscribe(String serviceName, NotifyListener listener);

    /**
     * 取消订阅，释放 {@link #subscribe} 注册的 listener。
     *
     * <p>不释放会怎样：listener 只增不减，长跑进程里每次创建引用都留一条；
     * 有 watch/长轮询的后端还会一直占着监听器。实现方应在<b>最后一个</b> listener 被移除时
     * 真正释放后端订阅（见 {@code AbstractRegistry}）。</p>
     *
     * <p>实现应保证幂等：未知 listener、重复取消都是无操作。</p>
     */
    void unsubscribe(String serviceName, NotifyListener listener);

    /** 关闭注册中心客户端，释放连接 */
    void destroy();
}
