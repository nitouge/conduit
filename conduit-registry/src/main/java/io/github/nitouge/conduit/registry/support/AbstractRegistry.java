package io.github.nitouge.conduit.registry.support;

import io.github.nitouge.conduit.api.ServiceMeta;
import io.github.nitouge.conduit.common.exception.RpcException;
import io.github.nitouge.conduit.registry.NotifyListener;
import io.github.nitouge.conduit.registry.Registry;
import org.apache.commons.collections4.CollectionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 注册中心抽象基类：用模板方法把可用性兜底与订阅生命周期收敛在一处，具体后端只需实现do*方法。
 *
 * <p>核心能力——<b>本地缓存兜底</b>：每次成功discover都缓存最近一次结果；当注册中心不可用时，
 * discover退回到本地缓存，让消费者在注册中心宕机期间仍能调用既有提供者。subscribe收到推送时
 * 也会刷新该缓存。</p>
 *
 * <p><b>缓存写入是带序号的，不是简单的 last-writer-wins。</b>discover 与 push 是两条并发写通道：
 * 一次 discover 可能在推送发生<b>之前</b>发起、却在推送<b>之后</b>返回，此时它手里是过期列表，
 * 若直接覆盖缓存，就用旧数据把新数据冲掉了（随后的兜底会返回已经不存在的节点）。所以两者都先领一个
 * 单调递增的序号——discover 在<b>发起时</b>领、push 在<b>到达时</b>领——写缓存时只接受更大的序号。</p>
 *
 * <p><b>订阅是可以释放的。</b>同一 serviceName 只向后端注册一个监听器、本地对多个业务 listener
 * fan-out；{@link #unsubscribe} 移走一个 listener，移走最后一个时才释放后端订阅。
 * 否则每次创建代理都会挂一个 listener，长跑进程里只增不减。</p>
 */
public abstract class AbstractRegistry implements Registry {

    private static final Logger log = LoggerFactory.getLogger(AbstractRegistry.class);

    /** 本地缓存：serviceName -> 最近一次已知的实例快照（带写入序号） */
    private final Map<String, CacheEntry> cache = new ConcurrentHashMap<>();

    /** 已订阅服务：serviceName -> subscription。每个服务只向后端注册一个监听器，本地fan-out。 */
    private final Map<String, Subscription> subscribers = new ConcurrentHashMap<>();

    /**
     * 缓存写入序号。discover 在发起时取号、push 在到达时取号，
     * 于是「晚发起的一定更」这个直觉不成立，但「晚发生的一定更大」成立，写缓存时只认大号。
     */
    private final AtomicLong sequence = new AtomicLong();

    @Override
    public void register(ServiceMeta service) {
        log.debug("[AbstractRegistry] register {}:{}:{} weight={}",
                service.getServiceName(), service.getHost(), service.getPort(), service.getWeight());
        doRegister(service);
    }

    @Override
    public void unregister(ServiceMeta service) {
        log.debug("[AbstractRegistry] unregister {}:{}:{}",
                service.getServiceName(), service.getHost(), service.getPort());
        doUnregister(service);
    }

    @Override
    public List<ServiceMeta> discover(String serviceName) {
        // 先取号再去问后端：这次 discover 的结果在"发起时刻"就已经定级了，
        // 期间发生的推送序号更大，回来后不会把它覆盖掉。
        long seq = sequence.incrementAndGet();
        try {
            List<ServiceMeta> live = doDiscover(serviceName);
            // 只缓存非空结果：一次成功但为空的发现（provider临时全下线）不应覆盖之前的好缓存，
            // 否则随后注册中心宕机时兜底会退化成空。空结果本次照常返回（反映实时状态）。
            if (CollectionUtils.isNotEmpty(live)) {
                cachePut(serviceName, seq, live);
            }
            log.debug("[AbstractRegistry] discover {} -> {}个实例 (cache size={})",
                    serviceName, live == null ? 0 : live.size(),
                    cachedSize(serviceName));
            return live;
        } catch (Throwable t) {
            List<ServiceMeta> cached = cached(serviceName);
            if (cached != null) {
                log.warn("发现服务{}失败，使用本地缓存兜底（{}个实例）: {}", serviceName, cached.size(), t.toString());
                return cached;
            }
            throw new RpcException("发现服务失败且无本地缓存: " + serviceName, t);
        }
    }

    @Override
    public void subscribe(String serviceName, NotifyListener listener) {
        if (listener == null) {
            return;
        }
        Subscription subscription;
        boolean needBackendSubscribe;
        synchronized (subscribers) {
            subscription = subscribers.computeIfAbsent(serviceName, Subscription::new);
            subscription.listeners.addIfAbsent(listener);
            needBackendSubscribe = !subscription.backendSubscribed;
            // 先置位再订阅：并发订阅同一服务时，只有一个线程会真正打后端
            subscription.backendSubscribed = true;
        }
        if (needBackendSubscribe) {
            try {
                // 首次订阅：注册唯一的后端分发器。每次推送先刷新本地缓存（只缓存非空，避免空事件毒化兜底缓存），
                // 再fan-out给所有业务listener；业务listener仍能收到空列表以感知下线。
                doSubscribe(serviceName, services -> onPush(subscription, services));
                log.debug("[AbstractRegistry] subscribe {} 注册新的后端订阅", serviceName);
            } catch (RuntimeException e) {
                synchronized (subscribers) {
                    subscription.backendSubscribed = false;
                }
                throw e;
            }
        } else {
            log.debug("[AbstractRegistry] subscribe {} 复用已有订阅，追加listener", serviceName);
        }
        // 新listener立即拿到当前已知列表：复用的后端订阅不会再单独为它推一次
        replayCache(serviceName, listener);
    }

    @Override
    public void unsubscribe(String serviceName, NotifyListener listener) {
        if (listener == null) {
            return;
        }
        boolean released;
        synchronized (subscribers) {
            Subscription subscription = subscribers.get(serviceName);
            if (subscription == null || !subscription.listeners.remove(listener)) {
                return;
            }
            released = subscription.listeners.isEmpty();
            if (released) {
                subscribers.remove(serviceName, subscription);
                subscription.backendSubscribed = false;
            }
        }
        if (released) {
            log.debug("[AbstractRegistry] unsubscribe {} 已无listener，释放后端订阅", serviceName);
            doUnsubscribe(serviceName);
        }
    }

    /** 后端推送：先按到达序号刷缓存，再fan-out（业务listener能收到空列表，从而感知实例全部下线） */
    private void onPush(Subscription subscription, List<ServiceMeta> services) {
        long seq = sequence.incrementAndGet();
        int count = services == null ? 0 : services.size();
        log.debug("[AbstractRegistry] subscribe push 收到 {} 实例数={} (非空才缓存: {})",
                subscription.serviceName, count, CollectionUtils.isNotEmpty(services));
        if (CollectionUtils.isNotEmpty(services)) {
            cachePut(subscription.serviceName, seq, services);
        }
        for (NotifyListener listener : subscription.listeners) {
            listener.notify(services);
        }
    }

    /** 写入缓存：只有序号更大（更晚发生）的快照才生效 */
    private void cachePut(String serviceName, long seq, List<ServiceMeta> services) {
        CacheEntry candidate = new CacheEntry(seq, new ArrayList<>(services));
        cache.merge(serviceName, candidate,
                (old, newer) -> newer.sequence > old.sequence ? newer : old);
    }

    private List<ServiceMeta> cached(String serviceName) {
        CacheEntry entry = cache.get(serviceName);
        return entry == null ? null : entry.services;
    }

    private int cachedSize(String serviceName) {
        List<ServiceMeta> services = cached(serviceName);
        return services == null ? 0 : services.size();
    }

    private void replayCache(String serviceName, NotifyListener listener) {
        List<ServiceMeta> known = cached(serviceName);
        if (known != null) {
            listener.notify(known);
        }
    }

    protected abstract void doRegister(ServiceMeta service);

    protected abstract void doUnregister(ServiceMeta service);

    protected abstract List<ServiceMeta> doDiscover(String serviceName);

    protected abstract void doSubscribe(String serviceName, NotifyListener listener);

    /**
     * 释放某个服务在后端的订阅（最后一个业务listener被移除时调用）。
     *
     * <p>默认空实现：后端没有真正的"反订阅"能力时可以不管——本地fan-out已经断开，不会再回调业务。
     * 有 watch/长轮询的后端（Nacos/ZooKeeper/Etcd）应覆盖它，否则后端侧监听器只增不减。</p>
     */
    protected void doUnsubscribe(String serviceName) {
    }

    @Override
    public abstract void destroy();

    /** 缓存条目：写入序号 + 实例快照（快照只读，避免调用方改动缓存） */
    private static final class CacheEntry {

        private final long sequence;
        private final List<ServiceMeta> services;

        private CacheEntry(long sequence, List<ServiceMeta> services) {
            this.sequence = sequence;
            // 调用方传进来的已是副本，这里只做只读包装，防止后续被外部改动
            this.services = Collections.unmodifiableList(services);
        }
    }

    /** 一个服务的订阅状态：业务listener列表 + 是否已经向后端注册过分发器 */
    private static final class Subscription {

        private final String serviceName;
        private final CopyOnWriteArrayList<NotifyListener> listeners = new CopyOnWriteArrayList<>();

        /** 受 {@code subscribers} 锁保护 */
        private boolean backendSubscribed;

        private Subscription(String serviceName) {
            this.serviceName = serviceName;
        }
    }
}
