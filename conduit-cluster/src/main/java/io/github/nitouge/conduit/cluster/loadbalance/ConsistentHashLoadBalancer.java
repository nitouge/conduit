package io.github.nitouge.conduit.cluster.loadbalance;

import io.github.nitouge.conduit.api.RpcRequest;
import io.github.nitouge.conduit.api.ServiceMeta;
import io.github.nitouge.conduit.cluster.LoadBalancer;
import io.github.nitouge.conduit.common.exception.RpcException;
import org.apache.commons.collections4.CollectionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * 一致性哈希：相同请求参数总路由到同一实例（适合有状态/缓存亲和场景）。
 *
 * <p>每个实例放 {@value #VIRTUAL_NODES} 个虚拟节点到哈希环以均衡分布；按
 * {@code hash(接口 + 方法 + 实参)} 在环上顺时针找第一个实例。</p>
 *
 * <p><b>两点工程上的取舍：</b></p>
 * <ol>
 *   <li><b>环按候选集缓存</b>：一环160×N个虚拟节点，每次调用重建等于每次调用做160×N次MD5，
 *       在大促式的热点路径上纯属浪费。候选集指纹不变就直接复用上次建好的环，只有上下线时才重建
 *       （{@link #ringBuilds()} 可观测重建次数）。</li>
 *   <li><b>路由键不用 {@code Arrays.deepToString}</b>：它对没重写 {@code toString} 的对象会拼进
 *       身份哈希，换个实例就换节点，亲和形同虚设。改用 {@link RoutingKey} 的稳定编码。</li>
 * </ol>
 *
 * <p>因为环是复用的，环里存的 {@link ServiceMeta} 是<b>建环那一刻的实例快照</b>；同一节点换了权重等
 * 属性时返回的仍是旧对象。节点身份（{@code serviceName + host + port}）不变，调用链下游只用
 * host/port，所以不影响正确性。</p>
 */
public class ConsistentHashLoadBalancer implements LoadBalancer {

    private static final Logger log = LoggerFactory.getLogger(ConsistentHashLoadBalancer.class);

    /** 每个实例的虚拟节点数：越多哈希环越均匀，环也越大 */
    private static final int VIRTUAL_NODES = 160;

    /** 哈希环重建次数（观测用：候选集稳定的正常运行下不应持续增长） */
    private final LongAdder ringBuilds = new LongAdder();

    /** 环缓存：发布后不再修改，可安全被多线程共享 */
    private volatile Ring ringCache;

    /** MD5不是线程安全的，按线程复用实例；用完 {@code digest()} 会自动复位 */
    private static final ThreadLocal<MessageDigest> MD5 = ThreadLocal.withInitial(() -> {
        try {
            return MessageDigest.getInstance("MD5");
        } catch (NoSuchAlgorithmException e) {
            throw new RpcException("MD5不可用", e);
        }
    });

    @Override
    public ServiceMeta select(List<ServiceMeta> services, RpcRequest request) {
        if (CollectionUtils.isEmpty(services)) {
            log.warn("[ConsistentHashLoadBalancer] 候选实例为空");
            return null;
        }
        SortedMap<Long, ServiceMeta> ring = ring(services);
        long key = hash(RoutingKey.of(request));
        SortedMap<Long, ServiceMeta> tail = ring.tailMap(key);
        Long target = tail.isEmpty() ? ring.firstKey() : tail.firstKey();
        ServiceMeta serviceMeta = ring.get(target);
        log.debug("[ConsistentHashLoadBalancer] select key={} service={} -> {}:{}",
                key, serviceMeta.getServiceName(),
                serviceMeta.getHost(), serviceMeta.getPort());
        return serviceMeta;
    }

    /** 哈希环重建次数；只在候选集变化时增长 */
    public long ringBuilds() {
        return ringBuilds.sum();
    }

    /** 取哈希环：候选集指纹没变就复用缓存，变了才重建 */
    private SortedMap<Long, ServiceMeta> ring(List<ServiceMeta> services) {
        long fingerprint = fingerprint(services);
        Ring cached = ringCache;
        if (cached != null && cached.fingerprint == fingerprint) {
            return cached.nodes;
        }
        SortedMap<Long, ServiceMeta> nodes = new TreeMap<>();
        for (ServiceMeta service : services) {
            String node = service.getHost() + ":" + service.getPort();
            for (int i = 0; i < VIRTUAL_NODES; i++) {
                nodes.put(hash(node + "#" + i), service);
            }
        }
        ringCache = new Ring(fingerprint, nodes);
        ringBuilds.increment();
        log.debug("[ConsistentHashLoadBalancer] 重建哈希环：{} 个实例 × {} 个虚拟节点",
                services.size(), VIRTUAL_NODES);
        return nodes;
    }

    /** 候选集指纹（与顺序无关）：环的内容只取决于节点集合，注册中心换个顺序不必重建 */
    private static long fingerprint(List<ServiceMeta> services) {
        long h = services.size();
        for (ServiceMeta service : services) {
            long host = service.getHost() == null ? 0 : service.getHost().hashCode();
            h += (host << 32) ^ service.getPort();
        }
        return h;
    }

    /** 取MD5前8字节作为环上的long位置 */
    private static long hash(String key) {
        byte[] digest = MD5.get().digest(key.getBytes(StandardCharsets.UTF_8));
        long h = 0;
        for (int i = 0; i < 8; i++) {
            h = (h << 8) | (digest[i] & 0xFF);
        }
        return h & 0x7FFFFFFFFFFFFFFFL; // 非负
    }

    /** 环缓存条目：指纹 + 不可变的环 */
    private static final class Ring {

        private final long fingerprint;
        private final SortedMap<Long, ServiceMeta> nodes;

        private Ring(long fingerprint, SortedMap<Long, ServiceMeta> nodes) {
            this.fingerprint = fingerprint;
            this.nodes = nodes;
        }
    }
}
