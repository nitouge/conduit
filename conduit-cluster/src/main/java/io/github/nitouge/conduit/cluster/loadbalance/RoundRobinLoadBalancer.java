package io.github.nitouge.conduit.cluster.loadbalance;

import io.github.nitouge.conduit.api.RpcRequest;
import io.github.nitouge.conduit.api.ServiceMeta;
import io.github.nitouge.conduit.cluster.LoadBalancer;
import org.apache.commons.collections4.CollectionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 轮询：按接口维度各持一份相位，依次轮流选中各实例。
 *
 * <p><b>相位挂在「上一次选中的实例」上，而不是「计数器 % 当前列表长度」上。</b>
 * 后者写起来更短，但候选列表并不恒定：</p>
 * <ul>
 *   <li>{@code failover} 每重选一次就传一个更短的列表（已试过的节点被移走）；</li>
 *   <li>注册中心上下线会让列表变长变短。</li>
 * </ul>
 * <p>一旦对「当前长度」取模，列表一变化相位就整体漂移，最直接的后果是同一个实例被连续选中
 * （例如3个节点轮询到b时a下线，{@code 2 % 2 = 0} 又选中b）。这里的做法是：候选集变化时
 * 把相位搬到新列表上——从「上一次选中的实例」在新列表里的后继继续，既不重复也不整体跳变。</p>
 *
 * <p>计数器按 interfaceName 区分，避免不同服务相互干扰；为简单起见不做带权平滑轮询。</p>
 */
public class RoundRobinLoadBalancer implements LoadBalancer {

    private static final Logger log = LoggerFactory.getLogger(RoundRobinLoadBalancer.class);

    /** 每个接口一份轮询相位；接口数有上界（由引用的服务数量决定），不会无限增长 */
    private final Map<String, Phase> phases = new ConcurrentHashMap<>();

    @Override
    public ServiceMeta select(List<ServiceMeta> services, RpcRequest request) {
        if (CollectionUtils.isEmpty(services)) {
            log.warn("[RoundRobinLoadBalancer] 候选实例为空");
            return null;
        }
        String key = request == null ? "" : String.valueOf(request.getInterfaceName());
        int index = phases.computeIfAbsent(key, k -> new Phase()).nextIndex(services);
        ServiceMeta serviceMeta = services.get(index);
        log.debug("[RoundRobinLoadBalancer] select index={}/{} service={} -> {}:{}",
                index, services.size(),
                serviceMeta.getServiceName(),
                serviceMeta.getHost(), serviceMeta.getPort());
        return serviceMeta;
    }

    /**
     * 一个接口的轮询相位。
     *
     * <p>只有在候选集（实例快照）变化时才重建快照并搬相位；常态下就是取一个下标自增，
     * 所以锁的临界区很短。</p>
     */
    private static final class Phase {

        /** 最近一次参与轮询的实例快照，元素为 {@code host:port}（顺序敏感） */
        private String[] snapshot;

        /** 快照指纹：候选集没变就不必每次重建快照数组 */
        private long fingerprint;

        /** 下一个要选的下标（相对 {@link #snapshot}，恒在 {@code [0, snapshot.length]}） */
        private int next;

        /** 返回本次应选的下标；候选集变化时先把相位搬到新列表上 */
        synchronized int nextIndex(List<ServiceMeta> services) {
            int size = services.size();
            long current = fingerprint(services);
            if (snapshot == null || current != fingerprint) {
                String[] latest = new String[size];
                for (int i = 0; i < size; i++) {
                    latest[i] = nodeKey(services.get(i));
                }
                // next是「下一个」的下标，所以上一个被选中的实例在snapshot[next - 1]处
                next = snapshot == null ? 0 : indexAfter(latest, snapshot[Math.floorMod(next - 1, snapshot.length)]);
                snapshot = latest;
                fingerprint = current;
            }
            // 用真实length兜底：指纹万一撞上不同内容，也不会越界
            int index = Math.floorMod(next, size);
            next = index + 1;
            return index;
        }
    }

    /** 新列表里 {@code last} 的后继位置；{@code last} 已不在列表里（被摘除）则从头开始 */
    private static int indexAfter(String[] nodes, String last) {
        for (int i = 0; i < nodes.length; i++) {
            if (nodes[i].equals(last)) {
                return i + 1;
            }
        }
        return 0;
    }

    /** 候选集指纹（顺序敏感）：变了才需要重建快照 */
    private static long fingerprint(List<ServiceMeta> services) {
        long h = services.size();
        for (ServiceMeta service : services) {
            long host = service.getHost() == null ? 0 : service.getHost().hashCode();
            h = 31 * h + ((host << 32) ^ service.getPort());
        }
        return h;
    }

    /** 实例身份：{@code host:port}（与ServiceMeta#equals的节点身份一致） */
    private static String nodeKey(ServiceMeta service) {
        return service.getHost() + ":" + service.getPort();
    }
}
