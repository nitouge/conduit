package io.github.nitouge.conduit.cluster.loadbalance;

import io.github.nitouge.conduit.api.RpcRequest;
import io.github.nitouge.conduit.api.ServiceMeta;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * 轮询的相位语义：候选集（实例列表）变化时不能重复选中同一个实例、也不能整体跳变。
 *
 * <p>这些都是旧实现（`计数器 % 当前列表长度`）会挂掉的场景：{@code failover} 每重选一次传的
 * 都是更短的列表，注册中心上下线也会改长度。</p>
 */
class RoundRobinLoadBalancerTest {

    private final ServiceMeta a = new ServiceMeta("svc", "10.0.0.1", 1);
    private final ServiceMeta b = new ServiceMeta("svc", "10.0.0.2", 2);
    private final ServiceMeta c = new ServiceMeta("svc", "10.0.0.3", 3);

    private static RpcRequest request(String iface) {
        RpcRequest request = new RpcRequest();
        request.setInterfaceName(iface);
        request.setMethodName("m");
        request.setArgs(new Object[0]);
        return request;
    }

    @Test
    void cyclesThroughAllNodesInOrder() {
        RoundRobinLoadBalancer rr = new RoundRobinLoadBalancer();
        List<ServiceMeta> list = Arrays.asList(a, b, c);

        assertEquals(Arrays.asList(a, b, c, a, b, c), pick(rr, list, request("rr.cycle.Svc"), 6));
    }

    @Test
    void continuesRotationForEqualListInstance() {
        RoundRobinLoadBalancer rr = new RoundRobinLoadBalancer();
        RpcRequest request = request("rr.equal.Svc");
        List<ServiceMeta> list = Arrays.asList(a, b, c);

        assertEquals(a, rr.select(list, request));
        assertEquals(b, rr.select(new ArrayList<>(list), request), "等值的新列表实例应继续轮询，而不是从头开始");
        assertEquals(c, rr.select(list, request));
    }

    @Test
    void doesNotRepeatLastNodeWhenNodeLeaves() {
        RoundRobinLoadBalancer rr = new RoundRobinLoadBalancer();
        RpcRequest request = request("rr.leave.Svc");
        List<ServiceMeta> all = Arrays.asList(a, b, c);

        assertEquals(a, rr.select(all, request));
        assertEquals(b, rr.select(all, request));

        // a下线：接着上一次选中的b之后选c；旧实现会算出2 % 2 = 0 又把b选一遍
        assertEquals(c, rr.select(Arrays.asList(b, c), request));
    }

    @Test
    void continuesAfterLastPickedNodeWhenNodeJoins() {
        RoundRobinLoadBalancer rr = new RoundRobinLoadBalancer();
        RpcRequest request = request("rr.join.Svc");
        List<ServiceMeta> two = Arrays.asList(a, b);

        assertEquals(a, rr.select(two, request));
        assertEquals(b, rr.select(two, request));
        assertEquals(a, rr.select(two, request));

        // c加入：上一次选中a，下一个就应该轮到b（而不是按新长度取模算出来的别的节点）
        assertEquals(b, rr.select(Arrays.asList(a, b, c), request));
    }

    @Test
    void restartsFromFirstNodeWhenLastPickedNodeIsGone() {
        RoundRobinLoadBalancer rr = new RoundRobinLoadBalancer();
        RpcRequest request = request("rr.gone.Svc");

        assertEquals(a, rr.select(Arrays.asList(a, b), request));
        assertEquals(b, rr.select(Arrays.asList(a, b), request));

        // 整批换成两个全新节点：上一次选中的节点已不在候选里，从头开始
        ServiceMeta x = new ServiceMeta("svc", "10.0.0.9", 9);
        ServiceMeta y = new ServiceMeta("svc", "10.0.0.8", 8);
        assertEquals(x, rr.select(Arrays.asList(x, y), request));
        assertEquals(y, rr.select(Arrays.asList(x, y), request));
    }

    @Test
    void shrinksToOneNodeLikeFailoverRetry() {
        RoundRobinLoadBalancer rr = new RoundRobinLoadBalancer();
        RpcRequest request = request("rr.shrink.Svc");

        // 模拟failover：首选a，失败后候选被摘成[b, c]，再失败摘成[c]
        assertEquals(a, rr.select(Arrays.asList(a, b, c), request));
        assertEquals(b, rr.select(Arrays.asList(b, c), request));
        assertEquals(c, rr.select(Arrays.asList(c), request));
    }

    @Test
    void alwaysReturnsTheOnlyNode() {
        RoundRobinLoadBalancer rr = new RoundRobinLoadBalancer();
        RpcRequest request = request("rr.single.Svc");
        for (int i = 0; i < 5; i++) {
            assertEquals(a, rr.select(List.of(a), request));
        }
    }

    @Test
    void independentPhasesPerInterface() {
        RoundRobinLoadBalancer rr = new RoundRobinLoadBalancer();
        List<ServiceMeta> list = Arrays.asList(a, b, c);

        assertEquals(a, rr.select(list, request("rr.iface.one")));
        assertEquals(b, rr.select(list, request("rr.iface.one")));
        assertEquals(a, rr.select(list, request("rr.iface.two")), "另一个接口的相位不应被前一个接口推动");
    }

    @Test
    void emptyCandidatesYieldNull() {
        RoundRobinLoadBalancer rr = new RoundRobinLoadBalancer();
        assertNull(rr.select(List.of(), request("rr.empty.Svc")));
    }

    private static List<ServiceMeta> pick(RoundRobinLoadBalancer rr, List<ServiceMeta> list,
                                          RpcRequest request, int times) {
        List<ServiceMeta> picked = new ArrayList<>(times);
        for (int i = 0; i < times; i++) {
            picked.add(rr.select(list, request));
        }
        return picked;
    }
}
