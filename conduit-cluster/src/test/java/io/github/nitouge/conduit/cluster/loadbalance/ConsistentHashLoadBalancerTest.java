package io.github.nitouge.conduit.cluster.loadbalance;

import io.github.nitouge.conduit.api.RpcRequest;
import io.github.nitouge.conduit.api.ServiceMeta;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 一致性哈希的两个承诺：<b>相同调用稳定落同一节点</b>（路由键不依赖对象身份）、
 * <b>候选集不变时不重复建环</b>。
 */
class ConsistentHashLoadBalancerTest {

    private final ServiceMeta a = new ServiceMeta("svc", "10.0.0.1", 1);
    private final ServiceMeta b = new ServiceMeta("svc", "10.0.0.2", 2);
    private final ServiceMeta c = new ServiceMeta("svc", "10.0.0.3", 3);

    private static RpcRequest request(String iface, Object... args) {
        RpcRequest request = new RpcRequest();
        request.setInterfaceName(iface);
        request.setMethodName("m");
        request.setArgs(args);
        return request;
    }

    @Test
    void stableForObjectsWithoutToString() {
        ConsistentHashLoadBalancer ch = new ConsistentHashLoadBalancer();
        List<ServiceMeta> list = Arrays.asList(a, b, c);

        // 没重写toString的对象只能按类型名参与路由：无论换多少个实例，都必须落在同一节点
        // （旧实现用deepToString，会拼进com.foo.User@1b6d3586这样的身份哈希，这里会散到各节点）
        ServiceMeta first = ch.select(list, request("ch.plain.Svc", new PlainUser("u1", 7)));
        for (int i = 0; i < 20; i++) {
            assertEquals(first, ch.select(list, request("ch.plain.Svc", new PlainUser("u1", 7))));
        }
    }

    @Test
    void stableForRecords() {
        ConsistentHashLoadBalancer ch = new ConsistentHashLoadBalancer();
        List<ServiceMeta> list = Arrays.asList(a, b, c);

        ServiceMeta first = ch.select(list, request("ch.record.Svc", new User("u1", 7)));
        assertEquals(first, ch.select(list, request("ch.record.Svc", new User("u1", 7))));
        assertEquals(first, ch.select(list, request("ch.record.Svc", new User("u1", 7))),
                "等值 record 的新实例必须落同一节点");
    }

    @Test
    void stableForArrays() {
        ConsistentHashLoadBalancer ch = new ConsistentHashLoadBalancer();
        List<ServiceMeta> list = Arrays.asList(a, b, c);

        ServiceMeta first = ch.select(list, request("ch.array.Svc", new long[]{1, 2, 3}, new String[]{"x", "y"}));
        assertEquals(first, ch.select(list, request("ch.array.Svc", new long[]{1, 2, 3}, new String[]{"x", "y"})),
                "等值数组的新实例必须落同一节点");
    }

    @Test
    void stableForCollectionsRegardlessOfImplementation() {
        ConsistentHashLoadBalancer ch = new ConsistentHashLoadBalancer();
        List<ServiceMeta> list = Arrays.asList(a, b, c);

        ServiceMeta first = ch.select(list, request("ch.coll.Svc", new ArrayList<>(List.of("a", "b"))));
        assertEquals(first, ch.select(list, request("ch.coll.Svc", List.of("a", "b"))));
    }

    @Test
    void stableForMapsRegardlessOfIterationOrder() {
        ConsistentHashLoadBalancer ch = new ConsistentHashLoadBalancer();
        List<ServiceMeta> list = Arrays.asList(a, b, c);

        Map<String, String> one = new LinkedHashMap<>();
        one.put("a", "1");
        one.put("b", "2");
        Map<String, String> reversed = new LinkedHashMap<>();
        reversed.put("b", "2");
        reversed.put("a", "1");

        // 迭代顺序不同、内容相同的两个map必须落同一节点（旧实现deepToString会把顺序也拼进键）
        assertEquals(ch.select(list, request("ch.map.Svc", one)),
                ch.select(list, request("ch.map.Svc", reversed)));
    }

    @Test
    void reusesRingWhileCandidatesUnchanged() {
        ConsistentHashLoadBalancer ch = new ConsistentHashLoadBalancer();
        List<ServiceMeta> list = Arrays.asList(a, b, c);

        ch.select(list, request("ch.cache.Svc", "k1"));
        ch.select(list, request("ch.cache.Svc", "k2"));
        ch.select(new ArrayList<>(list), request("ch.cache.Svc", "k3"));

        assertEquals(1L, ch.ringBuilds(), "候选集没变就不该重建哈希环");
    }

    @Test
    void rebuildsRingWhenCandidatesChange() {
        ConsistentHashLoadBalancer ch = new ConsistentHashLoadBalancer();
        RpcRequest request = request("ch.rebuild.Svc", "k");

        ch.select(Arrays.asList(a, b), request);
        ch.select(Arrays.asList(a, b), request);
        assertEquals(1L, ch.ringBuilds());

        ch.select(Arrays.asList(a, b, c), request);
        assertEquals(2L, ch.ringBuilds(), "实例上下线必须重建");

        // 只是注册中心返回的顺序变了：环的内容不变，不必重建
        ch.select(Arrays.asList(c, a, b), request);
        assertEquals(2L, ch.ringBuilds());
    }

    @Test
    void stillRoutesStablyAcrossRingRebuilds() {
        ConsistentHashLoadBalancer ch = new ConsistentHashLoadBalancer();
        List<ServiceMeta> three = Arrays.asList(a, b, c);

        ServiceMeta before = ch.select(three, request("ch.rebuild.stable.Svc", "user-42"));
        // 中间穿插一次候选集变化，把环换掉，再换回来
        ch.select(Arrays.asList(a, b), request("ch.rebuild.stable.Svc", "user-42"));
        assertEquals(before, ch.select(three, request("ch.rebuild.stable.Svc", "user-42")),
                "环重建后同一个键应回到同一个节点");
    }

    @Test
    void distributesKeysAcrossNodes() {
        ConsistentHashLoadBalancer ch = new ConsistentHashLoadBalancer();
        List<ServiceMeta> list = Arrays.asList(a, b, c);

        Set<ServiceMeta> touched = new HashSet<>();
        for (int i = 0; i < 300; i++) {
            touched.add(ch.select(list, request("ch.spread.Svc", "key-" + i)));
        }
        assertEquals(Set.of(a, b, c), touched, "300个不同键应覆盖全部节点");
    }

    @Test
    void routingKeyIgnoresObjectIdentity() {
        String one = RoutingKey.of(request("k.Svc", new PlainUser("u1", 7)));
        String other = RoutingKey.of(request("k.Svc", new PlainUser("u1", 7)));
        assertEquals(one, other);
    }

    @Test
    void routingKeyKeepsValuesApart() {
        assertNotEquals(RoutingKey.of(request("k.Svc", "abc")), RoutingKey.of(request("k.Svc", "abd")));
        // 类型也进键：1和1L不是同一个实参
        assertNotEquals(RoutingKey.of(request("k.Svc", 1)), RoutingKey.of(request("k.Svc", 1L)));
        // null与字符串"null"不能混为一谈
        assertNotEquals(RoutingKey.of(request("k.Svc", (Object) null)), RoutingKey.of(request("k.Svc", "null")));
        // 长度前缀：["ab"]与["a","b"]不能编码成同一串
        assertNotEquals(RoutingKey.of(request("k.Svc", (Object) new String[]{"ab"})),
                RoutingKey.of(request("k.Svc", new String[]{"a", "b"})));
    }

    @Test
    void routingKeyBoundsLongTextAndBinaryPayload() {
        String huge = "x".repeat(10_000);
        String key = RoutingKey.of(request("k.Svc", huge));
        assertTrue(key.length() < 512, "超长字符串只记前缀 + 稳定哈希，键长必须有界：" + key.length());
        assertEquals(key, RoutingKey.of(request("k.Svc", "x".repeat(10_000))));

        String binary = RoutingKey.of(request("k.Svc", new byte[1 << 20]));
        assertTrue(binary.length() < 64, "byte[]只记长度与摘要：" + binary.length());
    }

    @Test
    void routingKeySurvivesSelfReferentialCollections() {
        List<Object> self = new ArrayList<>();
        self.add(self);
        assertDoesNotThrow(() -> RoutingKey.of(request("k.Svc", self)));
    }

    @Test
    void toleratesNullRequest() {
        ConsistentHashLoadBalancer ch = new ConsistentHashLoadBalancer();
        assertNotNull(ch.select(Arrays.asList(a, b), null));
    }

    @Test
    void emptyCandidatesYieldNull() {
        ConsistentHashLoadBalancer ch = new ConsistentHashLoadBalancer();
        assertNull(ch.select(List.of(), request("ch.empty.Svc", "k")));
    }

    /** 刻意不重写toString：模拟「普通POJO」，用于验证路由键不依赖对象身份 */
    private static final class PlainUser {

        private final String id;
        private final int age;

        private PlainUser(String id, int age) {
            this.id = id;
            this.age = age;
        }
    }

    /** record自带toString，按值参与路由 */
    private record User(String id, int age) {
    }
}
