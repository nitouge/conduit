package io.github.nitouge.conduit.cluster.loadbalance;

import io.github.nitouge.conduit.api.RpcRequest;

import java.lang.reflect.Array;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 一致性哈希的路由键：把「接口 + 方法 + 实参」编码成一个<b>跨调用、跨进程稳定</b>的字符串。
 *
 * <p><b>为什么不能直接用 {@code Arrays.deepToString(args)}：</b>它内部对每个元素调
 * {@code toString()}，而没重写 {@code toString} 的对象用的是 {@code Object.toString()}——里面带
 * 身份哈希（形如 {@code com.foo.User@1b6d3586}）。同一个逻辑请求换一个对象实例就变成另一个键，
 * 一致性哈希随之失效：本该亲和到同一节点的请求被打散到所有节点上，缓存亲和彻底没有意义。
 * 反过来，用 {@code hashCode()} 或序列化字节也有问题：哈希会撞、序列化受字段顺序与实现细节影响，
 * 而且都要额外依赖。</p>
 *
 * <p>这里的编码只依赖「值」或「类型名」，永不依赖对象身份：</p>
 *
 * <table border="1">
 *   <caption>编码规则</caption>
 *   <tr><th>实参形态</th><th>编码</th></tr>
 *   <tr><td>标量（字符串/包装类型/枚举/字符/时间/UUID/Date）</td>
 *       <td>类型名 + 值；{@code Date} 用毫秒数（{@code toString} 受时区/语言影响）</td></tr>
 *   <tr><td>数组</td><td>长度前缀 + 逐元素递归；{@code byte[]} 只记长度与 {@code Arrays.hashCode}，避免大payload进键</td></tr>
 *   <tr><td>集合</td><td>按迭代顺序递归；{@code Set} 建议用有序实现，否则顺序不保证</td></tr>
 *   <tr><td>Map</td><td>每个entry先单独编码，再按字符串排序，消除哈希表迭代顺序的影响</td></tr>
 *   <tr><td>普通对象</td><td>重写了 {@code toString} 就按值；没重写则<b>只保留类名</b>——宁可粗一点，也要稳定</td></tr>
 * </table>
 *
 * <p>两个上界，防止病态实参把一次选址的开销放大：超长字符串只保留前
 * {@value #MAX_TEXT} 个字符加 {@code String#hashCode}（该哈希由 JDK 规范固定，跨进程稳定），
 * 嵌套超过 {@value #MAX_DEPTH} 层退化为类名；自引用容器编码为 {@code <cycle>}，不会无限递归。</p>
 *
 * <p>注意：编码有损，不同实参<b>可能</b>撞到同一个键——那只会让分布粗一点，不会破坏
 * 「相同调用稳定落同一节点」这个契约。</p>
 */
final class RoutingKey {

    /** 进键的字符串最大长度，超出部分用 {@code String#hashCode} 摘要 */
    private static final int MAX_TEXT = 128;

    /** 嵌套深度上限 */
    private static final int MAX_DEPTH = 8;

    /** 类是否重写了 {@code toString}：没重写的带身份哈希，不能进键（按类缓存，避免每次反射） */
    private static final Map<Class<?>, Boolean> TO_STRING = new ConcurrentHashMap<>();

    private RoutingKey() {
    }

    /**
     * 编码一次调用的路由键。
     *
     * @param request 本次请求；为 {@code null} 时返回空串（此时环上所有键都会落到第一个节点）
     * @return 稳定的路由键字符串
     */
    static String of(RpcRequest request) {
        if (request == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder(64);
        sb.append(request.getInterfaceName()).append('#').append(request.getMethodName()).append('#');
        Object[] args = request.getArgs();
        if (args == null) {
            return sb.append('-').toString();
        }
        sb.append(args.length).append(':');
        Path path = new Path();
        for (Object arg : args) {
            append(sb, arg, path, 1);
        }
        return sb.toString();
    }

    private static void append(StringBuilder sb, Object value, Path path, int depth) {
        if (value == null) {
            sb.append('~');
            return;
        }
        Class<?> type = value.getClass();
        if (depth > MAX_DEPTH) {
            sb.append('<').append(type.getName()).append('>');
            return;
        }
        if (type.isArray()) {
            appendArray(sb, value, path, depth);
            return;
        }
        if (value instanceof Collection<?> collection) {
            appendCollection(sb, collection, path, depth);
            return;
        }
        if (value instanceof Map<?, ?> map) {
            appendMap(sb, map, path, depth);
            return;
        }
        if (appendScalar(sb, value)) {
            return;
        }
        // 普通对象：有可用的toString就按值，否则退化为类名（Object.toString带身份哈希，不可用）
        sb.append('o').append(type.getName()).append(':');
        if (hasMeaningfulToString(type)) {
            sb.append(value);
        }
        sb.append(';');
    }

    /** 标量按「类型名 + 值」编码；不是标量返回false */
    private static boolean appendScalar(StringBuilder sb, Object value) {
        if (value instanceof CharSequence text) {
            String s = text instanceof String str ? str : text.toString();
            sb.append('s').append(s.length()).append(':');
            if (s.length() <= MAX_TEXT) {
                sb.append(s);
            } else {
                sb.append(s, 0, MAX_TEXT).append('#').append(s.hashCode());
            }
            sb.append(';');
            return true;
        }
        if (value instanceof Number || value instanceof Boolean || value instanceof Character
                || value instanceof Enum<?>) {
            appendTypedValue(sb, value);
            return true;
        }
        if (value instanceof Date date) {
            sb.append('d').append(date.getTime()).append(';');
            return true;
        }
        if (value instanceof UUID || value instanceof TemporalAccessor) {
            appendTypedValue(sb, value);
            return true;
        }
        return false;
    }

    private static void appendTypedValue(StringBuilder sb, Object value) {
        sb.append('v').append(value.getClass().getSimpleName()).append(':').append(value).append(';');
    }

    private static void appendArray(StringBuilder sb, Object array, Path path, int depth) {
        // byte[]常用于二进制参数：按内容摘要即可，不能把整个payload拼进键
        if (array instanceof byte[] bytes) {
            sb.append('y').append(bytes.length).append(':').append(Arrays.hashCode(bytes)).append(';');
            return;
        }
        if (path.enter(array)) {
            sb.append("<cycle>");
            return;
        }
        int length = Array.getLength(array);
        sb.append('[').append(length).append(':');
        for (int i = 0; i < length; i++) {
            append(sb, Array.get(array, i), path, depth + 1);
        }
        sb.append(']');
        path.exit(array);
    }

    private static void appendCollection(StringBuilder sb, Collection<?> collection, Path path, int depth) {
        if (path.enter(collection)) {
            sb.append("<cycle>");
            return;
        }
        sb.append('(').append(collection.size()).append(':');
        for (Object element : collection) {
            append(sb, element, path, depth + 1);
        }
        sb.append(')');
        path.exit(collection);
    }

    private static void appendMap(StringBuilder sb, Map<?, ?> map, Path path, int depth) {
        if (path.enter(map)) {
            sb.append("<cycle>");
            return;
        }
        // 哈希表的迭代顺序取决于容量与哈希分布，先把每个entry编码成独立串再排序，消除顺序影响
        List<String> entries = new ArrayList<>(map.size());
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            StringBuilder one = new StringBuilder(32);
            append(one, entry.getKey(), path, depth + 1);
            one.append('=');
            append(one, entry.getValue(), path, depth + 1);
            entries.add(one.toString());
        }
        Collections.sort(entries);
        sb.append('{').append(entries.size()).append(':');
        for (String entry : entries) {
            sb.append(entry);
        }
        sb.append('}');
        path.exit(map);
    }

    /** 类是否重写了 {@code toString}（{@code Object} 的实现带身份哈希，不能用来做路由键） */
    private static boolean hasMeaningfulToString(Class<?> type) {
        Boolean cached = TO_STRING.get(type);
        if (cached == null) {
            cached = detectToString(type);
            TO_STRING.put(type, cached);
        }
        return cached;
    }

    private static boolean detectToString(Class<?> type) {
        try {
            return type.getMethod("toString").getDeclaringClass() != Object.class;
        } catch (NoSuchMethodException | SecurityException e) {
            return false;
        }
    }

    /** 递归路径上的容器，用于识别自引用（否则自引用集合会无限递归） */
    private static final class Path {

        private IdentityHashMap<Object, Boolean> seen;

        /** 进入容器；已在路径上则返回true（说明有环） */
        boolean enter(Object container) {
            if (seen == null) {
                seen = new IdentityHashMap<>(8);
            }
            return seen.put(container, Boolean.TRUE) != null;
        }

        void exit(Object container) {
            if (seen != null) {
                seen.remove(container);
            }
        }
    }
}
