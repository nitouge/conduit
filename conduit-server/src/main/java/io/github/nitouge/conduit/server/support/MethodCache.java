package io.github.nitouge.conduit.server.support;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 反射方法缓存：{@code (实现类, 方法名, 参数类型)} -> 已 {@code setAccessible} 的 {@link Method}。
 *
 * <p>服务端每个请求都要 {@code getMethod} + {@code setAccessible}：前者每次都要复制一份Method
 * 对象并做参数匹配，后者是一次安全检查。而 (实现类, 方法) 的组合数量由「导出的服务有哪些方法」
 * 决定，是个很小的固定集合——在QPS上万次的调用路径上每请求重做一次纯属浪费。</p>
 *
 * <p>缓存条目天然有界（方法数），无需淘汰；查找失败（方法不存在/参数类型对不上）不缓存，
 * 因为那通常意味着对端与提供方的接口版本不一致，需要每次都如实报错。</p>
 */
final class MethodCache {

    private final Map<MethodKey, Method> cache = new ConcurrentHashMap<>();

    /**
     * 查一个可访问的方法。
     *
     * @param implClass  实现类（可能是代理类）
     * @param methodName 方法名
     * @param paramTypes 参数类型；{@code null} 视作无参
     * @return 已 {@code setAccessible(true)} 的缓存实例
     * @throws NoSuchMethodException 方法不存在（交给调用方转成错误响应）
     */
    Method lookup(Class<?> implClass, String methodName, Class<?>[] paramTypes) throws NoSuchMethodException {
        MethodKey key = new MethodKey(implClass, methodName, paramTypes);
        Method cached = cache.get(key);
        if (cached != null) {
            return cached;
        }
        Method method = implClass.getMethod(methodName, paramTypes == null ? new Class<?>[0] : paramTypes);
        // 实现类常常是包私有/内部类：public方法不加setAccessible会抛IllegalAccessException。
        // 只在这里做一次，命中缓存后每请求省掉一次安全检查。
        method.setAccessible(true);
        Method previous = cache.putIfAbsent(key, method);
        return (previous != null) ? previous : method;
    }

    /** 已缓存的方法数（观测/测试：正常情况下只随「实现类 × 方法」增长，与请求量无关） */
    int size() {
        return cache.size();
    }

    void clear() {
        cache.clear();
    }

    /** 缓存键：参数类型按Class身份逐个比较，故用不可变的List承载（record的equals/hashCode足够） */
    private record MethodKey(Class<?> implClass, String methodName, List<Class<?>> paramTypes) {

        private MethodKey(Class<?> implClass, String methodName, Class<?>[] paramTypes) {
            this(implClass, methodName, paramTypes == null ? List.of() : Arrays.asList(paramTypes));
        }
    }
}
