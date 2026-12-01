package io.github.nitouge.conduit.server.support;

import io.github.nitouge.conduit.server.support.fixture.HiddenImplFixture;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 服务端方法缓存：同一「实现类 + 方法名 + 参数类型」只反射一次，命中后直接拿到可访问的Method。
 *
 * <p>服务端过去每个请求都做一次 {@code getMethod} + {@code setAccessible}。</p>
 */
class MethodCacheTest {

    private final MethodCache cache = new MethodCache();

    @Test
    void secondLookupReturnsSameCachedMethod() throws Exception {
        Method first = cache.lookup(Overloaded.class, "echo", new Class<?>[]{String.class});
        Method second = cache.lookup(Overloaded.class, "echo", new Class<?>[]{String.class});

        assertSame(first, second, "第二次查找必须命中缓存（未缓存时会各拿一份新的Method副本）");
        assertEquals(1, cache.size());
    }

    @Test
    void overloadsAreDifferentEntries() throws Exception {
        Method stringArg = cache.lookup(Overloaded.class, "echo", new Class<?>[]{String.class});
        Method integerArg = cache.lookup(Overloaded.class, "echo", new Class<?>[]{Integer.class});

        assertNotSame(stringArg, integerArg, "重载方法不能互相顶替");
        assertEquals(2, cache.size());
    }

    @Test
    void nullParamTypesMeansNoArg() throws Exception {
        Method method = cache.lookup(Overloaded.class, "noArg", null);
        assertEquals("noArg", method.getName());
        assertEquals(0, method.getParameterCount());
    }

    @Test
    void inheritedMethodIsFound() throws Exception {
        Method method = cache.lookup(Child.class, "echo", new Class<?>[]{String.class});
        assertEquals(Parent.class, method.getDeclaringClass(), "继承来的方法也要能找到");
    }

    @Test
    void lookupResultIsAccessibleForNonPublicImpl() throws Exception {
        // 包私有实现类（在别的包里）：不 setAccessible 时包外 invoke 会抛 IllegalAccessException
        Class<?> implClass = HiddenImplFixture.implClass();
        Method method = cache.lookup(implClass, "greet", new Class<?>[]{String.class});

        Object result = method.invoke(HiddenImplFixture.newImpl(), "conduit");
        assertEquals("hi conduit", result);
    }

    @Test
    void unknownMethodThrowsAndIsNotCached() {
        assertThrows(NoSuchMethodException.class,
                () -> cache.lookup(Impl.class, "nope", new Class<?>[]{String.class}));
        assertEquals(0, cache.size(), "查找失败不该留下缓存条目（接口版本不一致时要每次如实报错）");
    }

    @Test
    void clearDropsEntries() throws Exception {
        cache.lookup(Impl.class, "hello", new Class<?>[]{String.class});
        assertTrue(cache.size() > 0);

        cache.clear();
        assertEquals(0, cache.size());
    }

    static class Parent {
        public String echo(String text) {
            return text;
        }
    }

    static final class Child extends Parent {
    }

    static final class Overloaded {
        public String echo(String text) {
            return text;
        }

        public String echo(Integer value) {
            return String.valueOf(value);
        }

        public String noArg() {
            return "no-arg";
        }
    }

    private static final class Impl {
        public String hello(String name) {
            return "hello " + name;
        }
    }
}
