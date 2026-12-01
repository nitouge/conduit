package io.github.nitouge.conduit.server.support.fixture;

/**
 * 测试夹具：一个<b>包私有</b>的实现类，放在别的包里。
 *
 * <p>用来验证 {@code MethodCache} 确实对缓存的Method调过 {@code setAccessible(true)}：
 * 包外的反射调用若没做这一步，{@code invoke} 会抛 {@link IllegalAccessException}。</p>
 */
public final class HiddenImplFixture {

    private HiddenImplFixture() {
    }

    /** 包私有实现类的Class（外部拿不到其类型名，只能拿到这个引用） */
    public static Class<?> implClass() {
        return HiddenGreeter.class;
    }

    public static Object newImpl() {
        return new HiddenGreeter();
    }

    /** 包私有实现类：注意它本身没有public修饰符 */
    static final class HiddenGreeter {

        public String greet(String name) {
            return "hi " + name;
        }
    }
}
