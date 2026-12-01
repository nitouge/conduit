package io.github.nitouge.conduit.it;

import io.github.nitouge.conduit.api.ServiceMeta;
import io.github.nitouge.conduit.registry.Registry;
import io.github.nitouge.conduit.testkit.Ports;
import io.github.nitouge.conduit.testkit.TestRegistries;
import io.github.nitouge.conduit.testkit.TestReset;
import io.github.nitouge.conduit.testkit.TestRpc;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * 技术债 H6：failsafe / failback 失败时返回"空响应"（data=null），
 * 若接口方法返回<b>基本类型</b>，代理直接返回 null 会在调用方拆箱处抛 NPE。
 *
 * <p>这里用一个没有服务端可连的地址触发失败路径：调用必须**正常返回基本类型默认值**，
 * 而不是把框架的容错语义变成业务崩溃。引用类型仍应返回 null（"没有结果"要能被感知）。</p>
 */
class PrimitiveReturnTypeTest {

    private Registry deadRegistry;

    @BeforeEach
    void setUp() {
        TestReset.all();
        ServiceMeta dead = new ServiceMeta("dead", "127.0.0.1", Ports.freePort());
        deadRegistry = TestRegistries.fixed(List.of(dead));
    }

    @Test
    void failsafeReturnsPrimitiveDefaultsInsteadOfThrowingNpe() {
        try (TestRpc rpc = TestRpc.create()) {
            PrimitiveService service = rpc.proxy(PrimitiveService.class, deadRegistry, 1_000, "failsafe", "random");

            assertEquals(0, service.num(), "int 返回值应兜底为 0，而不是拆箱 NPE");
            assertFalse(service.flag(), "boolean 返回值应兜底为 false");
            assertNull(service.boxed(), "引用类型仍返回 null，保持「没有结果」可被感知");
        }
    }

    @Test
    void failbackReturnsPrimitiveDefaultsInsteadOfThrowingNpe() {
        try (TestRpc rpc = TestRpc.create()) {
            PrimitiveService service = rpc.proxy(PrimitiveService.class, deadRegistry, 1_000, "failback", "random");

            assertEquals(0L, service.big(), "long 返回值应兜底为 0L");
        }
    }

    /** 只用于代理声明，不需要实现：失败路径下根本不会调用到提供者 */
    public interface PrimitiveService {

        int num();

        boolean flag();

        long big();

        Integer boxed();
    }
}
