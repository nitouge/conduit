# Conduit 序列化子系统（conduit-serialization）

序列化负责把内存里的对象（`RpcRequest` / `RpcResponse`）变成可以在网络上传输的字节数组，以及在对端把字节数组还原成对象。它处在协议体（body）这一层：协议头（header）由 `conduit-protocol` 用 `ByteBuf` 手写读写，**header 永不经过序列化器**；序列化器只处理变长的 body。

这一章的灵魂只有两个字：**可替换**。Conduit 把序列化抽象成一个接口 `Serializer`，用 `@SPI` 注册四种实现（JDK / JSON / Kryo / Protostuff）。上层（`conduit-remoting`、`conduit-server`、`conduit-client`）只面向 `Serializer` 接口编程，**绝不 `new` 具体实现**；要换序列化方式，只改 SPI 配置 + 加一个依赖，业务代码零改动。

---

## 1. Serializer 接口（@SPI）

接口放在 `conduit-serialization` 模块，依赖 `conduit-api`、`conduit-common`。它只有两个方法：把对象编码成字节、把字节解码回对象。

```java
package io.github.nitouge.conduit.serialization;

import io.github.nitouge.conduit.common.spi.SPI;

/**
 * 序列化器：负责 RpcRequest / RpcResponse 的 body 编解码。
 *
 * 默认扩展为 "jdk"：M1 阶段用 JDK 序列化最快跑通端到端。
 * 生产推荐改为 "kryo"（速度快、体积小），见本文第 4、5 节。
 *
 * 实现要求：必须线程安全（框架会被多线程并发调用）。
 * 若底层库本身非线程安全（如 Kryo），实现内部用 ThreadLocal 或对象池保证安全。
 */
@SPI("jdk")
public interface Serializer {

    /**
     * 把对象序列化为字节数组。
     * @param obj 通常是 RpcRequest 或 RpcResponse
     */
    byte[] serialize(Object obj);

    /**
     * 把字节数组反序列化为指定类型的对象。
     * @param bytes 字节数组（来自协议体）
     * @param clazz 目标类型（接收端根据 type 字段决定传 RpcRequest.class 还是 RpcResponse.class）
     */
    <T> T deserialize(byte[] bytes, Class<T> clazz);
}
```

设计要点：

- 方法签名刻意保持最小。不引入 `serialize(OutputStream)` / `ObjectOutput` 之类的流式抽象，Conduit 直接进出 `byte[]`，简单可读。
- `deserialize` 带上 `clazz`，是因为 JSON / Protostuff 这类实现需要目标类型才能还原。JDK 与 Kryo 虽然能从字节流自描述地恢复类型，但统一签名让四种实现可互换。
- 接口本身不关心“这是请求还是响应”。接收端如何决定 `clazz`，见下一节（由协议头的 `type` 字段决定）。

`@SPI` / `ExtensionLoader` 的实现细节见 [SPI.md](SPI.md)。这里只需知道：

```java
// 取默认序列化器（jdk）
Serializer s = ExtensionLoader.getExtensionLoader(Serializer.class).getDefaultExtension();
// 按名字取指定序列化器
Serializer kryo = ExtensionLoader.getExtensionLoader(Serializer.class).getExtension("kryo");
```

`getExtension` 缓存单例、线程安全、按需实例化——所以全局每种序列化器只有一个实例，实现自己负责并发安全。

---

## 2. codec 类型 id 写进协议头

一次 RPC 调用，**编码端用哪种序列化器**，**解码端必须用同一种**。Conduit 的做法：把序列化类型的数字 id 写进协议头的 `codec` 字段（1 字节），解码端读出这个 id，再据此从 SPI 取对应的 `Serializer`。

协议头共 18 字节，`codec` 是其中第 4 个字段（偏移见 [TRANSPORT.md](TRANSPORT.md) §2.1）：

```
magic(2) version(1) type(1) codec(1) compress(1) requestId(8) length(4)
                            ^^^^^^^^
                            就是它：1 字节序列化类型 id
```

### codec 取值表（与 TRANSPORT.md 一致）

| codec id | 名称（SPI name） | 实现类 | 说明 |
|---------|------------------|--------|------|
| 1 | `jdk` | `JdkSerializer` | M1 默认，最简跑通 |
| 2 | `json` | `JsonSerializer` | 基于 Jackson，可读、跨语言 |
| 3 | `kryo` | `KryoSerializer` | **生产推荐默认**，快、体积小 |
| 4 | `protostuff` | `ProtostuffSerializer` | 基于 protobuf 编码，免写 .proto |

> id 与 SPI name 一一对应。`codec` 字段用 1 字节足够（最多 256 种），目前只用到 1~4。

### 编码端（发送方）

```java
// 1. 按协议头的 codec 取序列化器（codec 来自握手协商结果，不需要按名字猜 id）
Serializer serializer = SerializerFactory.getByCodec(msg.getCodec()); // 如 3 → KryoSerializer
byte[] body = serializer.serialize(msg.getPayload());                 // payload = RpcRequest / RpcResponse

// 2. 压缩是可选的：只有 body 达到阈值才真的压，头里如实回填最终算法
byte compress = options.shouldCompress(msg.getCompress(), body.length)
        ? msg.getCompress() : ProtocolConstants.COMPRESS_NONE;
if (compress != ProtocolConstants.COMPRESS_NONE) {
    body = Compressor.compress(compress, body);
}

// 3. 写 18 字节定长头 + body —— 没有 header 对象，length 由编码器按最终 body 算
out.writeShort(ProtocolConstants.MAGIC);
out.writeByte(msg.getVersion());
out.writeByte(msg.getType());
out.writeByte(msg.getCodec());
out.writeByte(compress);
out.writeLong(msg.getRequestId());
out.writeInt(body.length);   // 压缩后的最终长度
out.writeBytes(body);
```

### 解码端（接收方）

```java
// 1. 先读头：codec / compress 决定用哪个序列化器与是否解压
Serializer serializer = SerializerFactory.getByCodec(codec);  // 未知 codec → 跳过这一帧（不断链）
if (!Compressor.isSupported(compress)) { /* 未知压缩 → 跳过这一帧 */ }

// 2. 读 body 并按需解压（解压失败=这一帧的 body 坏了，同样只丢这一帧）
byte[] body = new byte[length];
in.readBytes(body);
if (compress != ProtocolConstants.COMPRESS_NONE) {
    body = Compressor.decompress(compress, body);
}

// 3. 用 type 决定还原成请求还是响应
Class<?> clazz = (type == ProtocolConstants.TYPE_REQUEST) ? RpcRequest.class : RpcResponse.class;
Object payload = serializer.deserialize(body, clazz);
```

`type` 字段告诉解码端 `clazz` 该传什么；`codec` 字段告诉它用哪个 `Serializer`——两者配合，body 就能被准确还原，
**解码端从不需要"猜"**。注意**控制帧不经过序列化器**：心跳 `length=0`，握手帧与取消帧 body 固定 1 字节
（状态/原因），与 `codec` 无关。

辅助的 id↔name 映射用一个小枚举维护即可：

```java
public enum SerializerType {
    JDK((byte) 1, "jdk"),
    JSON((byte) 2, "json"),
    KRYO((byte) 3, "kryo"),
    PROTOSTUFF((byte) 4, "protostuff");

    private final byte id;
    private final String name;
    // 构造、idOf(String)、nameOf(byte) 略
}
```

---

## 3. 四种实现

四种实现都放在 `conduit-serialization`，通过 `META-INF/rpc/io.github.nitouge.conduit.serialization.Serializer` 注册（见第 5 节）。

### 3.1 JdkSerializer（M1 默认，最简）

用 JDK 自带的 `ObjectOutputStream` / `ObjectInputStream`。

- **依赖**：无（JDK 内置）。
- **要求**：被序列化的对象必须 `implements Serializable`（`RpcRequest` / `RpcResponse` / `ServiceMeta` 都实现）。
- **线程安全**：每次调用都 new 一对流，无共享状态，天然线程安全。

```java
public class JdkSerializer implements Serializer {

    @Override
    public byte[] serialize(Object obj) {
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(obj);
            oos.flush();
            return bos.toByteArray();
        } catch (IOException e) {
            throw new SerializationException("JDK serialize failed", e);
        }
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> T deserialize(byte[] bytes, Class<T> clazz) {
        try (ByteArrayInputStream bis = new ByteArrayInputStream(bytes);
             ObjectInputStream ois = new ObjectInputStream(bis)) {
            return (T) ois.readObject();
        } catch (IOException | ClassNotFoundException e) {
            throw new SerializationException("JDK deserialize failed", e);
        }
    }
}
```

- **优点**：零依赖、零配置，写几行就能跑通——所以 M1 选它。
- **缺点**：体积大（带类元信息）、慢、只能 Java 调 Java、对类的版本（`serialVersionUID`）敏感。**不要用于生产。**

### 3.2 JsonSerializer（Jackson）

把对象转成 JSON 文本的字节。

- **依赖**：`com.fasterxml.jackson.core:jackson-databind`。
- **线程安全**：`ObjectMapper` 本身线程安全（配置完成后只读），可作为全局单例字段直接复用。

> **⚠️ 安全：不要用 default typing。** 直觉做法是开 `activateDefaultTyping(LaissezFaire, NON_FINAL)` 来给
> `Object[] args` 保留类型。但 default typing 会按 JSON 里的 `@class` 反射实例化任意类型，而我们把
> **网络不可信字节**直接 `readValue`，这正是经典的多态反序列化 gadget **RCE** 漏洞。Conduit 因此
> **不开 default typing**，改为：反序列化得到的 `args` 元素按声明的 `paramTypes` 用 `convertValue` 精确转型
> ——既只实例化「方法声明的参数类型」（消除任意类型实例化），又顺带修正「JSON number 还原成 Integer 而非 Long」的类型失真。

```java
public class JsonSerializer implements Serializer {

    // 不开启 default typing（避免多态 gadget RCE）；不认识的字段不报错以提升健壮性
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    @Override
    public byte[] serialize(Object obj) {
        try {
            return MAPPER.writeValueAsBytes(obj);
        } catch (IOException e) {
            throw new SerializationException("JSON serialize failed", e);
        }
    }

    @Override
    public <T> T deserialize(byte[] bytes, Class<T> clazz) {
        try {
            T value = MAPPER.readValue(bytes, clazz);
            if (value instanceof RpcRequest) {
                coerceArgs((RpcRequest) value); // 按 paramTypes 精确转型 args
            }
            return value;
        } catch (IOException e) {
            throw new SerializationException("JSON deserialize failed", e);
        }
    }
    // coerceArgs：for each i, args[i] = MAPPER.convertValue(args[i], paramTypes[i]);
}
```

- **优点**：人类可读（抓包/调试友好）、天然跨语言、不需要预定义 schema；按 `paramTypes` 转型后请求参数类型保真且安全。
- **缺点**：体积比二进制大、速度中等；`RpcResponse.data` 不带返回类型信息，**非 String 的返回值在 JSON 下可能类型失真**；`Throwable` 难以经 Jackson 可靠往返。需要这些场景请用 jdk / kryo（这些限制留待后续硬化）。

### 3.3 KryoSerializer（生产推荐默认）

Kryo 是高性能 Java 二进制序列化库，速度快、产物小。

- **依赖**：`com.esotericsoftware:kryo`。
- **线程安全**：**Kryo 实例不是线程安全的**。绝不能多线程共享一个 `Kryo`。两种正确做法：
  1. **ThreadLocal**：每线程一个 `Kryo` 实例（下面示例）。
  2. **对象池**：用 Kryo 官方的 `Pool<Kryo>` 借还。高并发、线程数多时更省内存。

```java
public class KryoSerializer implements Serializer {

    // 方式一：每线程独立 Kryo，规避非线程安全问题
    private static final ThreadLocal<Kryo> KRYO_LOCAL = ThreadLocal.withInitial(() -> {
        Kryo kryo = new Kryo();
        kryo.setRegistrationRequired(false); // 简单起见不强制预注册类
        kryo.setReferences(true);            // 支持循环引用
        return kryo;
    });

    @Override
    public byte[] serialize(Object obj) {
        Kryo kryo = KRYO_LOCAL.get();
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream();
             Output output = new Output(bos)) {
            kryo.writeObject(output, obj);
            output.flush();
            return bos.toByteArray();
        }
    }

    @Override
    public <T> T deserialize(byte[] bytes, Class<T> clazz) {
        Kryo kryo = KRYO_LOCAL.get();
        try (Input input = new Input(bytes)) {
            return kryo.readObject(input, clazz);
        }
    }
}
```

> 对象池写法（替代 ThreadLocal）：`Pool<Kryo> pool = new Pool<>(true, false, 16){ protected Kryo create(){...} };`，每次 `Kryo k = pool.obtain();` 用完 `pool.free(k);`（放在 `try/finally`）。

- **优点**：速度快、体积小、无需写 schema——综合最优，**所以生产默认选 Kryo**。
- **缺点**：仅 Java 生态（跨语言差）；非线程安全需自己兜底（如上）；类结构变化时兼容性需注意（可启用兼容序列化器）。

### 3.4 ProtostuffSerializer

Protostuff 用 protobuf 的二进制编码，但**免去手写 .proto**——它运行时根据 POJO 反射生成 schema。

- **依赖**：`io.protostuff:protostuff-core`、`io.protostuff:protostuff-runtime`。
- **线程安全**：`Schema` 可缓存复用（线程安全）；`LinkedBuffer` 不可共享，每次序列化 new 一个（或 ThreadLocal 复用后 `clear()`）。

```java
public class ProtostuffSerializer implements Serializer {

    // Schema 按类缓存，线程安全
    private static final Map<Class<?>, Schema<?>> SCHEMA_CACHE = new ConcurrentHashMap<>();
    // LinkedBuffer 不能共享，用 ThreadLocal 复用并在用后 clear()
    private static final ThreadLocal<LinkedBuffer> BUFFER_LOCAL =
            ThreadLocal.withInitial(() -> LinkedBuffer.allocate(512));

    @SuppressWarnings("unchecked")
    private <T> Schema<T> schemaOf(Class<T> clazz) {
        return (Schema<T>) SCHEMA_CACHE.computeIfAbsent(clazz, RuntimeSchema::getSchema);
    }

    @SuppressWarnings("unchecked")
    @Override
    public byte[] serialize(Object obj) {
        Class<Object> clazz = (Class<Object>) obj.getClass();
        Schema<Object> schema = schemaOf(clazz);
        LinkedBuffer buffer = BUFFER_LOCAL.get();
        try {
            return ProtostuffIOUtil.toByteArray(obj, schema, buffer);
        } finally {
            buffer.clear();
        }
    }

    @Override
    public <T> T deserialize(byte[] bytes, Class<T> clazz) {
        Schema<T> schema = schemaOf(clazz);
        T message = schema.newMessage();
        ProtostuffIOUtil.mergeFrom(bytes, message, schema);
        return message;
    }
}
```

- **优点**：体积小（接近 protobuf）、速度快、又不用维护 .proto 文件；产物格式与 protobuf 兼容，跨语言比 Kryo 友好。
- **缺点**：对复杂泛型/集合的边界情况偶有坑；`LinkedBuffer` 需正确管理（用后 `clear`）。

---

## 4. 对比表与默认选型

| 维度 | JDK | JSON(Jackson) | Kryo | Protostuff |
|------|-----|---------------|------|------------|
| 速度 | 慢 | 中 | **快** | 快 |
| 体积 | 大 | 大 | **小** | 小 |
| 跨语言 | 否（仅 Java） | **是** | 否（仅 Java） | 较好（protobuf 编码） |
| 是否需 schema | 否 | 否 | 否 | 否（运行时反射生成） |
| 易用性 | **最简（零依赖）** | 高（可读、好调试） | 中（非线程安全需兜底） | 中（buffer 需管理） |
| 线程安全 | 天然安全 | 安全（Mapper 单例） | **非安全**（ThreadLocal/池） | Schema 安全 / Buffer 隔离 |
| 适用场景 | M1 跑通、Demo | 调试、跨语言、网关 | **生产首选** | 生产、需跨语言时 |

选型结论：

- **M1 用 JDK**：零依赖、几行代码就能端到端跑通，是“先跑起来”阶段的最佳选择。
- **生产推荐 Kryo**：综合速度与体积最优，Java 内部 RPC 的默认之选。Conduit 文档把 Kryo 定为**生产推荐默认**。
- **需要跨语言**（与非 Java 服务互通、或网关侧要可读）：用 JSON；要兼顾性能与跨语言用 Protostuff。

---

## 5. 如何替换（业务零改动）

这是整个子系统存在的意义。换序列化方式**只做两件事**，业务代码、上层模块代码一行都不用动——因为它们只依赖 `Serializer` 接口，由 `ExtensionLoader` 按名字加载。

### SPI 配置文件

路径：`conduit-serialization/src/main/resources/META-INF/rpc/io.github.nitouge.conduit.serialization.Serializer`

```properties
# name=实现类全限定名（每行一个）
jdk=io.github.nitouge.conduit.serialization.support.JdkSerializer
json=io.github.nitouge.conduit.serialization.support.JsonSerializer
kryo=io.github.nitouge.conduit.serialization.support.KryoSerializer
protostuff=io.github.nitouge.conduit.serialization.support.ProtostuffSerializer
```

> 对照另一个 SPI 配置示例（`Registry`，路径 `META-INF/rpc/io.github.nitouge.conduit.registry.Registry`）：`nacos=...NacosRegistry` 等，机制完全一致。详见 [SPI.md](SPI.md) / [REGISTRY.md](REGISTRY.md)。

### 切换：一行配置

序列化器的实际取用名来自配置（如 `conduit.protocol.serialization`，见 [SPRING.md](../docs/SPRING.md)）。从默认 JDK 切到生产 Kryo，只改这一行：

```yaml
conduit:
  protocol:
    serialization: kryo   # jdk -> kryo，业务代码零改动
```

（若临时直接在代码里取，也只是把 `getDefaultExtension()` 换成 `getExtension("kryo")`——同样不碰业务逻辑。）

### 若是自定义全新序列化器

1. 实现 `Serializer` 接口。
2. 在上面那个 SPI 文件里加一行 `myname=io.github.nitouge.conduit.serialization.support.XXXSerializer`，并在 `SerializerType` 里登记一个新的 codec id。
3. 把配置改成 `serialization: myname`。

完成。框架其余部分（编解码、传输、动态代理、服务端反射调用）对它一无所知，也无需知道——**面向接口 + SPI 加载**，这就是 Conduit 让序列化“可替换”的全部秘密。
