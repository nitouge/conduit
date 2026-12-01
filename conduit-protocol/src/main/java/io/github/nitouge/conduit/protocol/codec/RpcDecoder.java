package io.github.nitouge.conduit.protocol.codec;

import io.github.nitouge.conduit.api.RpcRequest;
import io.github.nitouge.conduit.api.RpcResponse;
import io.github.nitouge.conduit.common.exception.RpcException;
import io.github.nitouge.conduit.protocol.ProtocolConstants;
import io.github.nitouge.conduit.protocol.RpcMessage;
import io.github.nitouge.conduit.serialization.Serializer;
import io.github.nitouge.conduit.serialization.SerializerFactory;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * 入站解码器：字节 -> {@link RpcMessage}。
 *
 * <p>进入本解码器的ByteBuf已由上游 {@link LengthFieldBasedFrameDecoder} 切成一个完整帧，
 * 可放心顺序读取。先读头，再按codec选 {@link Serializer}、按type决定还原成请求还是响应。</p>
 *
 * <p>稳健性约定（底层通信的"防御边界"）：</p>
 * <ul>
 *   <li><b>结构坏了必须断</b>：魔数/版本/类型/长度任一非法、控制帧body长度不对 -> 关闭连接并抛协议异常
 *       （帧布局或对端契约已经不可信，无法保证后续帧还在原位，不猜测、不静默丢弃）；</li>
 *   <li>握手帧的version允许超出本端点支持区间（否则服务端无法"礼貌拒绝"未来版本，只能静默断链）；</li>
 *   <li><b>只是本端读不懂body就只丢这一帧</b>：未知codec / 未知压缩算法 / 反序列化失败 / 解压失败时，
 *       帧边界由头里的length给出，整帧跳过即可——连接保留，同连接上其它在途请求继续跑。
 *       失败原因挂在 {@link RpcMessage#getDecodeError()} 上交给上层：客户端失败对应的那次调用，
 *       服务端回一帧错误响应让调用方快速失败。（历史上的做法是直接断链，一次坏帧会连带打断
 *       同一连接上所有在途请求。）</li>
 * </ul>
 */
public class RpcDecoder extends ByteToMessageDecoder {

    private static final Logger log = LoggerFactory.getLogger(RpcDecoder.class);

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        // 防御性检查：至少要有完整的头
        if (in.readableBytes() < ProtocolConstants.HEADER_LENGTH) {
            return;
        }
        in.markReaderIndex();

        // 1.读头
        short magic = in.readShort();
        if (magic != ProtocolConstants.MAGIC) { // 非法帧，关闭连接
            in.resetReaderIndex();
            log.warn("[RpcDecoder] 非法的magic=0x{} 来自 {}, 关连接",
                    Integer.toHexString(magic & 0xffff),
                    ctx.channel().remoteAddress()
            );
            ctx.close();
            throw new RpcException("非法的协议魔数: " + Integer.toHexString(magic & 0xffff));
        }
        byte version = in.readByte();
        byte type = in.readByte();
        byte codec = in.readByte();
        byte compress = in.readByte();
        long requestId = in.readLong();
        int length = in.readInt();

        // 1.1长度字段防御：上界防超大帧，下界防负数（负数会直接让new byte[]抛NegativeArraySize）
        if (length < 0 || length > ProtocolConstants.MAX_FRAME_LENGTH) {
            in.resetReaderIndex();
            log.warn("[RpcDecoder] 非法length={} (允许区间[0, {}]) 来自 {}, 关连接",
                    length,
                    ProtocolConstants.MAX_FRAME_LENGTH,
                    ctx.channel().remoteAddress()
            );
            ctx.close();
            throw new RpcException("非法的帧长度: " + length);
        }
        // 上游已切帧，此处只是防御：不足一个完整body时等待更多数据
        if (in.readableBytes() < length) {
            in.resetReaderIndex();
            return;
        }

        RpcMessage msg = new RpcMessage();
        msg.setVersion(version);
        msg.setType(type);
        msg.setCodec(codec);
        msg.setCompress(compress);
        msg.setRequestId(requestId);

        // 2.心跳：body必须为空（兼容异常对端：有body则跳过，不能留在缓冲区污染后续帧）
        if (msg.isHeartbeat()) {
            if (length != 0) {
                log.warn("[RpcDecoder] 心跳帧带有{}字节body，已忽略（requestId={}）", length, requestId);
                in.skipBytes(length);
            }
            log.debug("[RpcDecoder] type=HEARTBEAT, requestId={}", requestId);
            out.add(msg);
            return;
        }

        // 3.握手：body固定1字节status；控制帧不走序列化器
        if (msg.isHandshake()) {
            if (length != 1) {
                in.resetReaderIndex();
                log.warn("[RpcDecoder] 握手帧长度非法length={}, 关连接", length);
                ctx.close();
                throw new RpcException("握手帧长度非法: " + length);
            }
            msg.setStatus(in.readByte());
            log.debug("[RpcDecoder] type={}, version={}, codec={}, compress={}, status={}",
                    ProtocolConstants.typeName(type),
                    version,
                    codec,
                    compress,
                    ProtocolConstants.handshakeStatusText(msg.getStatus())
            );
            out.add(msg);
            return;
        }

        // 4.取消帧：body固定1字节原因，控制帧不走序列化器
        if (msg.isCancel()) {
            if (!ProtocolConstants.isSupportedVersion(version)) {
                in.resetReaderIndex();
                log.warn("[RpcDecoder] 取消帧协议版本不支持version={}，关连接", version);
                ctx.close();
                throw new RpcException("不支持的协议版本: " + version);
            }
            if (length != 1) {
                in.resetReaderIndex();
                log.warn("[RpcDecoder] 取消帧长度非法length={}, 关连接", length);
                ctx.close();
                throw new RpcException("取消帧长度非法: " + length);
            }
            msg.setStatus(in.readByte());
            log.debug("[RpcDecoder] type=CANCEL, requestId={}, reason={}",
                    requestId,
                    ProtocolConstants.cancelReasonText(msg.getStatus())
            );
            out.add(msg);
            return;
        }

        // 5.业务帧：类型/版本必须合法
        if (type != ProtocolConstants.TYPE_REQUEST && type != ProtocolConstants.TYPE_RESPONSE) {
            in.resetReaderIndex();
            log.warn("[RpcDecoder] 非法type={}, 关连接", type);
            ctx.close();
            throw new RpcException("非法消息类型: " + type);
        }
        if (!ProtocolConstants.isSupportedVersion(version)) {
            in.resetReaderIndex();
            log.warn("[RpcDecoder] 不支持的协议版本version={}（支持区间[{}, {}]），关连接",
                    version,
                    ProtocolConstants.MIN_SUPPORTED_VERSION,
                    ProtocolConstants.MAX_SUPPORTED_VERSION)
            ;
            ctx.close();
            throw new RpcException("不支持的协议版本: " + version);
        }

        // 4.1序列化器/压缩算法必须是已知的：本端不认识就无法解释body，但帧长度是可信的，
        // 所以只跳过这一帧（连接保留），由上层的角色决定怎么失败。
        Serializer serializer;
        try {
            serializer = SerializerFactory.getByCodec(codec);
        } catch (RuntimeException e) {
            in.skipBytes(length);
            out.add(undecodable(msg, "未知的序列化codec=" + codec, e));
            return;
        }
        if (!Compressor.isSupported(compress)) {
            in.skipBytes(length);
            out.add(undecodable(msg, "未知的压缩类型=" + compress, null));
            return;
        }

        // 4.2读body + 解压（解压失败=这一帧的body损坏，同样只丢这一帧）
        byte[] body = new byte[length];
        in.readBytes(body);
        if (compress != ProtocolConstants.COMPRESS_NONE) {
            try {
                body = Compressor.decompress(compress, body);
            } catch (RuntimeException e) {
                out.add(undecodable(msg, "解压失败(compress=" + compress + ")", e));
                return;
            }
        }

        // 4.3反序列化：body坏了是这一帧自己的问题，不影响连接复用
        Class<?> clazz = (type == ProtocolConstants.TYPE_REQUEST) ? RpcRequest.class : RpcResponse.class;
        try {
            msg.setPayload(serializer.deserialize(body, clazz));
        } catch (Throwable t) {
            out.add(undecodable(msg, "反序列化失败(" + clazz.getSimpleName() + ")", t));
            return;
        }

        log.debug("[RpcDecoder] type={}, version={}, requestId={}, codec={}, compress={}," +
                        " serializer={}, wireBytes={}, payloadType={}, channel={}",
                ProtocolConstants.typeName(type),
                version,
                requestId,
                codec,
                compress,
                serializer.getClass().getSimpleName(),
                length,
                clazz.getSimpleName(),
                ctx.channel().remoteAddress()
        );

        out.add(msg);
    }

    /**
     * 标记一帧「本端读不懂它的body」：body此时已经跳过或读完，帧边界完好，连接可以继续用。
     *
     * <p>只打日志、不带任何副作用——真正的收尾由上层按自己的角色完成
     * （客户端失败对应的调用，服务端回错误响应），解码器不需要知道自己是哪一端。</p>
     *
     * @return 同一个msg，便于在调用处以 {@code out.add(undecodable(...))} 收尾
     */
    private static RpcMessage undecodable(RpcMessage msg, String reason, Throwable cause) {
        Throwable error = (cause != null) ? cause : new RpcException(reason);
        msg.setDecodeError(error);
        log.warn("[RpcDecoder] 跳过无法解码的帧（{}）：requestId={}, type={}, codec={}, compress={}，"
                        + "连接保留，同连接上的其它在途请求不受影响: {}",
                reason,
                msg.getRequestId(),
                ProtocolConstants.typeName(msg.getType()),
                msg.getCodec(),
                msg.getCompress(),
                error.toString()
        );
        return msg;
    }
}
