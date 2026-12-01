package io.github.nitouge.conduit.remoting.netty;

import io.github.nitouge.conduit.api.RpcResponse;
import io.github.nitouge.conduit.protocol.ProtocolConstants;
import io.github.nitouge.conduit.protocol.ProtocolOptions;
import io.github.nitouge.conduit.protocol.RpcMessage;
import io.github.nitouge.conduit.protocol.codec.RpcDecoder;
import io.github.nitouge.conduit.protocol.codec.RpcEncoder;
import io.github.nitouge.conduit.remoting.PendingRequests;
import io.github.nitouge.conduit.remoting.RequestHandler;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.LongAdder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 帧隔离：一帧body解码失败（未知codec / 损坏报文）只影响它自己对应的那次调用，
 * 连接与同连接上的其它在途请求继续可用。
 *
 * <p>解码器遇到未知codec直接断链，一条坏帧会连带打断同连接上
 * <b>所有</b>在途请求（多路复用的连接上代价极大）。</p>
 */
class FrameIsolationTest {

    @Test
    void clientFailsOnlyTheUndecodableCall() {
        EmbeddedChannel channel = clientChannel();

        CompletableFuture<RpcResponse> broken = new CompletableFuture<>();
        long brokenId = PendingRequests.register(broken);
        CompletableFuture<RpcResponse> healthy = new CompletableFuture<>();
        long healthyId = PendingRequests.register(healthy);

        // 1) 一帧本端读不懂的响应（codec未知）
        channel.writeInbound(rawFrame(ProtocolConstants.TYPE_RESPONSE, (byte) 99, brokenId));
        assertTrue(broken.isCompletedExceptionally(), "读不懂的响应应立刻失败对应的调用，而不是干等超时");
        assertTrue(channel.isOpen(), "坏响应不该关连接");

        // 2) 同连接上另一个在途请求仍然能正常完成
        channel.writeInbound(encoded(RpcMessage.response(healthyId, ProtocolConstants.CODEC_JDK,
                RpcResponse.success("fine"))));
        assertTrue(healthy.isDone());
        assertFalse(healthy.isCompletedExceptionally());
        assertFalse(healthy.join().hasException(), "同连接上的正常响应应照常完成");
        assertTrue(channel.isOpen());
    }

    @Test
    void serverRepliesErrorAndKeepsConnectionForUndecodableRequest() {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            RequestHandler handler = request -> CompletableFuture.completedFuture(RpcResponse.success("ok"));
            EmbeddedChannel channel = new EmbeddedChannel(
                    frameDecoder(), new RpcDecoder(), new NettyServerHandler(handler, pool));

            channel.writeInbound(rawFrame(ProtocolConstants.TYPE_REQUEST, (byte) 99, 42L));

            RpcMessage reply = channel.readOutbound();
            assertNotNull(reply, "无法解码的请求应回一帧错误响应，让调用方快速失败");
            assertEquals(ProtocolConstants.TYPE_RESPONSE, reply.getType());
            assertEquals(42L, reply.getRequestId(), "必须复用请求的requestId，客户端才关联得上");
            assertEquals(ProtocolConstants.CODEC_JDK, reply.getCodec(),
                    "回包要用本端认识的codec（请求的codec本端不认识，不能拿来编码）");
            RpcResponse response = assertInstanceOf(RpcResponse.class, reply.getPayload());
            assertTrue(response.hasException());
            assertTrue(channel.isOpen(), "一帧坏请求不该断开整条连接");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void serverIgnoresUndecodableNonRequestFrame() {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            RequestHandler handler = request -> CompletableFuture.completedFuture(RpcResponse.success("ok"));
            EmbeddedChannel channel = new EmbeddedChannel(
                    frameDecoder(), new RpcDecoder(), new NettyServerHandler(handler, pool));

            // 客户端本不该发响应帧：解码失败时也不回包（没人在等），但不能因此断链
            channel.writeInbound(rawFrame(ProtocolConstants.TYPE_RESPONSE, (byte) 99, 7L));

            assertNull(channel.readOutbound());
            assertTrue(channel.isOpen());
        } finally {
            pool.shutdownNow();
        }
    }

    private static EmbeddedChannel clientChannel() {
        return new EmbeddedChannel(frameDecoder(), new RpcDecoder(), new NettyClientHandler(new LongAdder()));
    }

    private static LengthFieldBasedFrameDecoder frameDecoder() {
        return new LengthFieldBasedFrameDecoder(ProtocolConstants.MAX_FRAME_LENGTH,
                ProtocolConstants.LENGTH_FIELD_OFFSET, ProtocolConstants.LENGTH_FIELD_LENGTH, 0, 0);
    }

    /** 手工拼一帧（用于构造本端不认识的codec：编码器自己写不出这种帧） */
    private static ByteBuf rawFrame(byte type, byte codec, long requestId) {
        ByteBuf buf = Unpooled.buffer();
        buf.writeShort(ProtocolConstants.MAGIC);
        buf.writeByte(ProtocolConstants.VERSION);
        buf.writeByte(type);
        buf.writeByte(codec);
        buf.writeByte(ProtocolConstants.COMPRESS_NONE);
        buf.writeLong(requestId);
        buf.writeInt(2);
        buf.writeBytes(new byte[]{0, 1});
        return buf;
    }

    private static ByteBuf encoded(RpcMessage message) {
        EmbeddedChannel encoder = new EmbeddedChannel(new RpcEncoder(ProtocolOptions.defaults()));
        assertTrue(encoder.writeOutbound(message));
        return encoder.readOutbound();
    }
}
