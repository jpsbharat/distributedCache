package com.jpsbharat.cache.netty;

import com.jpsbharat.cache.common.ConsistentHashRing;
import com.jpsbharat.cache.common.model.CacheEngine;
import com.jpsbharat.cache.common.model.CacheMessage;
import com.jpsbharat.cache.common.model.Policy;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import io.netty.handler.codec.LengthFieldPrepender;

import java.nio.charset.StandardCharsets;
import java.util.List;

public class NettyApplication implements AutoCloseable {
    private final String selfAddress;
    private final int port;
    private final ConsistentHashRing ring = new ConsistentHashRing(64);
    private final CacheEngine<String, String> localCache;
    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;

    public NettyApplication(String host, int port, List<String> seedNodes, Policy policy,
                            int localCapacity, long defaultTtlMillis, int concurrency) {
        this.selfAddress = host + ':' + port;
        this.port = port;
        this.localCache = CacheEngine.create(policy, localCapacity, defaultTtlMillis, concurrency);
        ring.addNode(selfAddress);
        if (seedNodes != null) seedNodes.forEach(ring::addNode);
    }

    public void start() throws InterruptedException {
        bossGroup = new NioEventLoopGroup(1);
        workerGroup = new NioEventLoopGroup();
        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel channel) {
                        channel.pipeline()
                                .addLast(new LengthFieldBasedFrameDecoder(Integer.MAX_VALUE, 0, 4, 0, 4))
                                .addLast(new LengthFieldPrepender(4))
                                .addLast(new CacheServerHandler(NettyApplication.this));
                    }
                });
        serverChannel = bootstrap.bind(port).sync().channel();
    }

    CacheMessage processRequest(CacheMessage request) {
        if ("GOSSIP".equals(request.op())) {
            if (request.peers() != null) request.peers().forEach(ring::addNode);
            return new CacheMessage(request.requestId(), "GOSSIP_ACK", null, null, 0, ring.getAllNodes(), null);
        }
        String owner = ring.getOwnerNode(request.key());
        if (!selfAddress.equals(owner)) {
            return new CacheMessage(request.requestId(), "ERROR", request.key(), null, 0, null,
                    "Peer unreachable: " + owner);
        }
        return switch (request.op()) {
            case "GET" -> {
                String value = localCache.get(request.key());
                yield value == null
                        ? new CacheMessage(request.requestId(), "NOT_FOUND", request.key(), null, 0, null, null)
                        : new CacheMessage(request.requestId(), "OK", request.key(), value, 0, null, null);
            }
            case "PUT" -> {
                localCache.put(request.key(), request.value(), request.ttlMillis());
                yield new CacheMessage(request.requestId(), "OK", request.key(), null, 0, null, null);
            }
            case "REMOVE" -> {
                localCache.remove(request.key());
                yield new CacheMessage(request.requestId(), "OK", request.key(), null, 0, null, null);
            }
            default -> new CacheMessage(request.requestId(), "ERROR", request.key(), null, 0, null,
                    "Unknown op: " + request.op());
        };
    }

    public int localSize() {
        return localCache.size();
    }

    @Override
    public void close() {
        if (serverChannel != null) serverChannel.close().syncUninterruptibly();
        if (bossGroup != null) bossGroup.shutdownGracefully().syncUninterruptibly();
        if (workerGroup != null) workerGroup.shutdownGracefully().syncUninterruptibly();
    }

    private static class CacheServerHandler extends SimpleChannelInboundHandler<ByteBuf> {
        private final NettyApplication application;

        private CacheServerHandler(NettyApplication application) {
            this.application = application;
        }

        @Override
        protected void channelRead0(ChannelHandlerContext context, ByteBuf frame) {
            byte[] payload = new byte[frame.readableBytes()];
            frame.readBytes(payload);
            CacheMessage request = CacheMessage.fromJson(new String(payload, StandardCharsets.UTF_8));
            CacheMessage response = application.processRequest(request);
            context.writeAndFlush(io.netty.buffer.Unpooled.wrappedBuffer(response.toJson().getBytes(StandardCharsets.UTF_8)));
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
            context.close();
        }
    }
}
