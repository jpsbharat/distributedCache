package com.jpsbharat.cache.client;

import com.jpsbharat.cache.common.ConsistentHashRing;
import com.jpsbharat.cache.common.model.CacheMessage;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

public class DistributedCacheClient implements AutoCloseable {

    private final ConsistentHashRing ring = new ConsistentHashRing(64);
    private final Map<String, SocketChannel> connectionPool = new ConcurrentHashMap<>();
    private final Object ioLock = new Object();

    public DistributedCacheClient(List<String> bootstrapNodes) {
        if (bootstrapNodes == null || bootstrapNodes.isEmpty()) {
            throw new IllegalArgumentException("At least one bootstrap node required");
        }
        bootstrapNodes.forEach(ring::addNode);
        refreshTopology();
    }

    public void put(String key, String value) throws IOException {
        put(key, value, 0);
    }

    public void put(String key, String value, long ttlMillis) throws IOException {
        CacheMessage req = new CacheMessage(
                UUID.randomUUID().toString(), "PUT", key, value, ttlMillis, null, null
        );
        CacheMessage resp = sendWithFailover(key, req);
        if ("ERROR".equals(resp.op())) {
            throw new IOException("Distributed PUT failed: " + resp.error());
        }
    }

    public String get(String key) throws IOException {
        CacheMessage req = new CacheMessage(
                UUID.randomUUID().toString(), "GET", key, null, 0, null, null
        );
        CacheMessage resp = sendWithFailover(key, req);
        if ("OK".equals(resp.op())) {
            return resp.value();
        }
        if ("NOT_FOUND".equals(resp.op())) {
            return null;
        }
        throw new IOException("Distributed GET failed: " + resp.error());
    }

    public void remove(String key) throws IOException {
        CacheMessage req = new CacheMessage(
                UUID.randomUUID().toString(), "REMOVE", key, null, 0, null, null
        );
        sendWithFailover(key, req);
    }

    public void refreshTopology() {
        for (String node : ring.getAllNodes()) {
            try {
                CacheMessage gossip = new CacheMessage(
                        UUID.randomUUID().toString(), "GOSSIP", null, null, 0, ring.getAllNodes(), null
                );
                CacheMessage ack = sendToNode(node, gossip);
                if (ack.peers() != null) {
                    ack.peers().forEach(ring::addNode);
                }
                return;
            } catch (IOException ignored) {
            }
        }
    }

    private CacheMessage sendWithFailover(String key, CacheMessage req) throws IOException {
        String primaryOwner = ring.getOwnerNode(key);
        try {
            return sendToNode(primaryOwner, req);
        } catch (IOException primaryFailure) {
            for (String fallbackNode : ring.getAllNodes()) {
                if (!fallbackNode.equals(primaryOwner)) {
                    try {
                        return sendToNode(fallbackNode, req);
                    } catch (IOException ignored) {
                    }
                }
            }
            throw primaryFailure;
        }
    }

    private CacheMessage sendToNode(String nodeAddress, CacheMessage req) throws IOException {
        synchronized (ioLock) {
            SocketChannel channel = connectionPool.get(nodeAddress);
            if (channel == null || !channel.isOpen()) {
                String[] parts = nodeAddress.split(":");
                InetSocketAddress address = new InetSocketAddress(parts[0], Integer.parseInt(parts[1]));
                channel = SocketChannel.open(address);
                channel.configureBlocking(true);
                connectionPool.put(nodeAddress, channel);
            }

            try {
                ByteBuffer out = req.toFramedBuffer();
                while (out.hasRemaining()) {
                    channel.write(out);
                }

                ByteBuffer lenBuf = ByteBuffer.allocate(4);
                readFully(channel, lenBuf);
                lenBuf.flip();

                ByteBuffer payloadBuf = ByteBuffer.allocate(lenBuf.getInt());
                readFully(channel, payloadBuf);
                payloadBuf.flip();

                return CacheMessage.fromJson(StandardCharsets.UTF_8.decode(payloadBuf).toString());
            } catch (IOException e) {
                connectionPool.remove(nodeAddress);
                try {
                    channel.close();
                } catch (IOException ignored) {
                }
                throw e;
            }
        }
    }

    private void readFully(SocketChannel ch, ByteBuffer buf) throws IOException {
        while (buf.hasRemaining()) {
            if (ch.read(buf) == -1) {
                throw new IOException("Connection closed by peer");
            }
        }
    }

    @Override
    public void close() {
        connectionPool.values().forEach(ch -> {
            try {
                ch.close();
            } catch (IOException ignored) {
            }
        });
        connectionPool.clear();
    }
}
