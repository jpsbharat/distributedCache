package com.jpsbharat.cache.nio;

import com.jpsbharat.cache.common.ConsistentHashRing;
import com.jpsbharat.cache.common.model.CacheEngine;
import com.jpsbharat.cache.common.model.CacheMessage;
import com.jpsbharat.cache.common.model.Policy;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;

public class Application implements AutoCloseable {
    private final String selfAddress;
    private final int port;
    private final CacheEngine<String, String> localCache;
    private final ConsistentHashRing ring = new ConsistentHashRing(64);
    private final ExecutorService workerPool = Executors.newCachedThreadPool();
    private final ScheduledExecutorService gossipScheduler = Executors.newSingleThreadScheduledExecutor();

    private Selector selector;
    private ServerSocketChannel serverChannel;
    private Thread reactorThread;
    private volatile boolean running = false;

    public Application(
            String host,
            int port,
            List<String> seedNodes,
            Policy policy,
            int localCapacity,
            long defaultTtlMillis,
            int concurrency
    ) {
        this.selfAddress = host + ":" + port;
        this.port = port;
        this.localCache = CacheEngine.create(policy, localCapacity, defaultTtlMillis, concurrency);

        ring.addNode(selfAddress);
        if (seedNodes != null) {
            seedNodes.forEach(ring::addNode);
        }
    }

    public void start() throws IOException {
        selector = Selector.open();
        serverChannel = ServerSocketChannel.open();
        serverChannel.configureBlocking(false);
        serverChannel.bind(new InetSocketAddress(port));
        serverChannel.register(selector, SelectionKey.OP_ACCEPT);
        running = true;

        reactorThread = new Thread(this::eventLoop, "nio-reactor-" + port);
        reactorThread.start();

        gossipScheduler.scheduleAtFixedRate(this::gossipWithRandomPeer, 1, 2, TimeUnit.SECONDS);
        System.out.printf("[%s] Started P2P node with engine=%s%n", selfAddress, localCache.policyName());
    }

    private void eventLoop() {
        while (running) {
            try {
                selector.select(50);
                Iterator<SelectionKey> keys = selector.selectedKeys().iterator();
                while (keys.hasNext()) {
                    SelectionKey key = keys.next();
                    keys.remove();
                    if (!key.isValid()) {
                        continue;
                    }

                    if (key.isAcceptable()) {
                        handleAccept();
                    } else if (key.isReadable()) {
                        handleRead(key);
                    } else if (key.isWritable()) {
                        handleWrite(key);
                    }
                }
            } catch (ClosedSelectorException e) {
                // Normal when close() is called while select() is blocked.
                break;
            } catch (IOException e) {
                if (running) {
                    e.printStackTrace();
                }
            }
        }
    }

    private void handleAccept() throws IOException {
        SocketChannel client = serverChannel.accept();
        if (client != null) {
            client.configureBlocking(false);
            client.register(selector, SelectionKey.OP_READ, new ConnectionContext());
        }
    }

    private void handleRead(SelectionKey key) {
        SocketChannel channel = (SocketChannel) key.channel();
        ConnectionContext ctx = (ConnectionContext) key.attachment();

        try {
            if (ctx.getPayloadBuf() == null) {
                int read = channel.read(ctx.getLengthBuf());
                if (read == -1) {
                    channel.close();
                    return;
                }
                if (ctx.getLengthBuf().hasRemaining()) {
                    return;
                }
                ctx.getLengthBuf().flip();
                int len = ctx.getLengthBuf().getInt();
                ctx.setPayloadBuf(ByteBuffer.allocate(len));
            }

            int read = channel.read(ctx.getPayloadBuf());
            if (read == -1) {
                channel.close();
                return;
            }
            if (ctx.getPayloadBuf().hasRemaining()) {
                return;
            }

            ctx.getPayloadBuf().flip();
            String json = StandardCharsets.UTF_8.decode(ctx.getPayloadBuf()).toString();
            ctx.getLengthBuf().clear();
            ctx.setPayloadBuf(null);

            workerPool.submit(() -> {
                CacheMessage req = CacheMessage.fromJson(json);
                CacheMessage resp = processRequest(req);
                if (running && key.isValid() && selector != null && selector.isOpen()) {
                    ctx.getWriteQueue().offer(resp.toFramedBuffer());
                    try {
                        key.interestOps(key.interestOps() | SelectionKey.OP_WRITE);
                        selector.wakeup();
                    } catch (ClosedSelectorException | CancelledKeyException ignored) {
                        ctx.getWriteQueue().clear();
                    }
                }
            });
        } catch (IOException e) {
            try {
                channel.close();
            } catch (IOException ignored) {
            }
        }
    }

    private void handleWrite(SelectionKey key) {
        SocketChannel channel = (SocketChannel) key.channel();
        ConnectionContext ctx = (ConnectionContext) key.attachment();
        try {
            ByteBuffer buf;
            while ((buf = ctx.getWriteQueue().peek()) != null) {
                channel.write(buf);
                if (buf.hasRemaining()) {
                    return;
                }
                ctx.getWriteQueue().poll();
            }
            key.interestOps(key.interestOps() & ~SelectionKey.OP_WRITE);
        } catch (IOException e) {
            try {
                channel.close();
            } catch (IOException ignored) {
            }
        }
    }

    private CacheMessage processRequest(CacheMessage req) {
        if ("GOSSIP".equals(req.op())) {
            req.peers().forEach(ring::addNode);
            return new CacheMessage(
                    req.requestId(), "GOSSIP_ACK", null, null, 0, ring.getAllNodes(), null
            );
        }

        String owner = ring.getOwnerNode(req.key());

        if (!selfAddress.equals(owner)) {
            try {
                return forwardToPeer(owner, req);
            } catch (Exception e) {
                return new CacheMessage(
                        req.requestId(), "ERROR", req.key(), null, 0, null, "Peer unreachable: " + owner
                );
            }
        }

        return switch (req.op()) {
            case "GET" -> {
                String val = localCache.get(req.key());
                yield val != null
                        ? new CacheMessage(req.requestId(), "OK", req.key(), val, 0, null, null)
                        : new CacheMessage(req.requestId(), "NOT_FOUND", req.key(), null, 0, null, null);
            }
            case "PUT" -> {
                localCache.put(req.key(), req.value(), req.ttlMillis());
                yield new CacheMessage(req.requestId(), "OK", req.key(), null, 0, null, null);
            }
            case "REMOVE" -> {
                localCache.remove(req.key());
                yield new CacheMessage(req.requestId(), "OK", req.key(), null, 0, null, null);
            }
            default -> new CacheMessage(
                    req.requestId(), "ERROR", req.key(), null, 0, null, "Unknown op: " + req.op()
            );
        };
    }

    private CacheMessage forwardToPeer(String peerAddr, CacheMessage req) throws IOException {
        String[] parts = peerAddr.split(":");
        InetSocketAddress target = new InetSocketAddress(parts[0], Integer.parseInt(parts[1]));

        try (SocketChannel peerChannel = SocketChannel.open(target)) {
            peerChannel.configureBlocking(true);
            ByteBuffer out = req.toFramedBuffer();
            while (out.hasRemaining()) {
                peerChannel.write(out);
            }

            ByteBuffer lenBuf = ByteBuffer.allocate(4);
            while (lenBuf.hasRemaining()) {
                if (peerChannel.read(lenBuf) == -1) {
                    throw new IOException("Peer closed connection");
                }
            }
            lenBuf.flip();

            ByteBuffer bodyBuf = ByteBuffer.allocate(lenBuf.getInt());
            while (bodyBuf.hasRemaining()) {
                if (peerChannel.read(bodyBuf) == -1) {
                    throw new IOException("Peer closed connection");
                }
            }
            bodyBuf.flip();
            return CacheMessage.fromJson(StandardCharsets.UTF_8.decode(bodyBuf).toString());
        }
    }

    private void gossipWithRandomPeer() {
        List<String> peers = ring.getAllNodes();
        peers.remove(selfAddress);
        if (peers.isEmpty()) {
            return;
        }

        String target = peers.get(ThreadLocalRandom.current().nextInt(peers.size()));
        try {
            CacheMessage gossip = new CacheMessage(
                    UUID.randomUUID().toString(), "GOSSIP", null, null, 0, ring.getAllNodes(), null
            );
            CacheMessage ack = forwardToPeer(target, gossip);
            if (ack.peers() != null) {
                ack.peers().forEach(ring::addNode);
            }
        } catch (Exception e) {
            ring.removeNode(target);
        }
    }

    public int localSize() {
        return localCache.size();
    }

    @Override
    public void close() throws IOException {
        running = false;
        gossipScheduler.shutdownNow();
        workerPool.shutdownNow();

        if (selector != null) {
            selector.wakeup();
        }
        if (reactorThread != null) {
            try {
                reactorThread.join(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (selector != null) {
            selector.close();
        }
        if (serverChannel != null) {
            serverChannel.close();
        }
    }
}